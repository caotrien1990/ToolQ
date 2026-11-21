"""Lazy, fail-open BGE-M3 sparse retrieval."""
from __future__ import annotations
import json,logging,math,os,sqlite3,sys,threading,time
from contextlib import closing
from pathlib import Path
from typing import Any
from urllib import request
from urllib.parse import urlparse
from clm_lib.schema import servable_point_sql
MODEL="bge-m3"; ROOT=Path(__file__).resolve().parents[2]; DEFAULT=ROOT/"sparse_index_v2.db"
CV=threading.Condition(); BUILDING=False; INDEX=None; FP=None; BAD_FP=None; TELEMETRY={}
CB_LOCK=threading.Lock(); CB_FAIL=0; CB_UNTIL=0.0; CB_PROBE=False
LOG=logging.getLogger(__name__)

class SparseError(ValueError):
 def __init__(self,code,message=""):
  super().__init__(message or code); self.code=code

class _SparseDeadline(SparseError):
 def __init__(self):super().__init__("sparse_deadline_exceeded")

def _remaining_budget():
 # The channel scope is request/thread-local; offline warm_index remains unbounded.
 from clm_lib.retrieval_deadline import _CHANNEL_DEADLINE, _WORKER_DEADLINE
 limits=[value for value in (_CHANNEL_DEADLINE.get(),_WORKER_DEADLINE) if value is not None]
 return min(limits)-time.monotonic() if limits else None

def _budget_expired():
 left=_remaining_budget()
 return left is not None and left<=0

def _check_budget():
 left=_remaining_budget()
 if left is not None and left<=0:raise _SparseDeadline()
 return left
def _bounded_int(name,default,low,high):
 try:return max(low,min(high,int(os.environ.get(name,str(default)))))
 except ValueError:return default
def _askfix_s12_enabled():
 raw=str(os.environ.get("CLM_ASKFIX_S12","0") or "").strip().lower()
 return raw in ("1","true","on","yes")
def _public(code,exc=None): return code if exc is None else f"{code}:{type(exc).__name__}"
def _allowed_path(p,base):
 try:p.relative_to(base); return True
 except ValueError:return p==base
def _path():
 p=Path(os.environ.get("CLM_SPARSE_INDEX") or DEFAULT).expanduser().resolve()
 raw=os.environ.get("CLM_SPARSE_INDEX_ALLOW")
 allowed=[Path(x).expanduser().resolve() for x in (raw.split(os.pathsep) if raw else [str(ROOT)]) if x.strip()]
 if not any(_allowed_path(p,base) for base in allowed): raise SparseError("index_path_not_allowed")
 return p
def _stat(p):
 try: s=p.stat(); return s.st_mtime_ns,s.st_size
 except FileNotFoundError: return 0,-1
def _physical(p): return (*_stat(p),*_stat(Path(str(p)+"-wal")))
def _ro(p):
 remaining=_check_budget()
 c=sqlite3.connect("file:"+p.resolve().as_posix()+"?mode=ro",uri=True,
                   timeout=5.0 if remaining is None else min(5.0,remaining))
 if remaining is not None:c.set_progress_handler(lambda:int(_budget_expired()),1000)
 return c
def _fingerprint(p):
 _check_budget()
 physical=_physical(p)
 if physical[1]<0: raise FileNotFoundError(p)
 with closing(_ro(p)) as c: count,newest=c.execute("SELECT COUNT(*),MAX(updated_at) FROM rag_chunks_sparse WHERE model=?",(MODEL,)).fetchone()
 _check_budget()
 return (*physical,int(count or 0),str(newest or ""))
def _build(p):
 _check_budget()
 start=time.perf_counter(); out={}; seen=set()
 with closing(_ro(p)) as c:
  rows=c.execute("SELECT chunk_id,sparse_json,updated_at FROM rag_chunks_sparse WHERE model=? ORDER BY updated_at DESC,rowid DESC",(MODEL,))
  for cid,raw,_ in rows:
   _check_budget()
   try:
    cid=int(cid)
    if cid in seen: continue
    obj=json.loads(raw)
    if not isinstance(obj,dict): continue
    parsed=[]
    for pos,(tok,val) in enumerate(obj.items()):
     if pos%128==0:_check_budget()
     w=float(val)
     if not isinstance(tok,str) or not tok or not math.isfinite(w): raise ValueError
     parsed.append((tok,w))
   except _SparseDeadline:raise
   except (TypeError,ValueError,json.JSONDecodeError,OverflowError): continue
   seen.add(cid)
   for tok,w in parsed: out.setdefault(tok,[]).append((cid,w))
 frozen={}; postings=0; size=0
 for tok,values in out.items():
  _check_budget()
  frozen[tok]=tuple(values); postings+=len(values)
  size+=sys.getsizeof(tok)+sys.getsizeof(frozen[tok])+len(values)*sys.getsizeof((0,0.))
 _check_budget()
 size+=sys.getsizeof(frozen)
 return frozen,{"build_time_ms":round((time.perf_counter()-start)*1000,3),"tokens":len(frozen),"postings":postings,"peak_rss_estimate_bytes":size}
def _get_index():
 global BUILDING,INDEX,FP,BAD_FP,TELEMETRY
 try:
  _check_budget()
  p=_path(); physical=_physical(p); fp=_fingerprint(p)
 except _SparseDeadline:return None,"sparse_deadline_exceeded",{}
 except SparseError as e:
  with CV: INDEX=FP=None
  return None,e.code,{}
 except Exception as e:
  if _budget_expired():return None,"sparse_deadline_exceeded",{}
  LOG.exception("sparse index unavailable")
  with CV: INDEX=FP=None; BAD_FP=locals().get("physical")
  return None,_public("index_unavailable",e),{}
 with CV:
  if _budget_expired():return None,"sparse_deadline_exceeded",{}
  if INDEX is not None and FP==fp:return INDEX,None,dict(TELEMETRY)
  if BAD_FP==fp:return None,"index_unavailable:unchanged_fingerprint",{}
  while BUILDING:
   remaining=_remaining_budget()
   if remaining is not None and remaining<=0:return None,"sparse_deadline_exceeded",{}
   CV.wait(timeout=remaining)
   if _budget_expired():return None,"sparse_deadline_exceeded",{}
   if INDEX is not None and FP==fp:return INDEX,None,dict(TELEMETRY)
   if BAD_FP==fp:return None,"index_unavailable:rebuild_failed",{}
  BUILDING=True; INDEX=FP=None
 try:
  built,meta=_build(p)
  _check_budget()
  if _fingerprint(p)!=fp:raise RuntimeError("index changed during rebuild")
  _check_budget()
 except Exception as e:
  cancelled=isinstance(e,_SparseDeadline) or _budget_expired()
  if not cancelled:LOG.exception("sparse index rebuild failed")
  with CV:
   INDEX=FP=None; BAD_FP=None if cancelled else fp; BUILDING=False; CV.notify_all()
  return None,"sparse_deadline_exceeded" if cancelled else _public("index_unavailable",e),{}
 with CV:
  BUILDING=False; CV.notify_all()
  if _budget_expired():
   INDEX=FP=BAD_FP=None
   return None,"sparse_deadline_exceeded",{}
  INDEX=built; FP=fp; BAD_FP=None; TELEMETRY=meta
  return INDEX,None,dict(TELEMETRY)
def _cb_enter(now):
 global CB_PROBE
 with CB_LOCK:
  if CB_UNTIL>now: return False,"encoder_circuit_open"
  if CB_UNTIL and CB_PROBE: return False,"encoder_circuit_half_open"
  if CB_UNTIL: CB_PROBE=True
  return True,None
def _cb_success():
 global CB_FAIL,CB_UNTIL,CB_PROBE
 with CB_LOCK: CB_FAIL=0; CB_UNTIL=0.0; CB_PROBE=False
def _cb_failure():
 global CB_FAIL,CB_UNTIL,CB_PROBE
 try: cool=max(1.0,min(300.0,float(os.environ.get("CLM_SPARSE_COOLDOWN","45"))))
 except ValueError: cool=45.0
 with CB_LOCK:
  CB_FAIL+=1
  if CB_FAIL>=3 or CB_PROBE: CB_UNTIL=time.monotonic()+cool
  CB_PROBE=False
def _weights(obj):
 if not isinstance(obj,dict): raise SparseError("weights_not_object")
 max_tokens=_bounded_int("CLM_SPARSE_MAX_TOKENS",8192,1,100000)
 max_token_len=_bounded_int("CLM_SPARSE_MAX_TOKEN_LENGTH",256,1,4096)
 if len(obj)>max_tokens: raise SparseError("weights_too_large")
 out={}
 for tok,val in obj.items():
  if not isinstance(tok,str) or not tok: raise SparseError("invalid_weight")
  if len(tok)>max_token_len: raise SparseError("token_too_long")
  try:w=float(val)
  except (TypeError,ValueError,OverflowError) as e: raise SparseError("invalid_weight") from e
  if not math.isfinite(w): raise SparseError("invalid_weight")
  out[tok]=w
 return out
def _encoder_url():
 url=(os.environ.get("CLM_SPARSE_URL") or "http://127.0.0.1:8094").rstrip("/")+"/encode_sparse"
 parsed=urlparse(url)
 if parsed.scheme not in {"http","https"}: raise SparseError("encoder_scheme_not_allowed")
 allowed={x.strip().casefold() for x in os.environ.get("CLM_SPARSE_ALLOW_HOSTS","127.0.0.1,localhost").split(",") if x.strip()}
 if not parsed.hostname or parsed.hostname.casefold() not in allowed: raise SparseError("encoder_host_not_allowed")
 return url
def _encode(q):
 global CB_PROBE
 try:_check_budget()
 except _SparseDeadline:return None,"sparse_deadline_exceeded"
 now=time.monotonic(); ok,err=_cb_enter(now)
 if not ok:return None,err
 try:
  timeout=max(.1,min(15.0,float(os.environ.get("CLM_SPARSE_TIMEOUT","5"))))
  remaining=_check_budget()
  if remaining is not None:timeout=min(timeout,remaining)
  req=request.Request(_encoder_url(),data=json.dumps({"texts":[q]}).encode(),headers={"Content-Type":"application/json"},method="POST")
  limit=_bounded_int("CLM_SPARSE_MAX_RESPONSE",1048576,1024,16777216)
  with request.urlopen(req,timeout=timeout) as r: raw=r.read(limit+1)
  _check_budget()
  if len(raw)>limit: raise SparseError("response_too_large")
  obj=json.loads(raw.decode())
  if isinstance(obj,dict):
   for key in ("sparse","lexical_weights","weights","data"):
    if key in obj: obj=obj[key]; break
  if isinstance(obj,list):
   if len(obj)!=1: raise SparseError("result_count")
   obj=obj[0]
  out=_weights(obj)
  _check_budget()
 except SparseError as e:
  if isinstance(e,_SparseDeadline):
   with CB_LOCK:CB_PROBE=False
   return None,e.code
  _cb_failure(); return None,e.code
 except Exception as e:
  if _budget_expired():
   with CB_LOCK:CB_PROBE=False
   return None,"sparse_deadline_exceeded"
  LOG.exception("sparse encoder request failed")
  _cb_failure(); return None,_public("encoder_error",e)
 _cb_success(); return out,None
def _rank(index,qw):
 scores={}
 for tok,q in qw.items():
  _check_budget()
  for pos,(cid,c) in enumerate(index.get(tok,())):
   if pos%128==0:_check_budget()
   scores[cid]=scores.get(cid,0.0)+q*c
 _check_budget()
 ranked=sorted(scores.items(),key=lambda x:(-x[1],x[0]))
 _check_budget()
 return ranked
def _rows(conn,ids):
 if not ids:return {}
 ph=",".join("?"*len(ids))
 cols={str(r[1]) for r in conn.execute("PRAGMA table_info(distilled_points)")}
 sql="SELECT r.id,r.raw_turn_id,r.writer,r.project,r.subject,r.subtopic,r.chunk_text,r.source_path,r.source_line_start,COALESCE(v.mood,'neutral') mood,COALESCE(v.priority,1) priority FROM rag_chunks r JOIN distilled_points dp ON dp.id=r.point_id JOIN raw_turns rt ON rt.id=r.raw_turn_id LEFT JOIN vector_chunks v ON v.chunk_id=r.id AND v.deleted_at IS NULL WHERE r.id IN ("+ph+") AND r.deleted_at IS NULL AND dp.deleted_at IS NULL AND rt.deleted_at IS NULL"+servable_point_sql(cols)
 return {int(r["id"]):r for r in conn.execute(sql,ids).fetchall()}
def _clean(v,n):return " ".join(str(v or "").split())[:n]
def sparse_query(conn,query,top_k,trace=None):
 query=str(query or "").strip()
 if not query or top_k<=0:return [],None
 hits=[]
 try:
  _check_budget()
  index,err,meta=_get_index()
  if trace is not None and meta:trace["sparse_index"]=meta
  if err or index is None:return [],err or "index_unavailable"
  _check_budget()
  qw,err=_encode(query)
  if err or qw is None:return [],err or "encoder_unavailable"
  _check_budget()
  if not qw:return [],None
  ranked=_rank(index,qw); batch=max(1,top_k*2)
  for off in range(0,len(ranked),batch):
   _check_budget()
   part=ranked[off:off+batch]; rows=_rows(conn,[x[0] for x in part])
   for cid,score in part:
    r=rows.get(cid)
    if r is None:continue
    h={"id":cid,"raw_turn_id":int(r["raw_turn_id"]),"score":float(score),"source":"sparse","writer":r["writer"],"project":r["project"],"subject":r["subject"],"subtopic":_clean(r["subtopic"],180),"snippet":_clean(r["chunk_text"],700),"source_ref":f"{r['source_path']}:{r['source_line_start']}", "mood":r["mood"],"priority":int(r["priority"] or 1)}
    if _askfix_s12_enabled():h["chunk_id"]=cid  # S12 carry-through (D-S12-1)
    hits.append(h)
    if len(hits)>=top_k:return hits,None
  return hits,None
 except _SparseDeadline:
  return hits,"sparse_deadline_exceeded"
def warm_index():
 # FIX277-E: public prewarm hook for server startup. Same fail-open contract
 # as sparse_query: returns (index_or_None, error_code_or_None, telemetry).
 # Building at startup keeps the ~7s full-scan rebuild off the first request.
 return _get_index()
def _reset_for_tests():
 global BUILDING,INDEX,FP,BAD_FP,TELEMETRY,CB_FAIL,CB_UNTIL,CB_PROBE
 with CV: BUILDING=False; INDEX=FP=BAD_FP=None; TELEMETRY={}; CV.notify_all()
 with CB_LOCK: CB_FAIL=0; CB_UNTIL=0.0; CB_PROBE=False
