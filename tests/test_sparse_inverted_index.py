from __future__ import annotations
import json
import sqlite3
import sys
import threading
import time
from pathlib import Path
import pytest

BIN = Path(__file__).resolve().parents[1] / "bin"
sys.path.insert(0, str(BIN)) if str(BIN) not in sys.path else None
from clm_lib import sparse

class Response:
    def __init__(self,payload=None,raw=None): self.payload=payload; self.raw=raw
    def __enter__(self): return self
    def __exit__(self,*_): return False
    def read(self,size=-1):
        data=self.raw if self.raw is not None else json.dumps(self.payload).encode()
        return data if size < 0 else data[:size]

def make_index(path: Path, rows):
    db=sqlite3.connect(path)
    db.execute("CREATE TABLE rag_chunks_sparse(chunk_id INTEGER, sparse_json TEXT, model TEXT, updated_at TEXT)")
    db.executemany("INSERT INTO rag_chunks_sparse VALUES(?,?,?,?)",rows); db.commit(); db.close()

def live_conn(states):
    db=sqlite3.connect(":memory:"); db.row_factory=sqlite3.Row
    db.executescript("CREATE TABLE raw_turns(id INTEGER PRIMARY KEY,deleted_at TEXT); CREATE TABLE distilled_points(id INTEGER PRIMARY KEY,deleted_at TEXT,verify_status TEXT,qwen_verify_status TEXT); CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY,point_id INTEGER,raw_turn_id INTEGER,writer TEXT,project TEXT,subject TEXT,subtopic TEXT,chunk_text TEXT,source_path TEXT,source_line_start INTEGER,deleted_at TEXT); CREATE TABLE vector_chunks(chunk_id INTEGER,mood TEXT,priority INTEGER,deleted_at TEXT);")
    for cid,rd,pd,cd in states:
        db.execute("INSERT INTO raw_turns VALUES(?,?)",(cid,rd)); db.execute("INSERT INTO distilled_points(id,deleted_at) VALUES(?,?)",(cid,pd))
        db.execute("INSERT INTO rag_chunks VALUES(?,?,?,?,?,?,?,?,?,?,?)",(cid,cid,cid,"w","p","s","t",f"body {cid}","src",1,cd))
    db.commit(); return db

@pytest.fixture(autouse=True)
def reset(monkeypatch,tmp_path):
    sparse._reset_for_tests()
    monkeypatch.setenv("CLM_SPARSE_INDEX",str(tmp_path/"sparse.db"))
    monkeypatch.setenv("CLM_SPARSE_INDEX_ALLOW",str(tmp_path))
    monkeypatch.setenv("CLM_SPARSE_COOLDOWN","1")
    yield
    sparse._reset_for_tests()

def encoder(monkeypatch,weights): monkeypatch.setattr(sparse.request,"urlopen",lambda *_a,**_k:Response([weights]))

def test_oracle_determinism_model_and_malformed_skip(monkeypatch,tmp_path):
    rows=[(3,json.dumps({"a":2,"b":1}),"bge-m3","3"),(1,json.dumps({"a":1,"b":3}),"bge-m3","2"),(2,json.dumps({"a":2,"b":1}),"bge-m3","1"),(4,"{bad","bge-m3","4"),(5,json.dumps({"a":99}),"other","5"),(6,json.dumps({"a":float("inf")}),"bge-m3","6")]
    make_index(tmp_path/"sparse.db",rows); encoder(monkeypatch,{"a":1,"b":1})
    hits,err=sparse.sparse_query(live_conn([(1,None,None,None),(2,None,None,None),(3,None,None,None)]),"q",10)
    assert err is None
    assert [(h["id"],h["score"]) for h in hits]==[(1,4.0),(2,3.0),(3,3.0)]
    assert all(h["source"]=="sparse" for h in hits)

def test_deleted_chain_and_oversampled_continuation(monkeypatch,tmp_path):
    make_index(tmp_path/"sparse.db",[(i,json.dumps({"a":10-i}),"bge-m3",str(i)) for i in range(1,7)]); encoder(monkeypatch,{"a":1})
    states=[(1,None,None,"x"),(2,None,"x",None),(3,"x",None,None),(4,None,None,None),(5,None,None,None),(6,None,None,None)]
    hits,err=sparse.sparse_query(live_conn(states),"q",3)
    assert err is None and [h["id"] for h in hits]==[4,5,6]

@pytest.mark.parametrize("kind",["missing","corrupt"])
def test_missing_corrupt_index_fail_open_before_encoder(monkeypatch,tmp_path,kind):
    if kind=="corrupt": (tmp_path/"sparse.db").write_text("bad",encoding="utf-8")
    monkeypatch.setattr(sparse.request,"urlopen",lambda *_a,**_k:pytest.fail("encoder called"))
    hits,err=sparse.sparse_query(live_conn([]),"q",3)
    assert hits==[] and err.startswith("index_unavailable:")

def test_encoder_failures_fail_open(monkeypatch,tmp_path):
    make_index(tmp_path/"sparse.db",[(1,json.dumps({"a":1}),"bge-m3","1")]); conn=live_conn([(1,None,None,None)])
    def boom(*_a,**_k): raise OSError("down")
    monkeypatch.setattr(sparse.request,"urlopen",boom)
    assert sparse.sparse_query(conn,"q",1)[1].startswith("encoder_error:")
    sparse._reset_for_tests(); monkeypatch.setattr(sparse.request,"urlopen",lambda *_a,**_k:Response([{"a":float("nan")}]))
    assert sparse.sparse_query(conn,"q",1)[1] == "invalid_weight"

def test_fingerprint_rebuild_then_failure_drops_old_cache(monkeypatch,tmp_path):
    path=tmp_path/"sparse.db"; make_index(path,[(1,json.dumps({"a":1}),"bge-m3","1")]); encoder(monkeypatch,{"a":1}); conn=live_conn([(1,None,None,None),(2,None,None,None)])
    assert [h["id"] for h in sparse.sparse_query(conn,"q",3)[0]]==[1]
    db=sqlite3.connect(path); db.execute("INSERT INTO rag_chunks_sparse VALUES(?,?,?,?)",(2,json.dumps({"a":2}),"bge-m3","2")); db.commit(); db.close()
    assert [h["id"] for h in sparse.sparse_query(conn,"q",3)[0]]==[2,1]
    db=sqlite3.connect(path); db.execute("UPDATE rag_chunks_sparse SET updated_at='3' WHERE chunk_id=2"); db.commit(); db.close()
    monkeypatch.setattr(sparse,"_build",lambda _p:(_ for _ in ()).throw(RuntimeError("boom")))
    hits,err=sparse.sparse_query(conn,"q",3)
    assert hits==[] and err == "index_unavailable:RuntimeError"

def test_concurrent_first_load_single_flight(monkeypatch,tmp_path):
    make_index(tmp_path/"sparse.db",[(1,json.dumps({"a":1}),"bge-m3","1")]); encoder(monkeypatch,{"a":1})
    original=sparse._build; calls=[]
    def slow(path): calls.append(1); time.sleep(.05); return original(path)
    monkeypatch.setattr(sparse,"_build",slow); results=[]
    def run(): results.append(sparse.sparse_query(live_conn([(1,None,None,None)]),"q",1))
    threads=[threading.Thread(target=run) for _ in range(6)]
    [t.start() for t in threads]; [t.join() for t in threads]
    assert len(calls)==1 and all(err is None and hits[0]["id"]==1 for hits,err in results)

def test_circuit_open_half_open_and_success_closes(monkeypatch,tmp_path):
    make_index(tmp_path/"sparse.db",[(1,json.dumps({"a":1}),"bge-m3","1")]); conn=live_conn([(1,None,None,None)]); now=[100.0]
    monkeypatch.setattr(sparse.time,"monotonic",lambda:now[0]); calls=[]
    def fail(*_a,**_k): calls.append(1); raise OSError("down")
    monkeypatch.setattr(sparse.request,"urlopen",fail)
    for _ in range(3): assert sparse.sparse_query(conn,"q",1)[1].startswith("encoder_error:")
    assert sparse.sparse_query(conn,"q",1)[1]=="encoder_circuit_open" and len(calls)==3
    now[0]+=2; entered=threading.Event(); release=threading.Event()
    def probe(*_a,**_k): entered.set(); release.wait(1); return Response([{"a":1}])
    monkeypatch.setattr(sparse.request,"urlopen",probe); result=[]
    t=threading.Thread(target=lambda:result.append(sparse.sparse_query(live_conn([(1,None,None,None)]),"q",1))); t.start(); assert entered.wait(1)
    assert sparse.sparse_query(conn,"q",1)[1]=="encoder_circuit_half_open"
    release.set(); t.join()
    assert result[0][1] is None and sparse.sparse_query(conn,"q",1)[1] is None

def test_response_and_weight_bounds_trip_breaker(monkeypatch):
    monkeypatch.setenv("CLM_SPARSE_MAX_RESPONSE", "1024")
    monkeypatch.setattr(sparse.request, "urlopen", lambda *_a, **_k: Response(raw=b"x" * 1025))
    for _ in range(3): assert sparse._encode("q")[1] == "response_too_large"
    assert sparse._encode("q")[1] == "encoder_circuit_open"
    sparse._reset_for_tests(); monkeypatch.setenv("CLM_SPARSE_MAX_TOKENS", "1")
    monkeypatch.setattr(sparse.request, "urlopen", lambda *_a, **_k: Response([{"a":1,"b":2}]))
    assert sparse._encode("q")[1] == "weights_too_large"
    sparse._reset_for_tests(); monkeypatch.setenv("CLM_SPARSE_MAX_TOKEN_LENGTH", "2")
    monkeypatch.setattr(sparse.request, "urlopen", lambda *_a, **_k: Response([{"abc":1}]))
    assert sparse._encode("q")[1] == "token_too_long"

def test_encoder_url_scheme_host_allowlist_and_redaction(monkeypatch):
    monkeypatch.setenv("CLM_SPARSE_URL", "file:///secret/query")
    assert sparse._encode("q")[1] == "encoder_scheme_not_allowed"
    sparse._reset_for_tests(); monkeypatch.setenv("CLM_SPARSE_URL", "https://public.example/secret")
    assert sparse._encode("q")[1] == "encoder_host_not_allowed"
    sparse._reset_for_tests(); monkeypatch.setenv("CLM_SPARSE_ALLOW_HOSTS", "public.example")
    monkeypatch.setattr(sparse.request, "urlopen", lambda *_a, **_k: (_ for _ in ()).throw(OSError("https://public.example/secret?q=private")))
    err=sparse._encode("private query")[1]
    assert err == "encoder_error:OSError" and "public.example" not in err and "private" not in err

def test_index_path_allowlist_fail_open_without_path_leak(monkeypatch,tmp_path):
    denied=tmp_path/"outside"/"secret.db"
    monkeypatch.setenv("CLM_SPARSE_INDEX",str(denied))
    monkeypatch.setenv("CLM_SPARSE_INDEX_ALLOW",str(tmp_path/"allowed"))
    hits,err=sparse.sparse_query(live_conn([]),"secret query",1)
    assert hits==[] and err=="index_path_not_allowed" and str(denied) not in err

def test_cooldown_starts_at_failure_time(monkeypatch):
    now=[10.0]; monkeypatch.setattr(sparse.time,"monotonic",lambda:now[0])
    monkeypatch.setattr(sparse.request,"urlopen",lambda *_a,**_k:(_ for _ in ()).throw(OSError("down")))
    sparse.CB_FAIL=2
    def delayed(*_a,**_k): now[0]=20.0; raise OSError("down")
    monkeypatch.setattr(sparse.request,"urlopen",delayed)
    assert sparse._encode("q")[1] == "encoder_error:OSError"
    assert sparse.CB_UNTIL == pytest.approx(21.0)

@pytest.mark.parametrize("column",["verify_status","qwen_verify_status"])
@pytest.mark.parametrize("status",["rejected","quarantine"])
def test_non_servable_point_dropped_and_continuation_refills(monkeypatch,tmp_path,column,status):
    # F4: _rows is a serving producer. A rejected/quarantine verdict on EITHER column hides the chunk.
    make_index(tmp_path/"sparse.db",[(i,json.dumps({"a":10-i}),"bge-m3",str(i)) for i in range(1,5)]); encoder(monkeypatch,{"a":1})
    conn=live_conn([(i,None,None,None) for i in range(1,5)])
    assert [h["id"] for h in sparse.sparse_query(conn,"q",2)[0]]==[1,2]
    conn.execute(f"UPDATE distilled_points SET {column}=? WHERE id=1",(status,)); conn.commit()
    hits,err=sparse.sparse_query(conn,"q",2)
    assert err is None and [h["id"] for h in hits]==[2,3]
