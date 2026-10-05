"""Shared SETUP string for the route-deadline public boundary probes.

Single source: tests/test_p1m2_route_deadline.py (untracked repro) and
tests/test_room_0309_budget_contracts.py (tracked contract) both exec this string
inside a subprocess-shaped namespace to swap routes_read internals before calling
handle_query. Keep the two callers byte-identical by importing from here.
"""
from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

SETUP = """
import importlib.util, sys, time, types
spec=importlib.util.spec_from_file_location("tested_routes", ROUTES)
rr=importlib.util.module_from_spec(spec)
sys.modules[spec.name]=rr
spec.loader.exec_module(rr)
rr.clean_space=lambda s: " ".join(str(s or "").split())
def hits(conn,q,k,*args):
 return [{"id":7,"raw_turn_id":7,"score":1.0,"source":"fts","subject":"test",
          "subtopic":"test","snippet":"verified lexical text","priority":1}]
rr.schema_hint_fast_path=hits
rr.fts_query=hits
rr.vector_query=hits
rr.filter_hits_by_zone=lambda c,h,z,s:h
rr.merge_hits=lambda *lists,top_k:[h for li in lists for h in li][:top_k]
rr.sparse_query=lambda *args:([],None)
expand=types.ModuleType("clm_query_expand")
expand.build_search_branches=lambda q:[("raw",q,1.0),("syn",q+" syn",0.6)]
sys.modules["clm_query_expand"]=expand
def handle_query(body):
 def semantic(*args):
  time.sleep(body.get("delay",0))
  return [],None
 rr._semantic_hits=semantic
 trace={}
 result=rr._hybrid_retrieve(object(),"test query",5,[],None,10,trace)
 return {"ok":True,"hits":result,"retrieval_trace":trace}
"""
