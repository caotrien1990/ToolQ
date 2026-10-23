"""Public handlers use fresh workers and a disposable database, never the live store."""
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def test_public_routes_complete_and_preserve_lexical_hit(tmp_path):
    env = dict(os.environ)
    env.update(CLAUDE_MEM_HOME=str(tmp_path), CLM_LIBRARIAN_DB=str(tmp_path / "librarian.db"),
               CLM_QUERY_DEADLINE_MS="2000", CLM_RERANK_DISABLED="1", CLM_SPARSE="0",
               CLM_QUERY_EXPAND="0", CLM_GRAPH_PRESEARCH="0", CODE_MEMORY_FILTER_ENABLED="0",
               PYTHONUTF8="1")
    script = r'''
import sqlite3, sys, os, time, json
from pathlib import Path
sys.path.insert(0, str(Path.cwd() / "bin"))
from clm_lib.schema import ensure_schema
with sqlite3.connect(os.environ["CLM_LIBRARIAN_DB"]) as c:
    ensure_schema(c)
    c.execute("INSERT INTO raw_turns(id,writer,session_id,source_path,content_hash,created_at) VALUES(1,'test','test','fixture','unique','2026-09-10')")
    c.execute("INSERT INTO distilled_points(id,raw_turn_id,point,created_at) VALUES(1,1,'quartzprotocol verified retrieval','2026-09-10')")
    c.execute("INSERT INTO rag_chunks(id,point_id,raw_turn_id,chunk_text,created_at) VALUES(1,1,1,'quartzprotocol verified retrieval','2026-09-10')")
    c.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) VALUES(1,'quartzprotocol verified retrieval','','','')")
import clm_librarian_api
from clm_lib import routes_read as rr
for name,body in [
    ("handle_query", {}),
    ("handle_pre_search", {"prompt": "hello"}),
    ("handle_query", {"q": "quartzprotocol"}),
]:
    start=time.monotonic()
    result=getattr(rr,name)(body)
    assert time.monotonic()-start<=2.35, result
    assert result["retrieval_trace"]["worker_reaped"] or result["retrieval_trace"]["worker_retained"], result
    assert isinstance(result["events"],list), result
    if not body:
        assert result["ok"] is False and result["error_name"]=="ValueError", result
    elif body.get("q"):
        # A 2s budget skips semantic; lexical success must retain that provenance.
        assert result["ok"] and result["partial"] and result["degraded"], result
        assert any(e["error"] == "budget_skipped_semantic"
                   for e in result["retrieval_trace"]["semantic_errors"]), result
        assert 1 in result["memory_ids"], result
    else:
        assert result["ok"] and not result.get("partial"), result
    print(name, result["elapsed_ms"])
'''
    run = subprocess.run([sys.executable, "-c", script], cwd=ROOT, env=env,
                         capture_output=True, text=True, timeout=15)
    assert run.returncode == 0, run.stdout + run.stderr
