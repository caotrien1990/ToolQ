# pyright: reportAttributeAccessIssue=false, reportOptionalMemberAccess=false
# Justification: test scaffolding monkeypatches module attributes (routes_write
# late-bound globals, _bind_api_globals, sys.modules) — pattern test_ws1 c8c9e1e.
from __future__ import annotations
import importlib.util, json, sqlite3
from datetime import datetime, timezone
from pathlib import Path
import pytest
ROOT = Path(__file__).resolve().parents[1]

def load(name, rel):
    spec=importlib.util.spec_from_file_location(name, ROOT/rel); assert spec and spec.loader
    mod=importlib.util.module_from_spec(spec); spec.loader.exec_module(mod); return mod

def test_queue_builder_propagates_point_and_rejects_unknown_type():
    mod=load("qb_atomic", "qsleep/controller/queue_builder.py")
    f={"id":1,"source_ids":[1],"subject":"s","point":"canonical memory","point_type":"extractive","confidence":.9}
    item=mod.build_queue_items({"approved_candidates":[f]}, {"findings":[f]}, "c")[0]
    assert (item["payload"]["point"],item["payload"]["point_type"]) == ("canonical memory","extractive")
    with pytest.raises(ValueError, match="unknown point_type"):
        mod.build_queue_items({"approved_candidates":[dict(f,point_type="invented")]}, {}, "c")

def seed(path,qid,payload):
    from clm_lib.schema import ensure_schema
    c=sqlite3.connect(path); ensure_schema(c); now=datetime.now(timezone.utc).isoformat()
    c.execute("INSERT INTO raw_turns(writer,session_id,project,source_path,user_prompt,assistant_response,content_hash,created_at,prompt_sha256,response_sha256,source_line_end,source_line_start,turn_index) VALUES('codex','s','p','x','u','a',?,?,'p','r',2,1,1)",(qid,now))
    c.execute("INSERT INTO review_queue(queue_id,candidate_type,payload_json,source_refs_json,status,ingested_at) VALUES(?,?,?,?,'pending',?)",(qid,"redistill_candidate",json.dumps(payload),"[1]",now)); c.commit(); c.close()

def route(path,factory=None):
    mod=load("rw_"+path.stem,"bin/clm_lib/routes_write.py"); mod._bind_api_globals=lambda:None; mod._ensure_review_table=lambda c:None
    mod.json=json; mod.datetime=datetime; mod.timezone=timezone; mod._table_columns=lambda c,t:{str(row[1]) for row in c.execute(f"PRAGMA table_info({t})")}
    mod.connect=factory or (lambda:sqlite3.connect(path)); return mod

def state(path):
    c=sqlite3.connect(path); counts=tuple(c.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("distilled_points","rag_chunks","rag_chunks_fts")); status=c.execute("SELECT status,applied_point_id FROM review_queue").fetchone(); c.close(); return counts,status

def test_happy_legacy_quarantine_duplicate_retry(tmp_path):
    p=tmp_path/"modern.db"; seed(p,"q1",{"point":"canonical memory","point_type":"abstractive","confidence":.8}); mod=route(p)
    first=mod.handle_review_apply({"queue_id":"q1","actor":"self_adjudicate"}); replay=mod.handle_review_apply({"queue_id":"q1"})
    assert first["vector_pending"] and first["lineage"]["point_id"]==first["applied_point_id"]
    assert replay["replayed"] and replay["applied_point_id"]==first["applied_point_id"] and state(p)[0]==(1,1,1)
    p=tmp_path/"legacy.db"; seed(p,"old",{"evidence_excerpt":"legacy evidence"}); assert route(p).handle_review_apply({"queue_id":"old"})["ok"]
    c=sqlite3.connect(p); assert c.execute("SELECT point,point_type FROM distilled_points").fetchone()==("legacy evidence","corrective"); c.close()
    p=tmp_path/"bad.db"; seed(p,"bad",{"point":"x","point_type":"invented"}); out=route(p).handle_review_apply({"queue_id":"bad"})
    assert out["error_name"]=="UNKNOWN_POINT_TYPE" and out["status"]=="quarantined" and state(p)[0]==(0,0,0)

class FaultConn:
    def __init__(self,path,mode): self.inner=sqlite3.connect(path); self.mode=mode
    def execute(self,sql,params=()):
        if self.mode=="before" and "INSERT INTO rag_chunks_fts" in sql: raise RuntimeError("injected before commit")
        return self.inner.execute(sql,params)
    def commit(self):
        self.inner.commit()
        if self.mode=="after": self.mode=None; raise RuntimeError("injected after commit")
    def rollback(self): self.inner.rollback()
    def close(self): self.inner.close()

def test_fault_before_rolls_back_and_after_commit_replays(tmp_path):
    p=tmp_path/"before.db"; seed(p,"qb",{"point":"atomic memory","point_type":"corrective"})
    with pytest.raises(RuntimeError,match="before commit"): route(p,lambda:FaultConn(p,"before")).handle_review_apply({"queue_id":"qb"})
    assert state(p)==((0,0,0),("pending",None))
    p=tmp_path/"after.db"; seed(p,"qa",{"point":"durable memory","point_type":"extractive"})
    with pytest.raises(RuntimeError,match="after commit"): route(p,lambda:FaultConn(p,"after")).handle_review_apply({"queue_id":"qa"})
    assert state(p)[0]==(1,1,1); out=route(p).handle_review_apply({"queue_id":"qa"}); assert out["replayed"] and state(p)[0]==(1,1,1)


def test_duplicate_pending_queue_reuses_existing_point_idempotently(tmp_path):
    p = tmp_path / "duplicate.db"
    seed(p, "first", {"point": "same memory", "point_type": "extractive"})
    first = route(p).handle_review_apply({"queue_id": "first", "actor": "self_adjudicate"})
    seed(p, "duplicate", {"point": "same memory", "point_type": "extractive"})

    duplicate = route(p).handle_review_apply(
        {"queue_id": "duplicate", "actor": "self_adjudicate"})

    assert duplicate["ok"] and duplicate["idempotent"]
    assert duplicate["mode"] == "already_applied"
    assert duplicate["applied_point_id"] == first["applied_point_id"]
    c = sqlite3.connect(p)
    assert c.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 1
    assert c.execute("SELECT status, applied_point_id FROM review_queue "
                     "WHERE queue_id='duplicate'").fetchone() == (
                         "applied", first["applied_point_id"])
    c.close()
