"""TQ-JUDGE: exercise real writer CAS on disposable clones, never the live corpus."""
from __future__ import annotations
import sqlite3
from pathlib import Path
import sys
import pytest
ROOT = next(p for p in Path(__file__).resolve().parents if (p / ".git").exists())
sys.path[:0] = [str(ROOT / "bin"), str(ROOT / "tests")]
import clm_qwen_verify_runner as V
from test_write_decisions_same_run_replay import _make_db

@pytest.mark.parametrize("change", ["missing","deleted","changed","eligible","rejected","quarantine","qwen_rejected"])
def test_every_cas_skip_on_clone(tmp_path, change):
    path=tmp_path/"judge-clone.db"
    _make_db(path)
    con=V.connect(path)
    try:
        row=con.execute("SELECT * FROM distilled_points WHERE id=1").fetchone()
        decision={"distilled_point_id":1,"score":.99,"verdict":"semantic_verified",
                  "vector_eligible":1,"model_version":"fixture:judge","point_snapshot":V.point_snapshot(row)}
        updates={
            "missing":("UPDATE distilled_points SET id=2 WHERE id=1",()),
            "deleted":("UPDATE distilled_points SET deleted_at=? WHERE id=1",("deleted",)),
            "changed":("UPDATE distilled_points SET point=? WHERE id=1",("new meaning",)),
            "eligible":("UPDATE distilled_points SET vector_eligible=1 WHERE id=1",()),
            "rejected":("UPDATE distilled_points SET verify_status=? WHERE id=1",("rejected",)),
            "quarantine":("UPDATE distilled_points SET verify_status=? WHERE id=1",("quarantine",)),
            "qwen_rejected":("UPDATE distilled_points SET qwen_verify_status=? WHERE id=1",("rejected",)),
        }
        con.execute(*updates[change]);con.commit()
        before=[tuple(r) for r in con.execute("SELECT * FROM distilled_points")]
        V.write_decisions(con,[decision],"canary-fenced")
        assert [tuple(r) for r in con.execute("SELECT * FROM distilled_points")]==before
        assert con.execute("SELECT 1 FROM qwen_semantic_scores").fetchone() is None
    finally:
        con.close()

def test_small_clone_canary_verdict_and_replay(tmp_path):
    path=tmp_path/"canary.db";_make_db(path);con=V.connect(path)
    try:
        for ident in (2,3):
            con.execute("INSERT INTO distilled_points(id,raw_turn_id,point,confidence,verify_status,vector_eligible) VALUES(?,10,?,.99,'pending',0)",(ident,"fact "+str(ident)))
        con.commit()
        decisions=[{"distilled_point_id":i,"score":.99,"verdict":v,"vector_eligible":V.vector_eligible_for_verdict(v),"model_version":"fixture:judge"}
                   for i,v in [(1,"semantic_verified"),(2,"rejected"),(3,"needs_review")]]
        V.write_decisions(con,decisions,"fixed-canary-v1")
        state=[tuple(r) for r in con.execute("SELECT id,qwen_verify_status,vector_eligible FROM distilled_points ORDER BY id")]
        assert state==[(1,"semantic_verified",1),(2,"rejected",0),(3,"needs_review",0)]
        scores=[tuple(r) for r in con.execute("SELECT distilled_point_id,verdict,migration_batch_id FROM qwen_semantic_scores ORDER BY distilled_point_id")]
        assert len(scores)==3
        V.write_decisions(con,decisions,"fixed-canary-v1")
        assert scores==[tuple(r) for r in con.execute("SELECT distilled_point_id,verdict,migration_batch_id FROM qwen_semantic_scores ORDER BY distilled_point_id")]
    finally:
        con.close()
