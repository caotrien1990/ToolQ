"""Prepared intent, atomic publication, retry and owner-aware recovery on empty clones."""
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest
from clm_lib import qs_precision_apply as A
from clm_lib.qs_precision import digest


@pytest.fixture(autouse=True)
def identity():
    expected = Path(os.environ.get("QS_EXPECT_BIN", str(Path(__file__).resolve().parents[1] / "bin")))
    assert A.__file__ is not None
    assert Path(A.__file__).resolve() == (expected / "clm_lib/qs_precision_apply.py").resolve()


def child_env():
    """A fresh interpreter needs the selected source, not the parent's sys.path."""
    assert A.__file__ is not None
    source_bin = Path(A.__file__).resolve().parents[1]
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(source_bin), str(source_bin.parent)])
    env["QS_APPLY_EXPECT_MODULE"] = str(Path(A.__file__).resolve())
    return env


def basis(value=.8):
    return {"manifest_hash":"a"*64, "label_hash":"b"*64, "corpus_epoch":1,"vector_epoch":1,
            "query_ids":["q1","q2"],"sample_size":2,"recall_at_5":value,"mrr":value}


def clone(tmp_path):
    path = tmp_path / "owned-clone.sqlite"
    con = sqlite3.connect(path)
    A.provision_empty_clone(con)
    con.executescript("""
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, point TEXT, evidence_snippet TEXT,
            subject TEXT, subtopic TEXT, confidence REAL, verify_status TEXT, deleted_at TEXT,
            qwen_verify_status TEXT, vector_eligible INTEGER, verify_source TEXT, qwen_score REAL,
            qwen_scored_at TEXT, migration_batch_id TEXT);
        INSERT INTO distilled_points VALUES(1,1,'one','source-one','s','t',.4,'ok',NULL,NULL,0,'original',NULL,NULL,'before');
        INSERT INTO distilled_points VALUES(2,2,'two','source-two','s','t',.4,'ok',NULL,NULL,0,'original',NULL,NULL,'before');
    """)
    con.commit()
    return path, con


def decisions(con, ids=(1,2)):
    return [{"point_id":i,"score":.95,"verdict":"semantic_verified",
             "expected_hash":digest(A.point(con,i))} for i in ids]


def test_empty_clone_gate_prevents_provision_on_existing_corpus(tmp_path):
    con = sqlite3.connect(tmp_path / "existing.sqlite")
    con.execute("CREATE TABLE distilled_points(id)")
    con.commit()
    with pytest.raises(RuntimeError,match="EMPTY_CLONE"):
        A.provision_empty_clone(con)
    with pytest.raises(RuntimeError,match="CLONE_ONLY"):
        A.prepare(con, [], baseline=basis(), shadow=basis())
    con.close()


def test_prepare_idempotency_then_atomic_publish_and_replay(tmp_path):
    _, con = clone(tmp_path)
    items = decisions(con)
    prepared = A.prepare(con, items, baseline=basis(), shadow=basis())
    batch = prepared["batch_id"]
    assert A.point(con,1)["vector_eligible"] == 0
    assert A.prepare(con,list(reversed(items)),baseline=basis(),shadow=basis())["batch_id"] == batch
    first = A.publish(con,batch)
    assert first["point_ids"] == [1,2]
    assert A.publish(con,batch) == first
    # p1fix S5 (pinned-behavior change #3): publish no longer stamps the
    # batch id — the row keeps its original stamp.
    assert A.point(con,1)["migration_batch_id"] == "before"
    assert len(con.execute("SELECT event_id FROM qs_apply_events WHERE event='published'").fetchall()) == 1
    con.close()


def test_prepare_then_source_change_aborts_entire_publication(tmp_path):
    _, con = clone(tmp_path)
    batch = A.prepare(con,decisions(con),baseline=basis(),shadow=basis())["batch_id"]
    con.execute("UPDATE distilled_points SET point='later change' WHERE id=2")
    con.commit()
    with pytest.raises(RuntimeError,match="SOURCE_CHANGED"):
        A.publish(con,batch)
    assert A.point(con,1)["vector_eligible"] == 0
    assert con.execute("SELECT state FROM qs_apply_runs").fetchone()[0] == "prepared"
    assert con.execute("SELECT 1 FROM qs_apply_events").fetchone() is None
    con.close()


def test_exact_owner_recovery_preserves_later_update_and_replay(tmp_path):
    _, con = clone(tmp_path)
    before = A.point(con,1)
    batch = A.prepare(con,decisions(con),baseline=basis(),shadow=basis())["batch_id"]
    A.publish(con,batch)
    con.execute("UPDATE distilled_points SET point='newer owner',migration_batch_id='new-owner' WHERE id=2")
    con.commit()
    result = A.assess_and_recover(con,batch,basis(.7))
    assert result["state"] == "rolled_back"
    assert result["recovered_ids"] == [1]
    assert result["skipped_new_owner_ids"] == [2]
    assert A.point(con,1) == before
    assert A.point(con,2)["point"] == "newer owner"
    assert A.assess_and_recover(con,batch,basis(.7)) == result
    assert con.execute("SELECT consecutive_rollbacks FROM qs_apply_control").fetchone()[0] == 1
    con.close()


def test_two_rollbacks_latch_circuit_and_third_batch_never_prepares(tmp_path):
    _, con = clone(tmp_path)
    for round_id in range(2):
        baseline = dict(basis(), vector_epoch=round_id)
        batch = A.prepare(con,decisions(con),baseline=baseline,shadow=baseline)["batch_id"]
        A.publish(con,batch)
        A.assess_and_recover(con,batch,dict(baseline,mrr=.6))
    with pytest.raises(RuntimeError,match="circuit_open"):
        A.prepare(con,decisions(con),baseline=dict(basis(),vector_epoch=3),shadow=dict(basis(),vector_epoch=3))
    assert len(con.execute("SELECT batch_id FROM qs_apply_runs").fetchall()) == 2
    con.close()


def test_paired_pass_accepts_and_unassessed_batch_blocks_other_apply(tmp_path):
    _, con = clone(tmp_path)
    batch = A.prepare(con,decisions(con,(1,)),baseline=basis(),shadow=basis())["batch_id"]
    A.publish(con,batch)
    with pytest.raises(RuntimeError,match="UNASSESSED"):
        A.prepare(con,decisions(con,(2,)),baseline=basis(),shadow=basis())
    assert A.assess_and_recover(con,batch,basis())["state"] == "accepted"
    assert A.point(con,1)["vector_eligible"] == 1
    con.close()


@pytest.mark.parametrize("death", ["after_prepare","mid_publication"])
def test_real_owned_child_exit_reconciles_without_partial_receipt(tmp_path, death):
    path, con = clone(tmp_path)
    items = decisions(con)
    con.close()
    script = """
import os, sqlite3, sys
from clm_lib import qs_precision_apply as A
from pathlib import Path
assert Path(A.__file__).resolve() == Path(os.environ["QS_APPLY_EXPECT_MODULE"])
con=sqlite3.connect(sys.argv[1])
items=__import__('json').loads(sys.argv[2])
basis=__import__('json').loads(sys.argv[3])
batch=A.prepare(con,items,baseline=basis,shadow=basis)['batch_id']
if sys.argv[4]=='after_prepare':
    os._exit(73)
original=A.update_point
def crash_after_first_write(c,p,v):
    original(c,p,v)
    os._exit(73)
A.update_point=crash_after_first_write
A.publish(con,batch)
"""
    child = subprocess.run([sys.executable,"-c",script,str(path),json.dumps(items),json.dumps(basis()),death],timeout=15,env=child_env(),cwd=tmp_path)
    assert child.returncode == 73
    con=sqlite3.connect(path)
    batch,state,receipt=con.execute("SELECT batch_id,state,receipt_json FROM qs_apply_runs").fetchone()
    assert state=="prepared" and receipt is None
    assert A.point(con,1)["vector_eligible"]==0
    assert A.publish(con,batch)["point_ids"]==[1,2]
    con.close()


@pytest.mark.parametrize("mutation", [
    {"score":True},{"score":float("nan")},{"verdict":"yes"},
    {"score":.2},{"expected_hash":None},{"point_id":True},
])
def test_poison_cannot_enter_durable_journal(tmp_path,mutation):
    _,con=clone(tmp_path)
    item=dict(decisions(con,(1,))[0],**mutation)
    with pytest.raises(ValueError):
        A.prepare(con,[item],baseline=basis(),shadow=basis())
    assert con.execute("SELECT 1 FROM qs_apply_runs").fetchone() is None
    con.close()


def test_owned_child_crash_during_rollback_leaves_publication_whole(tmp_path):
    path, con = clone(tmp_path)
    batch = A.prepare(con,decisions(con),baseline=basis(),shadow=basis())["batch_id"]
    A.publish(con,batch)
    con.close()
    script = """
import os,sqlite3,sys,json
from clm_lib import qs_precision_apply as A
from pathlib import Path
assert Path(A.__file__).resolve() == Path(os.environ["QS_APPLY_EXPECT_MODULE"])
con=sqlite3.connect(sys.argv[1])
original=A.update_point
def crash(c,p,v):
    original(c,p,v)
    os._exit(74)
A.update_point=crash
A.assess_and_recover(con,sys.argv[2],json.loads(sys.argv[3]))
"""
    child=subprocess.run([sys.executable,"-c",script,str(path),batch,json.dumps(basis(.6))],timeout=15,env=child_env(),cwd=tmp_path)
    assert child.returncode==74
    con=sqlite3.connect(path)
    assert con.execute("SELECT state FROM qs_apply_runs").fetchone()[0]=="published"
    assert A.point(con,1)["vector_eligible"]==1
    assert A.point(con,2)["vector_eligible"]==1
    result=A.assess_and_recover(con,batch,basis(.6))
    assert result["recovered_ids"]==[1,2]
    assert len(result["changes"])==2
    # p1fix S5: "before" is the post-publish stamp (original, unstamped).
    assert result["changes"][0]["before"]["migration_batch_id"]=="before"
    assert result["changes"][0]["after"]["migration_batch_id"]=="before"
    con.close()


def test_point_edited_by_same_owner_is_not_overwritten_on_recovery(tmp_path):
    _,con=clone(tmp_path)
    batch=A.prepare(con,decisions(con),baseline=basis(),shadow=basis())["batch_id"]
    A.publish(con,batch)
    con.execute("UPDATE distilled_points SET point='subsequent edit' WHERE id=1")
    con.commit()
    receipt=A.assess_and_recover(con,batch,basis(.6))
    assert receipt["skipped_new_owner_ids"]==[1]
    assert A.point(con,1)["point"]=="subsequent edit"
    con.close()
