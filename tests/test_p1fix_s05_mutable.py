"""P1FIX Sprint 5 (F-B8): `migration_batch_id` leaves the writable path.

Plan: STAGE2_PLAN.md section "Sprint 5" (REDESIGNED, DEC-A30-CORRECTED).
`prepare()` no longer stamps `migration_batch_id=batch_id` — the after-image
keeps the row's ORIGINAL stamp — and `assess_and_recover` compares the live
stamp against the JOURNAL-STORED owner in the journaled after-image instead
of the batch id. The whole-dict `digest()` is unchanged, and the later-owner
protection keeps working through the digest half of the disjunct.
"""

import json
import sqlite3
import time

from clm_lib import qs_precision_apply as A
from clm_lib.qs_precision import digest


def basis(value=.8):
    return {"manifest_hash": "a" * 64, "label_hash": "b" * 64, "corpus_epoch": 1, "vector_epoch": 1,
            "query_ids": ["q1", "q2"], "sample_size": 2, "recall_at_5": value, "mrr": value}


def clone_n(tmp_path, stamps):
    path = tmp_path / "s05-clone.sqlite"
    con = sqlite3.connect(path)
    A.provision_empty_clone(con)
    con.execute("""
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, point TEXT, evidence_snippet TEXT,
            subject TEXT, subtopic TEXT, confidence REAL, verify_status TEXT, deleted_at TEXT,
            qwen_verify_status TEXT, vector_eligible INTEGER, verify_source TEXT, qwen_score REAL,
            qwen_scored_at TEXT, migration_batch_id TEXT)
    """)
    for i, stamp in enumerate(stamps, start=1):
        con.execute(
            "INSERT INTO distilled_points VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (i, i, f"point-{i}", f"source-{i}", "s", "t", .4, "ok", None,
             None, 0, "original", None, None, stamp),
        )
    con.commit()
    return con


def decisions(con, ids):
    return [{"point_id": i, "score": .95, "verdict": "semantic_verified",
             "expected_hash": digest(A.point(con, i))} for i in ids]


def journaled_stamps(con, batch):
    return {
        pid: json.loads(after)["migration_batch_id"]
        for pid, _before, after, _bh, _ah in A.entries(con, batch)
    }


def test_migration_batch_id_immutable(tmp_path):
    """The stamp is byte-identical through prepare + publish + assess:
    the journaled after-image carries the original stamp, publish writes
    it back unchanged while applying the precision fields, and rollback
    restores the exact before-images."""
    con = clone_n(tmp_path, ["orig-1", "orig-2"])
    before = {i: A.point(con, i) for i in (1, 2)}
    batch = A.prepare(con, decisions(con, (1, 2)), baseline=basis(), shadow=basis())["batch_id"]
    assert journaled_stamps(con, batch) == {1: "orig-1", 2: "orig-2"}
    A.publish(con, batch)
    for i, stamp in ((1, "orig-1"), (2, "orig-2")):
        row = A.point(con, i)
        assert row["migration_batch_id"] == stamp
        assert row["vector_eligible"] == 1
        assert row["qwen_verify_status"] == "semantic_verified"
        assert row["verify_source"] == "qs_precision_clone"
        assert row["qwen_score"] == .95
        assert row["qwen_scored_at"]
    result = A.assess_and_recover(con, batch, basis(.6))
    assert result["state"] == "rolled_back"
    assert result["recovered_ids"] == [1, 2]
    assert result["skipped_new_owner_ids"] == []
    for i, stamp in ((1, "orig-1"), (2, "orig-2")):
        assert A.point(con, i) == before[i]
        assert A.point(con, i)["migration_batch_id"] == stamp
    con.close()


def test_assess_recovers_all(tmp_path):
    """Real-test line + benchmark: clone-DB precision pass over 50 stamped
    rows + assess cycle. Stamps unchanged, precision fields applied, and
    assess recovers every point (a publish-only run would pass while
    rollback is broken — this test exercises assess)."""
    stamps = [f"stamp-{i:02d}" for i in range(1, 51)]
    con = clone_n(tmp_path, stamps)
    ids = list(range(1, 51))
    before = {i: A.point(con, i) for i in ids}
    start = time.perf_counter()
    batch = A.prepare(con, decisions(con, ids), baseline=basis(), shadow=basis())["batch_id"]
    assert journaled_stamps(con, batch) == dict(zip(ids, stamps))
    receipt = A.publish(con, batch)
    assert receipt["point_ids"] == ids
    assert con.execute("SELECT COUNT(*) FROM distilled_points WHERE vector_eligible=1").fetchone()[0] == 50
    assert con.execute("SELECT COUNT(*) FROM distilled_points WHERE migration_batch_id LIKE 'stamp-%'").fetchone()[0] == 50
    result = A.assess_and_recover(con, batch, basis(.6))
    elapsed = time.perf_counter() - start
    assert elapsed < 30, elapsed
    assert result["state"] == "rolled_back"
    assert result["recovered_ids"] == ids
    assert result["skipped_new_owner_ids"] == []
    assert len(result["changes"]) == 50
    for i in ids:
        assert A.point(con, i) == before[i]
    con.close()


def test_later_owner_edit_skips(tmp_path):
    """The :205 later-owner protection is intact under the journal-stored
    owner rule: a stamp-only later edit skips (stamp disjunct), a text-only
    later edit skips (digest disjunct), and the untouched row recovers —
    with both later edits preserved verbatim."""
    con = clone_n(tmp_path, ["orig-1", "orig-2", "orig-3"])
    before1 = A.point(con, 1)
    batch = A.prepare(con, decisions(con, (1, 2, 3)), baseline=basis(), shadow=basis())["batch_id"]
    A.publish(con, batch)
    con.execute("UPDATE distilled_points SET migration_batch_id='intruder' WHERE id=2")
    con.execute("UPDATE distilled_points SET point='subsequent edit' WHERE id=3")
    con.commit()
    result = A.assess_and_recover(con, batch, basis(.6))
    assert result["state"] == "rolled_back"
    assert result["recovered_ids"] == [1]
    assert result["skipped_new_owner_ids"] == [2, 3]
    assert A.point(con, 1) == before1
    row2 = A.point(con, 2)
    assert row2["migration_batch_id"] == "intruder"
    assert row2["point"] == "point-2"
    row3 = A.point(con, 3)
    assert row3["point"] == "subsequent edit"
    assert row3["migration_batch_id"] == "orig-3"
    con.close()
