"""Clone-only journal, publication receipt and exact-owner rollback for R7 evaluation.

No CLI or live worker calls this module. Provisioning requires a new empty clone,
then the test/evaluation harness populates its corpus. Runtime provisioning is forbidden.
"""
from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from typing import Any

from clm_lib.qs_precision import POLICY_VERSION, digest, paired_canary, unit

FIELDS = ("raw_turn_id", "point", "evidence_snippet", "subject", "subtopic", "confidence",
          "verify_status", "deleted_at", "qwen_verify_status", "vector_eligible",
          "verify_source", "qwen_score", "qwen_scored_at", "migration_batch_id")
MUTABLE = ("qwen_verify_status", "vector_eligible", "verify_source", "qwen_score",
           "qwen_scored_at", "migration_batch_id")
VERDICTS = {"semantic_verified", "needs_review", "rejected", "quarantine"}


def provision_empty_clone(con: sqlite3.Connection) -> str:
    if con.in_transaction or con.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone():
        raise RuntimeError("QS_APPLY_PROVISION_REQUIRES_EMPTY_CLONE")
    clone_id = uuid.uuid4().hex
    con.executescript("""
        CREATE TABLE qs_eval_clone(clone_id TEXT PRIMARY KEY);
        CREATE TABLE qs_apply_runs(
            batch_id TEXT PRIMARY KEY, idempotency_key TEXT UNIQUE NOT NULL,
            policy_version TEXT NOT NULL, state TEXT NOT NULL, baseline_json TEXT NOT NULL,
            shadow_json TEXT NOT NULL, receipt_json TEXT, created_at TEXT NOT NULL);
        CREATE TABLE qs_apply_entries(
            batch_id TEXT NOT NULL, point_id INTEGER NOT NULL, before_json TEXT NOT NULL,
            after_json TEXT NOT NULL, before_hash TEXT NOT NULL, after_hash TEXT NOT NULL,
            PRIMARY KEY(batch_id,point_id));
        CREATE TABLE qs_apply_events(
            event_id TEXT PRIMARY KEY, batch_id TEXT NOT NULL, event TEXT NOT NULL,
            payload_json TEXT NOT NULL, created_at TEXT NOT NULL);
        CREATE TABLE qs_apply_control(
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), consecutive_rollbacks INTEGER NOT NULL);
        INSERT INTO qs_apply_control VALUES(1,0);
    """)
    con.execute("INSERT INTO qs_eval_clone VALUES(?)", (clone_id,))
    con.commit()
    return clone_id


def require_clone(con: sqlite3.Connection) -> str:
    try:
        row = con.execute("SELECT clone_id FROM qs_eval_clone").fetchone()
    except sqlite3.DatabaseError as exc:
        raise RuntimeError("QS_APPLY_CLONE_ONLY") from exc
    if not row or not isinstance(row[0], str) or len(row[0]) != 32:
        raise RuntimeError("QS_APPLY_CLONE_ONLY")
    if con.in_transaction:
        raise RuntimeError("QS_APPLY_TRANSACTION_ALREADY_OPEN")
    return row[0]


def point(con: sqlite3.Connection, point_id: int) -> dict[str, Any] | None:
    cursor = con.execute("SELECT " + ",".join(FIELDS) + " FROM distilled_points WHERE id=?", (point_id,))
    row = cursor.fetchone()
    return dict(zip(FIELDS, row)) if row else None


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def validate_decision(item: dict[str, Any]) -> None:
    if type(item.get("point_id")) is not int or item["point_id"] <= 0:
        raise ValueError("invalid_point_id")
    score = unit(item.get("score"))
    verdict = item.get("verdict")
    if score is None or not isinstance(verdict, str) or verdict not in VERDICTS:
        raise ValueError("invalid_judge_output")
    if verdict == "semantic_verified" and score < .7:
        raise ValueError("semantic_score_below_threshold")
    expected = item.get("expected_hash")
    if not isinstance(expected, str) or len(expected) != 64:
        raise ValueError("source_snapshot_required")


def prepare(con: sqlite3.Connection, decisions: list[dict[str, Any]], *,
            baseline: dict[str, Any], shadow: dict[str, Any]) -> dict[str, Any]:
    clone_id = require_clone(con)
    if not decisions or len(decisions) > 256:
        raise ValueError("invalid_batch_size")
    for item in decisions:
        validate_decision(item)
    ids = [item["point_id"] for item in decisions]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate_point_id")
    ordered = sorted(decisions, key=lambda item: item["point_id"])
    # Content and source snapshot define identity, never wall clock or run label.
    identity = digest([clone_id, POLICY_VERSION, ordered, baseline, shadow])
    batch_id = "qsp-" + identity[:32]
    con.execute("BEGIN IMMEDIATE")
    try:
        replay = con.execute("SELECT state FROM qs_apply_runs WHERE idempotency_key=?", (identity,)).fetchone()
        if replay:
            con.commit()
            return {"batch_id": batch_id, "state": replay[0], "replayed": True}
        control = con.execute("SELECT consecutive_rollbacks FROM qs_apply_control WHERE singleton=1").fetchone()
        if not control:
            raise RuntimeError("QS_APPLY_CONTROL_MISSING")
        gate = paired_canary(baseline, shadow, consecutive_rollbacks=int(control[0]))
        if not gate["allow_apply"]:
            raise RuntimeError("QS_APPLY_CANARY_GATE:" + gate["reason"])
        if con.execute("SELECT 1 FROM qs_apply_runs WHERE state IN (\'prepared\',\'published\') LIMIT 1").fetchone():
            raise RuntimeError("QS_APPLY_PRIOR_BATCH_UNASSESSED")
        stamp = now()
        con.execute("INSERT INTO qs_apply_runs VALUES(?,?,?,?,?,?,?,?)",
                    (batch_id, identity, POLICY_VERSION, "prepared", json.dumps(baseline, sort_keys=True),
                     json.dumps(shadow, sort_keys=True), None, stamp))
        for item in ordered:
            before = point(con, item["point_id"])
            if before is None or before["deleted_at"] or before["verify_status"] in ("rejected", "quarantine") or before["qwen_verify_status"] == "rejected":
                raise RuntimeError("QS_APPLY_SOURCE_NOT_LIVE")
            if digest(before) != item["expected_hash"]:
                raise RuntimeError("QS_APPLY_SOURCE_CHANGED")
            # p1fix S5: no migration_batch_id stamp here — the after-image
            # keeps the row's original stamp; assess compares against the
            # journaled after-image, not the batch id.
            after = dict(before, qwen_verify_status=item["verdict"],
                         vector_eligible=int(item["verdict"] == "semantic_verified"),
                         verify_source="qs_precision_clone", qwen_score=item["score"],
                         qwen_scored_at=stamp)
            con.execute("INSERT INTO qs_apply_entries VALUES(?,?,?,?,?,?)",
                        (batch_id, item["point_id"], json.dumps(before, sort_keys=True),
                         json.dumps(after, sort_keys=True), digest(before), digest(after)))
        # Durable intent precedes publication. A process exit here leaves a resumable plan.
        con.commit()
        return {"batch_id": batch_id, "state": "prepared", "replayed": False}
    except BaseException:
        con.rollback()
        raise


def entries(con: sqlite3.Connection, batch_id: str) -> list[tuple]:
    return con.execute("""SELECT point_id,before_json,after_json,before_hash,after_hash
                          FROM qs_apply_entries WHERE batch_id=? ORDER BY point_id""", (batch_id,)).fetchall()


def update_point(con: sqlite3.Connection, point_id: int, value: dict[str, Any]) -> None:
    con.execute("UPDATE distilled_points SET " + ",".join(k + "=?" for k in MUTABLE) + " WHERE id=?",
                tuple(value[k] for k in MUTABLE) + (point_id,))


def publish(con: sqlite3.Connection, batch_id: str) -> dict[str, Any]:
    require_clone(con)
    con.execute("BEGIN IMMEDIATE")
    try:
        run = con.execute("SELECT state,receipt_json FROM qs_apply_runs WHERE batch_id=?", (batch_id,)).fetchone()
        if not run:
            raise RuntimeError("QS_APPLY_BATCH_UNKNOWN")
        if run[0] == "published":
            con.commit()
            return json.loads(run[1])
        if run[0] != "prepared":
            raise RuntimeError("QS_APPLY_BATCH_NOT_PREPARED")
        control = con.execute("SELECT consecutive_rollbacks FROM qs_apply_control WHERE singleton=1").fetchone()
        if not control or int(control[0]) >= 2:
            raise RuntimeError("QS_APPLY_CIRCUIT_OPEN")
        changed = []
        for pid, _before, after, before_hash, _after_hash in entries(con, batch_id):
            current = point(con, pid)
            if current is None or digest(current) != before_hash:
                raise RuntimeError("QS_APPLY_SOURCE_CHANGED")
            update_point(con, pid, json.loads(after))
            changed.append(pid)
        receipt = {"batch_id": batch_id, "state": "published", "point_ids": changed, "clone_only": True}
        con.execute("UPDATE qs_apply_runs SET state='published',receipt_json=? WHERE batch_id=?",
                    (json.dumps(receipt, sort_keys=True), batch_id))
        con.execute("INSERT INTO qs_apply_events VALUES(?,?,?,?,?)",
                    (batch_id + ":published", batch_id, "published", json.dumps(receipt, sort_keys=True), now()))
        # Data and receipt publish together; a crash cannot expose only one.
        con.commit()
        return receipt
    except BaseException:
        con.rollback()
        raise


def assess_and_recover(con: sqlite3.Connection, batch_id: str, post: dict[str, Any]) -> dict[str, Any]:
    require_clone(con)
    con.execute("BEGIN IMMEDIATE")
    try:
        prior = con.execute("SELECT payload_json FROM qs_apply_events WHERE event_id=?", (batch_id + ":assessed",)).fetchone()
        if prior:
            con.commit()
            return json.loads(prior[0])
        run = con.execute("SELECT state,baseline_json FROM qs_apply_runs WHERE batch_id=?", (batch_id,)).fetchone()
        if not run or run[0] != "published":
            raise RuntimeError("QS_APPLY_NOT_PUBLISHED")
        gate = paired_canary(json.loads(run[1]), post)
        recovered, skipped, changes = [], [], []
        stamp = now()
        if gate["allow_apply"]:
            state = "accepted"
            con.execute("UPDATE qs_apply_control SET consecutive_rollbacks=0 WHERE singleton=1")
        else:
            state = "rolled_back"
            for pid, before, after, _before_hash, after_hash in entries(con, batch_id):
                current = point(con, pid)
                after = json.loads(after)
                # Preserve any later owner's update, including edits to unrelated source text.
                # p1fix S5: the owner compared is the stamp in the journaled
                # after-image, not the batch id.
                if current is None or current["migration_batch_id"] != after["migration_batch_id"] or digest(current) != after_hash:
                    skipped.append(pid)
                    continue
                restored = json.loads(before)
                update_point(con, pid, restored)
                recovered.append(pid)
                changes.append({"point_id": pid, "before": current, "after": restored})
            con.execute("UPDATE qs_apply_control SET consecutive_rollbacks=consecutive_rollbacks+1 WHERE singleton=1")
        receipt = {"batch_id": batch_id, "state": state, "gate": gate,
                   "recovered_ids": recovered, "skipped_new_owner_ids": skipped,
                   "changes": changes, "clone_only": True}
        con.execute("UPDATE qs_apply_runs SET state=? WHERE batch_id=?", (state, batch_id))
        con.execute("INSERT INTO qs_apply_events VALUES(?,?,?,?,?)",
                    (batch_id + ":assessed", batch_id, "accepted" if gate["allow_apply"] else "auto_rollback_event",
                     json.dumps(receipt, sort_keys=True), stamp))
        con.commit()
        return receipt
    except BaseException:
        con.rollback()
        raise
