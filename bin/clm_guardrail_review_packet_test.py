#!/usr/bin/env python3
"""Phase 5A test harness for clm_guardrail_review_packet.py.

Self-contained: builds temp sqlite DBs with fixtures, runs assertions.
Run: python clm_guardrail_review_packet_test.py
"""
from __future__ import annotations

import importlib.util
import json
import re
import sqlite3
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
MOD_PATH = HERE / "clm_guardrail_review_packet.py"

spec = importlib.util.spec_from_file_location("grp", MOD_PATH)
grp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(grp)

PASS, FAIL = 0, 0


def check(name: str, cond: bool, extra: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {extra}")


CREATE_SQL = grp.CREATE_PACKET_TABLE_SQL.replace("guardrail_review_packets", "guardrail_candidates")
# Reuse Phase4 schema shape for fixtures.
CAND_SCHEMA = """
CREATE TABLE guardrail_candidates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    candidate_id TEXT UNIQUE NOT NULL,
    source_digest_id TEXT NOT NULL,
    source_run_ids_json TEXT NOT NULL DEFAULT '[]',
    candidate_type TEXT NOT NULL,
    trigger_name TEXT NOT NULL DEFAULT '',
    trigger_score REAL NOT NULL DEFAULT 0.0,
    trigger_threshold TEXT NOT NULL DEFAULT '',
    confidence REAL NOT NULL DEFAULT 0.0,
    severity TEXT NOT NULL DEFAULT 'low',
    proposed_action TEXT NOT NULL,
    action_payload_json TEXT NOT NULL DEFAULT '{}',
    evidence_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'pending',
    apply_status TEXT NOT NULL DEFAULT 'candidate_only',
    ttl_expires_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    dedup_hash TEXT UNIQUE NOT NULL
)
"""


def good_id(seed: int) -> str:
    import hashlib
    return "gr_" + hashlib.sha256(str(seed).encode()).hexdigest()


def iso(days: int) -> str:
    return (datetime.now(timezone.utc) + timedelta(days=days)).isoformat()


def insert(conn, **kw):
    base = {
        "source_digest_id": "dg_1", "candidate_type": "risk_trend_candidate",
        "proposed_action": "review_distill_gap_risk", "confidence": 0.8,
        "action_payload_json": "{}", "evidence_json": "{}",
        "status": "pending", "apply_status": "candidate_only",
        "ttl_expires_at": iso(7), "created_at": iso(0),
    }
    base.update(kw)
    base.setdefault("dedup_hash", base["candidate_id"][3:])
    conn.execute(
        """INSERT INTO guardrail_candidates
        (candidate_id, source_digest_id, candidate_type, proposed_action, confidence,
         action_payload_json, evidence_json, status, apply_status, ttl_expires_at,
         created_at, dedup_hash)
        VALUES (:candidate_id,:source_digest_id,:candidate_type,:proposed_action,:confidence,
         :action_payload_json,:evidence_json,:status,:apply_status,:ttl_expires_at,
         :created_at,:dedup_hash)""", base)


def fresh_db(path):
    conn = sqlite3.connect(path)
    conn.execute(CAND_SCHEMA)
    return conn


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="grp_test_"))

    # ---- Test 1: 4 pending eligible -> 4 packets ----
    print("[T1] dry-run 4 pending candidates")
    db1 = tmp / "t1.db"
    c = fresh_db(db1)
    insert(c, candidate_id=good_id(1), candidate_type="risk_trend_candidate",
           proposed_action="review_distill_gap_risk", confidence=0.9,
           evidence_json=json.dumps({"dimension": "distill_gap_risk", "count": 3, "avg_quality": 0.8}))
    insert(c, candidate_id=good_id(2), candidate_type="preserve_guardrail_signal",
           proposed_action="preserve_user_frustration_context", confidence=0.85)
    insert(c, candidate_id=good_id(3), candidate_type="risk_trend_candidate",
           proposed_action="review_encoding_corruption_risk", confidence=0.82)
    insert(c, candidate_id=good_id(4), candidate_type="coverage_gap",
           proposed_action="review_audit_coverage", confidence=0.5)
    c.commit()
    rep = grp.generate(c, None, 100)
    check("4 packets generated", rep["packets_generated"] == 4, str(rep["packets_generated"]))
    check("0 skipped", rep["skipped"] == 0)
    risk = {p["candidate_type"]: p["risk_class"] for p in rep["packets"]}
    check("risk_trend=high", risk.get("risk_trend_candidate") == "high")
    check("preserve=medium-high", risk.get("preserve_guardrail_signal") == "medium-high")
    check("coverage=medium", risk.get("coverage_gap") == "medium")
    check("all apply_status review_only", all(p["apply_status"] == "review_only" for p in rep["packets"]))
    check("all required_tests present", all(p["required_tests"] for p in rep["packets"]))
    check("all proposed_review_question present", all(p["proposed_review_question"] for p in rep["packets"]))
    c.close()

    # ---- Test 2: idempotent JSONL + shadow table ----
    print("[T2] idempotent JSONL + shadow rows")
    db2 = tmp / "t2.db"
    c = fresh_db(db2)
    for i in range(1, 5):
        insert(c, candidate_id=good_id(i))
    c.commit()
    out2 = tmp / "out2"
    for _ in range(2):
        rep = grp.generate(c, None, 100)
        grp.write_jsonl(out2 / "review-packets.jsonl", rep["packets"])
        grp.write_shadow_table(c, rep)
    lines = (out2 / "review-packets.jsonl").read_text(encoding="utf-8").strip().splitlines()
    ids = [json.loads(l)["packet_id"] for l in lines]
    check("JSONL no duplicate", len(ids) == len(set(ids)) == 4, f"{len(ids)}/{len(set(ids))}")
    shadow_n = c.execute("SELECT COUNT(*) FROM guardrail_review_packets").fetchone()[0]
    check("shadow table no duplicate", shadow_n == 4, str(shadow_n))
    c.close()

    # ---- Test 3: no source write static grep ----
    print("[T3] static no-source-write grep")
    src = MOD_PATH.read_text(encoding="utf-8")
    forbidden = ["raw_turns", "distilled_points", "rag_chunks", "vector_chunks",
                 "memory_quality_scores", "memory_quality_digests", "CORE_RULE", "retrieval"]
    # Precise SQL-DML statement extraction (avoids Python str.replace false positives).
    dml_targets = re.findall(
        r"(?:INSERT\s+(?:OR\s+\w+\s+)?INTO|REPLACE\s+INTO|UPDATE|DELETE\s+FROM)\s+([A-Za-z_][A-Za-z0-9_]*)",
        src, re.IGNORECASE)
    hits_forbidden = [t for t in dml_targets if t.lower() in {f.lower() for f in forbidden}]
    check("no DML against forbidden tables", not hits_forbidden, str(hits_forbidden))
    # Only allowed DML write target is the shadow table.
    bad = [t for t in dml_targets if t != "guardrail_review_packets"]
    check("only shadow table written", not bad, str(bad))

    # ---- Test 4: stale candidate skipped ----
    print("[T4] stale candidate skipped")
    db4 = tmp / "t4.db"
    c = fresh_db(db4)
    insert(c, candidate_id=good_id(40), ttl_expires_at=iso(-1))
    c.commit()
    rep = grp.generate(c, None, 100)
    check("stale skipped", rep["packets_generated"] == 0 and rep["skipped"] == 1)
    check("skip_reason ttl_expired", rep["skips"][0]["skip_reason"] == "ttl_expired")
    c.close()

    # ---- Test 5: short-id candidate skipped ----
    print("[T5] short-id candidate skipped")
    db5 = tmp / "t5.db"
    c = fresh_db(db5)
    insert(c, candidate_id="gr_short", dedup_hash="short_dedup")
    c.commit()
    rep = grp.generate(c, None, 100)
    check("short-id skipped", rep["skipped"] == 1 and rep["packets_generated"] == 0)
    check("skip_reason bad_id_length", rep["skips"][0]["skip_reason"].startswith("bad_id_length"))
    c.close()

    # ---- Test 6: non-candidate apply_status skipped ----
    print("[T6] non-candidate apply_status skipped")
    db6 = tmp / "t6.db"
    c = fresh_db(db6)
    insert(c, candidate_id=good_id(60), apply_status="applied")
    insert(c, candidate_id=good_id(61), status="accepted")
    insert(c, candidate_id=good_id(62), status="rejected")
    c.commit()
    rep = grp.generate(c, None, 100)
    check("3 skipped non-eligible", rep["skipped"] == 3 and rep["packets_generated"] == 0, str(rep))
    reasons = {s["skip_reason"].split(":")[0] for s in rep["skips"]}
    check("reasons captured", "non_candidate_apply_status" in reasons and "status_not_pending" in reasons, str(reasons))
    c.close()

    # ---- Test 7: malformed JSON handled gracefully ----
    print("[T7] malformed evidence/action JSON")
    db7 = tmp / "t7.db"
    c = fresh_db(db7)
    insert(c, candidate_id=good_id(70), evidence_json="{not json", action_payload_json="]bad[")
    c.commit()
    rep = grp.generate(c, None, 100)
    check("packet still built", rep["packets_generated"] == 1)
    p = rep["packets"][0]
    check("malformed noted", "evidence_json_malformed" in p["notes"] and "action_payload_json_malformed" in p["notes"], str(p["notes"]))
    c.close()

    # ---- Test 8: max-packets limit ----
    print("[T8] max-packets limit")
    db8 = tmp / "t8.db"
    c = fresh_db(db8)
    for i in range(10):
        insert(c, candidate_id=good_id(800 + i), confidence=0.5 + i * 0.04)
    c.commit()
    rep = grp.generate(c, None, 3)
    check("limited to 3", rep["packets_generated"] == 3 and rep["dropped_by_limit"] == 7, str(rep["packets_generated"]))
    c.close()

    # ---- Test 9: critical classification ----
    print("[T9] critical/manual-only classification")
    db9 = tmp / "t9.db"
    c = fresh_db(db9)
    insert(c, candidate_id=good_id(90), candidate_type="risk_trend_candidate",
           proposed_action="modify_retrieval_backend",
           action_payload_json=json.dumps({"target": "CORE_RULE"}))
    c.commit()
    rep = grp.generate(c, None, 100)
    check("critical classified", rep["packets"][0]["risk_class"] == "critical")
    check("manual_only flagged", rep["packets"][0]["manual_only"] is True)
    c.close()

    # ---- Test 10: summary.md counts ----
    print("[T10] summary.md counts by risk_class + skip reasons")
    db10 = tmp / "t10.db"
    c = fresh_db(db10)
    insert(c, candidate_id=good_id(100), candidate_type="risk_trend_candidate", proposed_action="review_distill_gap_risk")
    insert(c, candidate_id=good_id(101), candidate_type="coverage_gap", proposed_action="review_audit_coverage")
    insert(c, candidate_id=good_id(102), ttl_expires_at=iso(-1))
    c.commit()
    rep = grp.generate(c, None, 100)
    out10 = tmp / "out10"
    grp.write_summary(out10 / "summary.md", rep, str(db10), "dry_run")
    txt = (out10 / "summary.md").read_text(encoding="utf-8")
    check("summary has risk_class section", "## Counts by risk_class" in txt and "high: 1" in txt and "medium: 1" in txt)
    check("summary has skip reasons", "## Skip reasons" in txt and "ttl_expired: 1" in txt)
    c.close()

    # ---- Test 11: stress 1000 synthetic candidates ----
    print("[T11] stress 1000 candidates")
    db11 = tmp / "t11.db"
    c = fresh_db(db11)
    c.execute("BEGIN")
    for i in range(1000):
        insert(c, candidate_id=good_id(10000 + i), confidence=0.4 + (i % 50) * 0.01)
    c.commit()
    rep = grp.generate(c, None, 200)
    check("stress bounded to 200", rep["packets_generated"] == 200 and rep["dropped_by_limit"] == 800)
    pids = [p["packet_id"] for p in rep["packets"]]
    check("stress no duplicate packet_id", len(pids) == len(set(pids)))
    check("stress saw 1000", rep["candidates_seen"] == 1000)
    c.close()

    # ---- Test 12: coverage_gap with risk-dim names in payload stays medium ----
    print("[T12] coverage_gap payload risk-dim names -> still medium")
    db12 = tmp / "t12.db"
    c = fresh_db(db12)
    insert(c, candidate_id=good_id(120), candidate_type="coverage_gap",
           proposed_action="review_audit_coverage",
           action_payload_json=json.dumps({"missing_dimensions": ["noise_risk", "distill_gap_risk", "vector_gap_risk"]}))
    c.commit()
    rep = grp.generate(c, None, 100)
    check("coverage_gap not escalated by payload", rep["packets"][0]["risk_class"] == "medium",
          rep["packets"][0]["risk_class"])
    c.close()

    print()
    print(f"RESULT: PASS={PASS} FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
