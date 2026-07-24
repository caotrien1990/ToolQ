#!/usr/bin/env python3
"""Phase 5B test harness for clm_guardrail_recommendation.py.

Self-contained: builds synthetic packet JSONL, runs assertions.
Run: python clm_guardrail_recommendation_test.py
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import re
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
MOD_PATH = HERE / "clm_guardrail_recommendation.py"

spec = importlib.util.spec_from_file_location("grc", MOD_PATH)
grc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(grc)

PASS, FAIL = 0, 0


def check(name: str, cond: bool, extra: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {extra}")


def gid(seed: int) -> str:
    return "gr_" + hashlib.sha256(str(seed).encode()).hexdigest()


def pid(seed: int) -> str:
    return "rp_" + hashlib.sha256(("p" + str(seed)).encode()).hexdigest()


def packet(seed: int, **kw) -> dict:
    base = {
        "packet_id": pid(seed),
        "candidate_id": gid(seed),
        "source_digest_id": "dg_1",
        "candidate_type": "risk_trend_candidate",
        "proposed_action": "review_distill_gap_risk",
        "risk_class": "high",
        "priority_score": 0.86,
        "eligibility_result": "eligible",
        "apply_status": "review_only",
        "manual_only": False,
        "required_tests": ["t_a", "t_b"],
        "evidence_json": {"dimension": "distill_gap_risk", "count": 5, "avg_quality": 0.66},
    }
    base.update(kw)
    return base


def to_lines(packets) -> list[str]:
    return [json.dumps(p, ensure_ascii=False) for p in packets]


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="grc_test_"))

    # ---- T1: dry-run on Phase5A-shaped 4 packets ----
    print("[T1] 4 packets (Phase5A shape) -> 4 recommendations")
    pkts = [
        packet(1, risk_class="high", priority_score=0.8593, candidate_type="risk_trend_candidate"),
        packet(2, risk_class="high", priority_score=0.8128, candidate_type="risk_trend_candidate"),
        packet(3, risk_class="medium-high", priority_score=0.75,
               candidate_type="preserve_guardrail_signal",
               proposed_action="preserve_user_frustration_context",
               required_tests=["verify_frustration_rows_not_demoted", "sample_guardrail_rows"],
               evidence_json={"flag": {"flag": "frustration_guardrail_present", "count": 5}}),
        packet(4, risk_class="medium", priority_score=0.46, candidate_type="coverage_gap",
               proposed_action="review_audit_coverage",
               required_tests=["verify_missing_dimensions", "rerun_audit_coverage_readonly"],
               evidence_json={"flag": {"flag": "dimension_count_zero"}, "row_count": 14}),
    ]
    rep = grc.generate(to_lines(pkts), 100)
    check("4 recommendations", rep["recommendations_generated"] == 4, str(rep["recommendations_generated"]))
    check("0 skipped", rep["skipped"] == 0)
    by_cand = {r["candidate_id"]: r for r in rep["recommendations"]}
    check("high+strong -> recommend_accept (1)",
          by_cand[gid(1)]["recommendation"] == grc.REC_ACCEPT, by_cand[gid(1)]["recommendation"])
    check("high+strong -> recommend_accept (2)",
          by_cand[gid(2)]["recommendation"] == grc.REC_ACCEPT, by_cand[gid(2)]["recommendation"])
    check("medium-high -> needs_more_evidence",
          by_cand[gid(3)]["recommendation"] == grc.REC_NEEDS, by_cand[gid(3)]["recommendation"])
    check("medium coverage<0.5 -> needs_more_evidence",
          by_cand[gid(4)]["recommendation"] == grc.REC_NEEDS, by_cand[gid(4)]["recommendation"])
    check("all apply_status recommendation_only",
          all(r["apply_status"] == "recommendation_only" for r in rep["recommendations"]))
    check("all have recommendation_id", all(r["recommendation_id"].startswith("rc_") for r in rep["recommendations"]))
    check("all have required fields", all(
        all(k in r for k in (
            "recommendation_id", "packet_id", "candidate_id", "source_digest_id", "recommendation",
            "confidence", "risk_class", "priority_score", "rationale_short", "required_human_action",
            "required_tests_to_run_before_apply", "rollback_requirements", "blocked_reason",
            "apply_status", "generated_at", "generator_version"))
        for r in rep["recommendations"]))

    # ---- T2: idempotency no duplicate recommendation_id ----
    print("[T2] idempotency")
    out2 = tmp / "out2"
    r1 = grc.generate(to_lines(pkts), 100)
    grc.write_jsonl(out2 / "recommendations.jsonl", r1["recommendations"])
    r2 = grc.generate(to_lines(pkts), 100)
    grc.write_jsonl(out2 / "recommendations.jsonl", r2["recommendations"])
    lines = (out2 / "recommendations.jsonl").read_text(encoding="utf-8").strip().splitlines()
    ids = [json.loads(l)["recommendation_id"] for l in lines]
    check("no duplicate recommendation_id", len(ids) == len(set(ids)) == 4, f"{len(ids)}/{len(set(ids))}")
    check("recommendation_id stable across runs",
          {r["recommendation_id"] for r in r1["recommendations"]} ==
          {r["recommendation_id"] for r in r2["recommendations"]})

    # ---- T3: static no-mutation grep ----
    print("[T3] static no-mutation")
    src = MOD_PATH.read_text(encoding="utf-8")
    dml = re.findall(
        r"(?:INSERT\s+(?:OR\s+\w+\s+)?INTO|REPLACE\s+INTO|UPDATE\s+|DELETE\s+FROM|CREATE\s+TABLE)\s+([A-Za-z_][A-Za-z0-9_]*)",
        src, re.IGNORECASE)
    check("no SQL DML/DDL at all", not dml, str(dml))
    forbidden = ["guardrail_candidates", "guardrail_review_packets", "raw_turns", "distilled_points",
                 "rag_chunks", "vector_chunks", "memory_quality_scores", "memory_quality_digests",
                 "CORE_RULE", "retrieval"]
    check("no sqlite3 import / DB connect", "sqlite3" not in src and ".connect(" not in src)
    # No writeback tokens against source/shadow tables.
    check("no accepted/rejected writeback verbs",
          not re.search(r"\bUPDATE\s+guardrail", src, re.IGNORECASE))

    # ---- T4: manual_only / critical blocked ----
    print("[T4] manual_only / critical -> manual_only_blocked")
    crit = [
        packet(40, risk_class="critical", manual_only=True),
        packet(41, risk_class="critical", manual_only=False),
        packet(42, risk_class="high", manual_only=True, priority_score=0.9),
    ]
    rep = grc.generate(to_lines(crit), 100)
    check("all blocked", all(r["recommendation"] == grc.REC_BLOCKED for r in rep["recommendations"]),
          str([r["recommendation"] for r in rep["recommendations"]]))
    check("blocked_reason set", all(r["blocked_reason"] for r in rep["recommendations"]))

    # ---- T5: high+strong -> recommend_accept ----
    print("[T5] high + strong -> recommend_accept")
    rep = grc.generate(to_lines([packet(50, risk_class="high", priority_score=0.80)]), 100)
    check("recommend_accept", rep["recommendations"][0]["recommendation"] == grc.REC_ACCEPT,
          rep["recommendations"][0]["recommendation"])
    # high but low priority -> needs
    rep = grc.generate(to_lines([packet(51, risk_class="high", priority_score=0.60)]), 100)
    check("high low-priority -> needs", rep["recommendations"][0]["recommendation"] == grc.REC_NEEDS)
    # high but no tests -> needs
    rep = grc.generate(to_lines([packet(52, risk_class="high", priority_score=0.90, required_tests=[])]), 100)
    check("high no-tests -> needs", rep["recommendations"][0]["recommendation"] == grc.REC_NEEDS)

    # ---- T6: medium-high needs vs accept ----
    print("[T6] medium-high deterministic")
    # weak evidence -> needs
    rep = grc.generate(to_lines([packet(60, risk_class="medium-high", priority_score=0.75,
                                        evidence_json={"flag": {"flag": "x"}})]), 100)
    check("medium-high weak -> needs", rep["recommendations"][0]["recommendation"] == grc.REC_NEEDS)
    # strong evidence + tests -> accept
    rep = grc.generate(to_lines([packet(61, risk_class="medium-high", priority_score=0.75,
                                        evidence_json={"count": 6, "avg_quality": 0.7})]), 100)
    check("medium-high strong -> accept", rep["recommendations"][0]["recommendation"] == grc.REC_ACCEPT,
          rep["recommendations"][0]["recommendation"])

    # ---- T7: medium coverage_gap with tests deterministic ----
    print("[T7] medium coverage_gap deterministic")
    rep = grc.generate(to_lines([packet(70, risk_class="medium", priority_score=0.55,
                                        candidate_type="coverage_gap",
                                        required_tests=["t1"])]), 100)
    check("medium coverage>=0.5 +tests -> accept", rep["recommendations"][0]["recommendation"] == grc.REC_ACCEPT,
          rep["recommendations"][0]["recommendation"])
    rep = grc.generate(to_lines([packet(71, risk_class="medium", priority_score=0.55,
                                        candidate_type="coverage_gap", required_tests=[])]), 100)
    check("medium coverage no-tests -> needs", rep["recommendations"][0]["recommendation"] == grc.REC_NEEDS)
    rep = grc.generate(to_lines([packet(72, risk_class="medium", priority_score=0.55,
                                        candidate_type="noise_threshold_candidate", required_tests=["t1"])]), 100)
    check("medium non-coverage -> needs", rep["recommendations"][0]["recommendation"] == grc.REC_NEEDS)

    # ---- T8: not review-eligible -> recommend_reject, never accept ----
    print("[T8] not review-eligible -> recommend_reject")
    rep = grc.generate(to_lines([packet(80, apply_status="applied"),
                                 packet(81, eligibility_result="skipped")]), 100)
    check("both rejected", all(r["recommendation"] == grc.REC_REJECT for r in rep["recommendations"]),
          str([r["recommendation"] for r in rep["recommendations"]]))
    check("never accept when ineligible",
          all(r["recommendation"] != grc.REC_ACCEPT for r in rep["recommendations"]))

    # ---- T9: malformed JSONL line handled ----
    print("[T9] malformed JSONL line")
    raw = to_lines([packet(90)]) + ["{not valid json", "", "  "] + to_lines([packet(91)])
    rep = grc.generate(raw, 100)
    check("2 valid recs", rep["recommendations_generated"] == 2, str(rep["recommendations_generated"]))
    check("1 malformed skip logged", rep["skip_counts"].get("malformed_json_line") == 1, str(rep["skip_counts"]))

    # ---- T10: missing fields handled ----
    print("[T10] missing fields handled")
    p_no_pid = packet(100); del p_no_pid["packet_id"]
    p_no_cid = packet(101); del p_no_cid["candidate_id"]
    p_no_risk = packet(102); del p_no_risk["risk_class"]  # unknown risk -> needs, still built
    rep = grc.generate(to_lines([p_no_pid, p_no_cid, p_no_risk]), 100)
    check("missing packet_id/candidate_id skipped", rep["skipped"] == 2, str(rep["skipped"]))
    check("missing risk_class -> built as needs",
          rep["recommendations_generated"] == 1 and rep["recommendations"][0]["recommendation"] == grc.REC_NEEDS,
          str(rep["recommendations_generated"]))

    # ---- T11: duplicate packet_id -> no duplicate output ----
    print("[T11] duplicate packet_id")
    dup = packet(110)
    rep = grc.generate(to_lines([dup, dict(dup), packet(111)]), 100)
    check("duplicate collapsed", rep["recommendations_generated"] == 2 and rep["duplicate_packet_ids"] == 1,
          str(rep["duplicate_packet_ids"]))
    rids = [r["recommendation_id"] for r in rep["recommendations"]]
    check("no duplicate recommendation_id", len(rids) == len(set(rids)))

    # ---- T12: max-recommendations ----
    print("[T12] max-recommendations limit")
    many = [packet(1200 + i, priority_score=0.5 + (i % 40) * 0.01) for i in range(20)]
    rep = grc.generate(to_lines(many), 5)
    check("limited to 5", rep["recommendations_generated"] == 5 and rep["dropped_by_limit"] == 15,
          str(rep["recommendations_generated"]))

    # ---- T13: stress 1000 packets ----
    print("[T13] stress 1000 packets")
    big = [packet(100000 + i, priority_score=0.4 + (i % 50) * 0.01) for i in range(1000)]
    rep = grc.generate(to_lines(big), 200)
    check("stress bounded to 200", rep["recommendations_generated"] == 200 and rep["dropped_by_limit"] == 800)
    rids = [r["recommendation_id"] for r in rep["recommendations"]]
    check("stress no duplicate recommendation_id", len(rids) == len(set(rids)))
    check("stress saw 1000", rep["packets_seen"] == 1000)

    # ---- T14: summary counts by recommendation/risk/block reason ----
    print("[T14] summary.md counts")
    mix = [
        packet(140, risk_class="high", priority_score=0.86),                 # accept
        packet(141, risk_class="critical", manual_only=True),                # blocked
        packet(142, risk_class="medium-high", priority_score=0.75,
               evidence_json={"flag": {"flag": "x"}}),                       # needs
        packet(143, apply_status="applied"),                                 # reject
    ]
    rep = grc.generate(to_lines(mix), 100)
    out14 = tmp / "out14"
    grc.write_summary(out14 / "summary.md", rep, "in.jsonl", "dry_run")
    txt = (out14 / "summary.md").read_text(encoding="utf-8")
    check("summary has recommendation counts",
          "## Counts by recommendation" in txt and "recommend_accept: 1" in txt and "manual_only_blocked: 1" in txt,
          "")
    check("summary has risk_class counts", "## Counts by risk_class" in txt and "critical: 1" in txt)
    check("summary has block reasons", "## Block reasons" in txt and "manual_only_or_critical_risk: 1" in txt)

    print()
    print(f"RESULT: PASS={PASS} FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
