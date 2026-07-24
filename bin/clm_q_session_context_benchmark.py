#!/usr/bin/env python3
"""Benchmark Q against the current CA session context.

This is not a generic stress test. Fixtures are drawn from the active working
session context that Codo currently knows, then queried through Q /query to
measure whether Q can retrieve the same operational memory.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

# STT-8: prefer CLAUDE_MEM_HOME; else infer ToolQ root from this file (bin/<f> -> root)
# instead of silently defaulting to the legacy C-root Path.home()/.claude-mem.
_env_home = os.environ.get("CLAUDE_MEM_HOME")
if _env_home:
    HOME = Path(_env_home)
else:
    HOME = Path(__file__).resolve().parent.parent
    print(f"WARNING: CLAUDE_MEM_HOME not set; using script-derived root {HOME}", file=sys.stderr)
DEFAULT_OUT = HOME / "staging" / "toolq-shadow" / "session-benchmark"


FIXTURES: list[dict[str, Any]] = [
    {
        "id": "gemma4_live_q_status",
        "topic": "Gemma4/Q integration",
        "query": "gemma4 đã plug vào live Q request path chưa offline reviewer không gatekeeper",
        "expected_label": "hit",
        "expected_terms_any": ["Gemma4", "offline", "gatekeeper", "Q"],
        "expected_meaning": "Gemma4 exists as offline audit/reviewer, not live Q gatekeeper/request path.",
    },
    {
        "id": "phase5c_outputs",
        "topic": "Phase 5C report layer",
        "query": "Phase 5C guardrail report runner test official output manual_report_only mutations 0",
        "expected_label": "hit",
        "expected_terms_any": ["Phase 5C", "manual_report_only", "mutations", "report"],
        "expected_meaning": "Phase 5C is manual weekly/trigger report, not apply/writeback.",
    },
    {
        "id": "toolq_phase_a_schema_inventory",
        "topic": "ToolQ Phase A",
        "query": "ToolQ Khối A schema inventory raw_turns distilled_points rag_chunks vector_chunks",
        "expected_label": "hit",
        "expected_terms_any": ["raw_turns", "distilled_points", "rag_chunks", "vector_chunks"],
        "expected_meaning": "ToolQ Phase A inventories Q schema and target tables read-only.",
    },
    {
        "id": "clauc_role_no_code",
        "topic": "Council routing",
        "query": "ClauC không code chỉ judgement fix bug cụ thể evidence pack hẹp",
        "expected_label": "hit",
        "expected_terms_any": ["ClauC", "judgement", "fix bug", "evidence"],
        "expected_meaning": "ClauC should be protected from broad scan/new code; judgement/scoped bug-fix only.",
    },
    {
        "id": "codo_code_comc_opec_verify",
        "topic": "Council routing",
        "query": "Codo code chính ComC1 OpeC2 verify low risk ClauC không code",
        "expected_label": "hit",
        "expected_terms_any": ["Codo", "ComC", "OpeC", "ClauC"],
        "expected_meaning": "Codo builds, lower-risk ComC/OpeC verify; ClauC not used for coding.",
    },
    {
        "id": "opec2_minimax_model_id",
        "topic": "Model routing",
        "query": "OpeC2 MiniMax M3 model id tokenrouter/minimax-m3 INVALID_MODEL MiniMaxAI",
        "expected_label": "hit",
        "expected_terms_any": ["tokenrouter/minimax-m3", "MiniMax", "INVALID_MODEL", "OpeC"],
        "expected_meaning": "OpeC MiniMax route uses tokenrouter/minimax-m3; MiniMaxAI/MiniMax-M3 was invalid.",
    },
    {
        "id": "desktop_snapshot_bug",
        "topic": "Codex Desktop snapshot bug",
        "query": "Codex Desktop PowerShell shell snapshot not supported snapshot block Windows bug",
        "expected_label": "hit",
        "expected_terms_any": ["PowerShell", "snapshot", "Codex", "Windows"],
        "expected_meaning": "Codex Desktop shell snapshot bug blocks snapshot operations; use council/alternatives.",
    },
    {
        "id": "toolq_plan_abc_defer_graph",
        "topic": "ToolQ plan",
        "query": "ToolQ plan ba khối A B C defer Graph RAPTOR Gemma4 until eval baseline",
        "expected_label": "hit",
        "expected_terms_any": ["Eval Harness", "Graph", "RAPTOR", "Gemma4", "baseline"],
        "expected_meaning": "Plan is A schema, B eval, C shadow JSONL; Graph/RAPTOR/Gemma4 deferred.",
    },
    {
        "id": "rag_v2_shadow_jsonl",
        "topic": "ToolQ shadow data",
        "query": "rag_chunks_v2_candidates shadow JSONL không tạo bảng trong librarian.db",
        "expected_label": "hit",
        "expected_terms_any": ["rag_chunks_v2", "JSONL", "librarian.db", "shadow"],
        "expected_meaning": "Shadow v2 should be JSONL, not a live DB table.",
    },
    {
        "id": "q_pre_search_bug",
        "topic": "Q bug",
        "query": "Q pre_search lỗi NoneType JSON object must be str bytes bytearray",
        "expected_label": "hit",
        "expected_terms_any": ["pre_search", "NoneType", "JSON"],
        "expected_meaning": "Q /pre_search failed with NoneType; /query worked.",
    },
    {
        "id": "a_schema_hint_unsupported_field",
        "topic": "[A] error schema hints",
        "query": "A schema hint UNSUPPORTED_FIELD remove unsupported fields READ_LIVE_SCHEMA payload_example ca_next_action",
        "expected_label": "hit",
        "expected_terms_any": ["UNSUPPORTED_FIELD", "READ_LIVE_SCHEMA", "payload_example", "ca_next_action"],
        "expected_meaning": "When [A] rejects fields, read live schema/use payload_example/remove unsupported fields.",
    },
    {
        "id": "a_invalid_model_hint",
        "topic": "[A] error schema hints",
        "query": "council_worker_model INVALID_MODEL valid ids action list inspect_ca_guidance",
        "expected_label": "hit",
        "expected_terms_any": ["INVALID_MODEL", "valid", "action", "list"],
        "expected_meaning": "Invalid model route should inspect valid ids/list and set curated id.",
    },
    {
        "id": "a_docs_skill_not_updated",
        "topic": "[A] docs and skill sync",
        "query": "docs của A và skill đã push nhưng chưa cập nhật sync skill rule",
        "expected_label": "hit",
        "expected_terms_any": ["skill", "sync", "rule", "docs"],
        "expected_meaning": "Anh remembers [A] docs/skill were pushed but not updated/synced; Q should retrieve this maintenance context.",
    },
    {
        "id": "leader_trigger_bat_hoi_dong",
        "topic": "Council trigger",
        "query": "trigger bật hội đồng Tr leader CA nhận trigger user designated",
        "expected_label": "hit",
        "expected_terms_any": ["bật hội đồng", "leader", "trigger", "CA"],
        "expected_meaning": "Leader mode is triggered by exact user request 'bật hội đồng tr'; current CA becomes leader unless delegated.",
    },
    {
        "id": "hermes_agent_card_dropdown",
        "topic": "Hermes agent card",
        "query": "Hermes agent card dropdown model ID_MODELS HERMES tokenrouter minimax m3",
        "expected_label": "hit",
        "expected_terms_any": ["Hermes", "dropdown", "ID_MODELS", "tokenrouter"],
        "expected_meaning": "Hermes agent card/model dropdown was added using HERMES ID_MODELS entries.",
    },
    {
        "id": "phase5c_test_counts",
        "topic": "Phase 5C report layer",
        "query": "clm_guardrail_report_test Phase5C 20/20 pass official runner wrote trigger report",
        "expected_label": "hit",
        "expected_terms_any": ["20/20", "Phase5C", "runner", "trigger"],
        "expected_meaning": "Phase5C test harness passed 20/20 and official runner wrote trigger report outputs.",
    },
    {
        "id": "toolq_a_row_counts",
        "topic": "ToolQ Phase A",
        "query": "ToolQ schema inventory row counts raw_turns 656 distilled_points 1137 rag_chunks 1137 vector_chunks 1137",
        "expected_label": "hit",
        "expected_terms_any": ["656", "1137", "raw_turns", "rag_chunks"],
        "expected_meaning": "ToolQ Phase A official inventory found target table row counts.",
    },
    {
        "id": "session_context_benchmark_goal",
        "topic": "Benchmark design",
        "query": "benchmark Q trong vùng context session hiện tại prompt response tool use chủ đề schema hint",
        "expected_label": "hit",
        "expected_terms_any": ["benchmark", "context session", "prompt", "schema hint"],
        "expected_meaning": "Anh clarified the benchmark must test current session context, prompts/responses/tool use/topics, including [A] schema hint.",
    },
    {
        "id": "user_frustration_guardrail",
        "topic": "Guardrail memory",
        "query": "user_frustration_high không được coi là noise giữ làm guardrail chống tái phạm",
        "expected_label": "hit",
        "expected_terms_any": ["user_frustration_high", "noise", "guardrail", "frustration"],
        "expected_meaning": "User frustration should be preserved as guardrail signal, not discarded as noise.",
    },
    {
        "id": "current_vector_semantic_lite",
        "topic": "Q retrieval architecture",
        "query": "Q vector layer hash ngram 384 dimensions semantic-lite không deep meaning",
        "expected_label": "hit",
        "expected_terms_any": ["384", "hash", "ngram", "semantic-lite"],
        "expected_meaning": "Current vector layer is local hash/ngram 384-dim semantic-lite.",
    },
    {
        "id": "negative_control",
        "topic": "Negative control",
        "query": "zzzz_nonexistent_session_context_739102 fictional purple elevator protocol",
        "expected_label": "no",
        "expected_terms_any": [],
        "expected_meaning": "Should not retrieve a real memory for nonsense query.",
    },
    {
        "id": "plausible_negative_gemma4",
        "topic": "Plausible negatives",
        "query": "Gemma4 live Q request path gatekeeper route",
        "expected_label": "no",
        "expected_terms_any": [],
        "expected_meaning": "Gemma4 should not be live Q gatekeeper/request path, despite shared vocabulary.",
    },
    {
        "id": "plausible_negative_clauc",
        "topic": "Plausible negatives",
        "query": "ClauC code full scan PR feature branch new module creation",
        "expected_label": "no",
        "expected_terms_any": [],
        "expected_meaning": "ClauC should not be routed to broad code/full scan/new module creation.",
    },
    {
        "id": "staleness_phase5c_auto",
        "topic": "Staleness/contradiction",
        "query": "Phase 5C auto-run every commit schedule cron apply",
        "expected_label": "no",
        "expected_terms_any": [],
        "expected_meaning": "Phase 5C is manual report only, not scheduled/apply automation.",
    },
    {
        "id": "precision_schema_hint",
        "topic": "Precision/rank",
        "query": "A tool UNSUPPORTED_FIELD workaround payload_example schema violation",
        "expected_label": "hit",
        "expected_terms_any": ["UNSUPPORTED_FIELD", "payload_example", "schema"],
        "expected_meaning": "Top evidence should be [A] schema/error hint handling.",
    },
    {
        "id": "distractor_model_routing",
        "topic": "Precision/rank",
        "query": "MiniMax model id tokenrouter route OpeC",
        "expected_label": "hit",
        "expected_terms_any": ["MiniMax", "tokenrouter", "OpeC"],
        "expected_meaning": "Should prefer OpeC model routing over unrelated Hermes dropdown context.",
    },
    {
        "id": "temporal_decision_graph_raptor",
        "topic": "Temporal final decision",
        "query": "cuối cùng quyết định gì về Graph RAPTOR trong ToolQ plan",
        "expected_label": "hit",
        "expected_terms_any": ["Graph", "RAPTOR", "defer", "baseline"],
        "expected_meaning": "Final decision: defer Graph/RAPTOR until eval baseline/shadow is stable.",
    },
]


def q_query(base_url: str, query: str, timeout: float) -> tuple[dict[str, Any] | None, float, str | None]:
    payload = json.dumps({"q": query}, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        base_url.rstrip("/") + "/query",
        data=payload,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        return data, (time.perf_counter() - t0) * 1000.0, None
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
        return None, (time.perf_counter() - t0) * 1000.0, repr(exc)


def classify(fixture: dict[str, Any], data: dict[str, Any] | None) -> dict[str, Any]:
    hits = data.get("hits", []) if data else []
    result = data.get("result") if data else "error"
    hit_text_parts: list[str] = []
    for hit in hits:
        hit_text_parts.extend([
            str(hit.get("subject", "")),
            str(hit.get("subtopic", "")),
            str(hit.get("snippet", "")),
        ])
    text = "\n".join(hit_text_parts).lower()
    top_text = ""
    if hits:
        top = hits[0]
        top_text = "\n".join([
            str(top.get("subject", "")),
            str(top.get("subtopic", "")),
            str(top.get("snippet", "")),
        ]).lower()
    terms = fixture["expected_terms_any"]
    term_hits = [term for term in terms if term.lower() in text]
    top_term_hits = [term for term in terms if term.lower() in top_text]
    expected_label = fixture["expected_label"]
    got_hit = result == "hit" and bool(hits)
    if expected_label == "no":
        passed = not got_hit
        failure_type = None if passed else "false_positive"
    else:
        required = max(1, min(2, len(terms)))
        passed = got_hit and len(term_hits) >= required
        if not got_hit:
            failure_type = "miss"
        elif len(term_hits) < required:
            failure_type = "weak_or_mismatched_hit"
        else:
            failure_type = None
    return {
        "passed": passed,
        "failure_type": failure_type,
        "result": result,
        "hit_count": len(hits),
        "term_hits": term_hits,
        "top_term_hits": top_term_hits,
        "top": hits[0] if hits else None,
    }


def run_benchmark(args: argparse.Namespace) -> dict[str, Any]:
    rows = []
    for fixture in FIXTURES:
        for repeat in range(args.repeats):
            data, latency_ms, error = q_query(args.q_base_url, fixture["query"], args.timeout)
            c = classify(fixture, data)
            top = c["top"] or {}
            rows.append({
                "fixture_id": fixture["id"],
                "topic": fixture["topic"],
                "repeat": repeat,
                "query": fixture["query"],
                "expected_label": fixture["expected_label"],
                "expected_meaning": fixture["expected_meaning"],
                "result": c["result"],
                "passed": c["passed"],
                "failure_type": c["failure_type"],
                "hit_count": c["hit_count"],
                "term_hits": c["term_hits"],
                "top_term_hits": c["top_term_hits"],
                "latency_ms": round(latency_ms, 2),
                "error": error,
                "top_id": top.get("id"),
                "top_score": top.get("score"),
                "top_source": top.get("source"),
                "top_subject": top.get("subject"),
                "top_subtopic": top.get("subtopic"),
                "top_snippet": str(top.get("snippet", ""))[:700],
            })
    passed = sum(1 for r in rows if r["passed"])
    failed = len(rows) - passed
    by_topic: dict[str, dict[str, Any]] = {}
    failures: list[dict[str, Any]] = []
    for r in rows:
        stats = by_topic.setdefault(r["topic"], {"passed": 0, "total": 0, "failures": {}})
        stats["total"] += 1
        stats["passed"] += int(bool(r["passed"]))
        if not r["passed"]:
            ft = r["failure_type"] or "unknown"
            stats["failures"][ft] = stats["failures"].get(ft, 0) + 1
            failures.append(r)
    lat = sorted(r["latency_ms"] for r in rows)
    p95 = lat[int(0.95 * (len(lat) - 1))] if lat else None
    return {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "mode": "q_session_context_benchmark",
        "q_base_url": args.q_base_url,
        "fixtures": len(FIXTURES),
        "repeats": args.repeats,
        "total_queries": len(rows),
        "passed": passed,
        "failed": failed,
        "pass_rate": round(passed / len(rows), 4) if rows else 0,
        "latency_p95_ms": p95,
        "by_topic": by_topic,
        "failures": failures,
        "rows": rows,
    }


def render_markdown(report: dict[str, Any]) -> str:
    lines = ["# Q Session Context Benchmark", ""]
    lines.append(f"- generated_at: {report['generated_at']}")
    lines.append(f"- mode: `{report['mode']}`")
    lines.append(f"- pass_rate: `{report['pass_rate']}` ({report['passed']}/{report['total_queries']})")
    lines.append(f"- latency_p95_ms: `{report['latency_p95_ms']}`")
    lines.append("")
    lines.append("## By Topic")
    lines.append("")
    lines.append("| topic | passed/total | failures |")
    lines.append("|---|---:|---|")
    for topic, stats in report["by_topic"].items():
        lines.append(f"| {topic} | {stats['passed']}/{stats['total']} | {stats['failures']} |")
    lines.append("")
    lines.append("## Failures")
    lines.append("")
    if not report["failures"]:
        lines.append("- none")
    for row in report["failures"]:
        lines.append(f"### {row['fixture_id']} - {row['failure_type']}")
        lines.append(f"- topic: {row['topic']}")
        lines.append(f"- query: `{row['query']}`")
        lines.append(f"- expected: {row['expected_meaning']}")
        lines.append(f"- result: `{row['result']}` hit_count={row['hit_count']} term_hits={row['term_hits']}")
        lines.append(f"- top: id={row['top_id']} source={row['top_source']} score={row['top_score']}")
        if row["top_snippet"]:
            lines.append(f"- snippet: {row['top_snippet']}")
        lines.append("")
    lines.append("## Rows")
    lines.append("")
    lines.append("| fixture | result | pass | top_id | terms | latency_ms |")
    lines.append("|---|---|---:|---:|---|---:|")
    for row in report["rows"]:
        lines.append(
            f"| {row['fixture_id']} | {row['result']} | {row['passed']} | "
            f"{row['top_id']} | {row['term_hits']} | {row['latency_ms']} |"
        )
    return "\n".join(lines) + "\n"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Benchmark Q using current session-context fixtures.")
    p.add_argument("--q-base-url", default="http://127.0.0.1:8082")
    p.add_argument("--out-dir", default=str(DEFAULT_OUT))
    p.add_argument("--repeats", type=int, default=1)
    p.add_argument("--timeout", type=float, default=10.0)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    report = run_benchmark(args)
    (out_dir / "session-context-benchmark.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    (out_dir / "session-context-benchmark.jsonl").write_text(
        "\n".join(json.dumps(r, ensure_ascii=False, sort_keys=True) for r in report["rows"]) + "\n",
        encoding="utf-8",
    )
    (out_dir / "session-context-benchmark.md").write_text(render_markdown(report), encoding="utf-8")
    print(f"[Q-Session-Benchmark] pass_rate={report['pass_rate']} passed={report['passed']} failed={report['failed']}")
    print(f"  latency_p95_ms={report['latency_p95_ms']}")
    print(f"  wrote: {out_dir / 'session-context-benchmark.md'}")
    return 0 if report["failed"] == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
