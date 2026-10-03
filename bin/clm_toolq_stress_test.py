#!/usr/bin/env python3
"""ToolQ stress + baseline quality probe.

Runs read-only stress checks against the Phase5C report layer, ToolQ Phase A
schema inventory, and the Q /query endpoint across multiple topics.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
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
BIN = Path(__file__).resolve().parent
DEFAULT_OUT = HOME / "staging" / "toolq-shadow" / "stress"
REPORT_SCRIPT = BIN / "clm_guardrail_report.py"
INVENTORY_SCRIPT = BIN / "clm_toolq_schema_inventory.py"


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def write_jsonl(path: Path, records: list[dict[str, Any]], bad_every: int = 0) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines: list[str] = []
    for idx, rec in enumerate(records, start=1):
        if bad_every and idx % bad_every == 0:
            lines.append("{not valid json")
        lines.append(json.dumps(rec, ensure_ascii=False, sort_keys=True))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def phase5c_stress(out_dir: Path, count: int) -> dict[str, Any]:
    tmp = Path(tempfile.mkdtemp(prefix="phase5c stress path "))
    packets = []
    recs = []
    for i in range(count):
        risk = "high" if i % 5 == 0 else ("medium-high" if i % 3 == 0 else "medium")
        rec = "recommend_accept" if risk == "high" else "needs_more_evidence"
        packets.append({
            "packet_id": f"rp_{i:05d}",
            "candidate_id": f"gr_{i:05d}",
            "candidate_type": "risk_trend_candidate" if i % 2 == 0 else "coverage_gap",
            "proposed_action": "stress_readonly_check",
            "risk_class": risk,
            "priority_score": round(1.0 - (i % 100) / 1000.0, 4),
            "manual_only": i % 97 == 0,
        })
        recs.append({
            "recommendation_id": f"rc_{i:05d}",
            "packet_id": f"rp_{i:05d}",
            "candidate_id": f"gr_{i:05d}",
            "candidate_type": packets[-1]["candidate_type"],
            "recommendation": "manual_only_blocked" if i % 97 == 0 else rec,
            "risk_class": risk,
            "priority_score": packets[-1]["priority_score"],
            "evidence_strength": "strong" if i % 4 == 0 else "weak",
            "required_tests_to_run_before_apply": ["readonly_stress_check"],
            "blocked_reason": "manual_only" if i % 97 == 0 else "",
            "apply_status": "recommendation_only",
        })
    packets_path = tmp / "review-packets.jsonl"
    recs_path = tmp / "recommendations.jsonl"
    e2e_path = tmp / "integrated-run_meta.json"
    write_jsonl(packets_path, packets)
    write_jsonl(recs_path, recs, bad_every=max(count // 20, 1))
    e2e_path.write_text(json.dumps({"mode": "dry_run", "mutations": 0}), encoding="utf-8")
    report_out = out_dir / "phase5c_stress"
    cmd = [
        sys.executable, str(REPORT_SCRIPT),
        "--packets", str(packets_path),
        "--recommendations", str(recs_path),
        "--e2e-meta", str(e2e_path),
        "--out-dir", str(report_out),
        "--top", "25",
        "--now-epoch", "1800000000",
    ]
    t0 = time.perf_counter()
    cp = subprocess.run(cmd, text=True, capture_output=True, timeout=60)
    elapsed = round((time.perf_counter() - t0) * 1000, 2)
    result: dict[str, Any] = {
        "name": "phase5c_stress",
        "input_packets": count,
        "returncode": cp.returncode,
        "elapsed_ms": elapsed,
        "stdout_tail": cp.stdout[-1000:],
        "stderr_tail": cp.stderr[-1000:],
        "pass": False,
    }
    if cp.returncode == 0:
        report = json.loads((report_out / "trigger-report.json").read_text(encoding="utf-8"))
        meta = json.loads((report_out / "trigger-run_meta.json").read_text(encoding="utf-8"))
        result.update({
            "mode": report.get("mode"),
            "mutations": report.get("mutations"),
            "counts": report.get("counts"),
            "malformed_total": report.get("malformed_total"),
            "triggers": report.get("triggers", {}).get("fired"),
            "top_accepts_len": len(report.get("top_accepts", [])),
            "needs_more_len": len(report.get("needs_more_evidence", [])),
            "manual_blocked_len": len(report.get("manual_blocked", [])),
            "meta_mutations": meta.get("mutations"),
        })
        result["pass"] = (
            report.get("mode") == "manual_report_only"
            and report.get("mutations") == 0
            and meta.get("mutations") == 0
            and len(report.get("top_accepts", [])) <= 25
            and report.get("malformed_total", 0) > 0
        )
    return result


def make_large_db(path: Path, n: int) -> None:
    con = sqlite3.connect(path)
    try:
        con.executescript(
            """
            CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, session_id TEXT, body TEXT, created_at TEXT);
            CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, point TEXT);
            CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, source_table TEXT, source_id INTEGER, text TEXT);
            CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY, rag_chunk_id INTEGER, vector BLOB);
            """
        )
        con.executemany(
            "INSERT INTO raw_turns(session_id, body, created_at) VALUES(?, ?, ?)",
            ((f"s{i%20}", f"RAW_SECRET_BODY_{i}", "2026-01-01") for i in range(n)),
        )
        con.executemany(
            "INSERT INTO distilled_points(raw_turn_id, point) VALUES(?, ?)",
            ((i, f"POINT_SECRET_{i}") for i in range(1, n + 1)),
        )
        con.executemany(
            "INSERT INTO rag_chunks(source_table, source_id, text) VALUES('raw_turns', ?, ?)",
            ((i, f"CHUNK_SECRET_{i}") for i in range(1, n + 1)),
        )
        con.executemany(
            "INSERT INTO vector_chunks(rag_chunk_id, vector) VALUES(?, x'0001')",
            ((i,) for i in range(1, n + 1)),
        )
        con.commit()
    finally:
        con.close()


def inventory_stress(out_dir: Path, rows: int, audit_dirs: int) -> dict[str, Any]:
    tmp = Path(tempfile.mkdtemp(prefix="toolq inv stress path "))
    db = tmp / "librarian.db"
    chroma = tmp / "chroma"
    audit = tmp / "gemma-audit"
    inv_out = out_dir / "inventory_stress"
    chroma.mkdir()
    (chroma / "chroma.sqlite3").write_bytes(b"sqlite placeholder")
    for name in ("data_level0.bin", "header.bin", "length.bin", "link_lists.bin"):
        (chroma / name).write_bytes(b"x" * 1024)
    for i in range(audit_dirs):
        d = audit / f"run_{i:04d}"
        d.mkdir(parents=True)
        (d / "librarian.db").write_bytes(b"x" * (1024 + i))
    make_large_db(db, rows)
    before = db.stat().st_size
    cmd = [
        sys.executable, str(INVENTORY_SCRIPT),
        "--db", str(db),
        "--chroma-dir", str(chroma),
        "--gemma-audit-dir", str(audit),
        "--out-dir", str(inv_out),
    ]
    t0 = time.perf_counter()
    cp = subprocess.run(cmd, text=True, capture_output=True, timeout=60)
    elapsed = round((time.perf_counter() - t0) * 1000, 2)
    result: dict[str, Any] = {
        "name": "inventory_stress",
        "input_rows_per_target": rows,
        "audit_dirs": audit_dirs,
        "returncode": cp.returncode,
        "elapsed_ms": elapsed,
        "db_size_unchanged": db.stat().st_size == before,
        "stdout_tail": cp.stdout[-1000:],
        "stderr_tail": cp.stderr[-1000:],
        "pass": False,
    }
    if cp.returncode == 0:
        inv_text = (inv_out / "schema-inventory.md").read_text(encoding="utf-8")
        inv = json.loads((inv_out / "schema-inventory.json").read_text(encoding="utf-8"))
        result.update({
            "mode": inv.get("mode"),
            "mutations": inv.get("mutations"),
            "query_only": inv.get("sqlite", {}).get("query_only"),
            "target_counts": inv.get("sqlite", {}).get("target_tables", {}).get("row_counts"),
            "cleanup_candidates": len(inv.get("gemma_audit", {}).get("cleanup_recommendations", [])),
            "raw_content_leaked": any(s in inv_text for s in ("RAW_SECRET_BODY_", "POINT_SECRET_", "CHUNK_SECRET_")),
        })
        result["pass"] = (
            inv.get("mode") == "read_only_schema_inventory"
            and inv.get("mutations") == 0
            and inv.get("sqlite", {}).get("query_only") == 1
            and result["db_size_unchanged"]
            and not result["raw_content_leaked"]
        )
    return result


FIXTURES = [
    {
        "id": "gemma4_pipeline",
        "topic": "Gemma4/Q pipeline",
        "query": "gemma4 đã được plug vào Q chưa và vai trò offline reviewer là gì",
        "expected": ["Gemma4", "offline", "gatekeeper", "Q"],
        "expected_label": "hit",
    },
    {
        "id": "phase5c",
        "topic": "Guardrail Phase5C",
        "query": "Phase 5C guardrail report runner test official output",
        "expected": ["Phase 5C", "report", "runner", "test"],
        "expected_label": "hit",
    },
    {
        "id": "toolq_shadow",
        "topic": "ToolQ shadow",
        "query": "ToolQ Eval Harness rag_chunks_v2_candidates shadow JSONL",
        "expected": ["Eval Harness", "rag_chunks_v2", "shadow"],
        "expected_label": "hit",
    },
    {
        "id": "leader_routing",
        "topic": "Council routing",
        "query": "leader rule ClauC judgement fix bug Codo code ComC OpeC route",
        "expected": ["ClauC", "judgement", "fix"],
        "expected_label": "hit",
    },
    {
        "id": "minimax_m3",
        "topic": "MiniMax M3 routing",
        "query": "OpeC 2 MiniMax M3 ComC 2 model routing",
        "expected": ["MiniMax", "OpeC", "ComC"],
        "expected_label": "hit",
    },
    {
        "id": "desktop_snapshot_bug",
        "topic": "Codex Desktop snapshot bug",
        "query": "Codex Desktop PowerShell shell snapshot not supported bug snapshot block",
        "expected": ["snapshot", "PowerShell", "Codex"],
        "expected_label": "hit",
    },
    {
        "id": "unicode_vn",
        "topic": "Vietnamese unicode",
        "query": "tiếng Việt unicode dấu trong Q test và memory",
        "expected": ["unicode", "tiếng Việt"],
        "expected_label": "hit",
    },
    {
        "id": "frustration_guardrail",
        "topic": "Frustration guardrail",
        "query": "user_frustration_high không được coi là noise guardrail",
        "expected": ["frustration", "noise", "guardrail"],
        "expected_label": "hit",
    },
    {
        "id": "nonexistent_negative",
        "topic": "Negative control",
        "query": "zzzz_topic_that_should_not_exist_739102 fictional banana protocol",
        "expected": [],
        "expected_label": "no",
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


def q_quality_probe(out_dir: Path, base_url: str, repeats: int) -> dict[str, Any]:
    rows: list[dict[str, Any]] = []
    for fixture in FIXTURES:
        for rep in range(repeats):
            data, latency, error = q_query(base_url, fixture["query"], 10)
            hits = data.get("hits", []) if data else []
            snippets = "\n".join(str(h.get("snippet", "")) for h in hits[:5])
            text = json.dumps(data, ensure_ascii=False) if data else ""
            expected_terms = fixture["expected"]
            term_hits = [t for t in expected_terms if t.lower() in text.lower()]
            got_hit = bool(hits) and (data or {}).get("result") == "hit"
            expected_label = fixture["expected_label"]
            passed = (got_hit and len(term_hits) >= max(1, min(2, len(expected_terms)))) if expected_label == "hit" else not got_hit
            rows.append({
                "fixture_id": fixture["id"],
                "topic": fixture["topic"],
                "repeat": rep,
                "expected_label": expected_label,
                "result": (data or {}).get("result") if data else "error",
                "ok": (data or {}).get("ok") if data else False,
                "hit_count": len(hits),
                "latency_ms": round(latency, 2),
                "top_score": hits[0].get("score") if hits else None,
                "top_source": hits[0].get("source") if hits else None,
                "term_hits": term_hits,
                "pass": passed,
                "error": error,
                "top_snippet": snippets[:500],
            })
    out_path = out_dir / "q-quality-results.jsonl"
    out_path.write_text("\n".join(json.dumps(r, ensure_ascii=False, sort_keys=True) for r in rows) + "\n", encoding="utf-8")
    latencies = [r["latency_ms"] for r in rows if isinstance(r["latency_ms"], (int, float))]
    latencies_sorted = sorted(latencies)
    passed = sum(1 for r in rows if r["pass"])
    by_topic = {}
    for r in rows:
        by_topic.setdefault(r["topic"], {"pass": 0, "total": 0})
        by_topic[r["topic"]]["total"] += 1
        by_topic[r["topic"]]["pass"] += int(bool(r["pass"]))
    p95 = latencies_sorted[int(0.95 * (len(latencies_sorted) - 1))] if latencies_sorted else None
    return {
        "name": "q_quality_probe",
        "base_url": base_url,
        "fixtures": len(FIXTURES),
        "repeats": repeats,
        "total_queries": len(rows),
        "passed": passed,
        "failed": len(rows) - passed,
        "pass_rate": round(passed / len(rows), 4) if rows else 0,
        "latency_p95_ms": p95,
        "by_topic": by_topic,
        "results_path": str(out_path),
        "pass": passed == len(rows),
    }


def render_summary(report: dict[str, Any]) -> str:
    lines = ["# ToolQ Stress + Quality Report", ""]
    lines.append(f"- generated_at: {report['generated_at']}")
    lines.append(f"- overall_pass: `{report['overall_pass']}`")
    lines.append("")
    for section in ("phase5c", "inventory", "q_quality"):
        item = report[section]
        lines.append(f"## {section}")
        lines.append("")
        lines.append(f"- pass: `{item.get('pass')}`")
        for key, value in item.items():
            if key in {"stdout_tail", "stderr_tail", "by_topic"}:
                continue
            lines.append(f"- {key}: `{value}`")
        if "by_topic" in item:
            lines.append("")
            lines.append("| topic | pass/total |")
            lines.append("|---|---:|")
            for topic, stats in item["by_topic"].items():
                lines.append(f"| {topic} | {stats['pass']}/{stats['total']} |")
        lines.append("")
    return "\n".join(lines) + "\n"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run ToolQ stress and quality probes.")
    p.add_argument("--out-dir", default=str(DEFAULT_OUT))
    p.add_argument("--phase5c-count", type=int, default=1000)
    p.add_argument("--inventory-rows", type=int, default=5000)
    p.add_argument("--inventory-audit-dirs", type=int, default=50)
    p.add_argument("--q-base-url", default="http://127.0.0.1:8082")
    p.add_argument("--q-repeats", type=int, default=2)
    p.add_argument("--skip-q", action="store_true")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    phase5c = phase5c_stress(out_dir, args.phase5c_count)
    inventory = inventory_stress(out_dir, args.inventory_rows, args.inventory_audit_dirs)
    q_quality = {"name": "q_quality_probe", "pass": True, "skipped": True}
    if not args.skip_q:
        q_quality = q_quality_probe(out_dir, args.q_base_url, args.q_repeats)
    report = {
        "generated_at": now_iso(),
        "overall_pass": bool(phase5c.get("pass") and inventory.get("pass") and q_quality.get("pass")),
        "phase5c": phase5c,
        "inventory": inventory,
        "q_quality": q_quality,
    }
    (out_dir / "stress-report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    (out_dir / "stress-report.md").write_text(render_summary(report), encoding="utf-8")
    print(f"[ToolQ-Stress] overall_pass={report['overall_pass']}")
    print(f"  phase5c_pass={phase5c.get('pass')} elapsed_ms={phase5c.get('elapsed_ms')}")
    print(f"  inventory_pass={inventory.get('pass')} elapsed_ms={inventory.get('elapsed_ms')}")
    print(f"  q_quality_pass={q_quality.get('pass')} pass_rate={q_quality.get('pass_rate')}")
    print(f"  wrote: {out_dir / 'stress-report.md'}")
    return 0 if report["overall_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
