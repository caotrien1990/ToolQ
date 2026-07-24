#!/usr/bin/env python3
"""Zone pilot mid-mode test for PREDEVINE/DEVINE rollout.

Runs a small sandbox pipeline:
ingest -> distill -> schema -> VERIFY mock -> vector -> query -> feedback -> delete.
The harness never mutates the live ToolQ DB.
"""
from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
import sys
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import clm_librarian_api as api
import clm_librarian_distill as distill
import clm_librarian_vector as vector
import clm_qwen_feedback as feedback
import clm_qwen_harness_foundation as foundation
import clm_qwen_schema_migration as schema_migration
import clm_qwen_verify_runner as verify


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PLAN_ROOT = Path(r"D:\BR\Working\toolq_qwen_pipeline_brainstorm_20260630")
DEFAULT_OUT = DEFAULT_PLAN_ROOT / "execution" / "zone_pilot_midmode"


@dataclass
class Check:
    name: str
    status: str
    severity: str
    detail: str = ""


class Pilot:
    def __init__(self, out_dir: Path, keep: bool = False) -> None:
        self.out_dir = out_dir
        self.keep = keep
        self.checks: list[Check] = []
        self.bugs: list[dict[str, Any]] = []
        self.work_dir: Path | None = None
        self.db: Path | None = None
        self.old_api_db: Path | None = None

    def check(self, name: str, condition: bool, detail: str = "", severity: str = "INFO") -> None:
        self.checks.append(Check(name, "PASS" if condition else "FAIL", severity, detail))
        if not condition:
            self.bugs.append({"name": name, "severity": severity, "detail": detail})
            if severity == "HEAVY":
                raise RuntimeError(f"heavy_bug:{name}:{detail}")

    def setup(self) -> None:
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.work_dir = Path(tempfile.mkdtemp(prefix="toolq-zone-pilot-"))
        self.db = self.work_dir / "librarian.db"
        self.create_raw_turns_db(self.db)
        self.old_api_db = api.DB_PATH
        api.DB_PATH = self.db

    def cleanup(self) -> None:
        if self.old_api_db is not None:
            api.DB_PATH = self.old_api_db
        if self.work_dir is not None and not self.keep:
            shutil.rmtree(self.work_dir, ignore_errors=True)

    @staticmethod
    def create_raw_turns_db(path: Path) -> None:
        con = sqlite3.connect(path)
        con.executescript(
            """
            CREATE TABLE raw_turns (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                writer TEXT,
                session_id TEXT,
                project TEXT,
                source_path TEXT,
                source_line_start INTEGER,
                source_line_end INTEGER,
                source_user_id TEXT,
                source_assistant_id TEXT,
                turn_index INTEGER,
                user_timestamp TEXT,
                assistant_timestamp TEXT,
                user_prompt TEXT,
                assistant_response TEXT,
                prompt_sha256 TEXT,
                response_sha256 TEXT,
                content_hash TEXT UNIQUE,
                redacted INTEGER,
                status TEXT,
                created_at TEXT,
                zone TEXT,
                source_type TEXT,
                deleted_at TEXT
            );
            CREATE TABLE distilled_points (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                raw_turn_id INTEGER NOT NULL,
                subject TEXT NOT NULL,
                subtopic TEXT,
                point TEXT NOT NULL,
                point_type TEXT,
                confidence REAL NOT NULL,
                evidence_snippet TEXT,
                verify_status TEXT NOT NULL,
                rag_indexed INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                observation_count INTEGER NOT NULL DEFAULT 1,
                session_ids TEXT NOT NULL DEFAULT '[]',
                last_seen TEXT,
                tags TEXT NOT NULL DEFAULT '[]',
                mood TEXT NOT NULL DEFAULT 'neutral',
                priority INTEGER NOT NULL DEFAULT 1,
                deleted_at TEXT,
                FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)
            );
            """
        )
        con.commit()
        con.close()

    def ingest_manual(self, zone: str, subzone: str, content: str, session_id: str, source_path: str) -> int:
        result = api.handle_ingest_path(
            {
                "source_type": "manual_text",
                "content": content,
                "session_id": session_id,
                "project": "toolq-zone-pilot",
                "source_path": source_path,
                "writer": "codo",
                "zone": zone,
                "subzone": subzone,
            }
        )
        self.check(f"ingest manual {zone}", bool(result.get("ok")) and int(result.get("inserted", 0)) == 1, json.dumps(result, ensure_ascii=False), "HEAVY")
        return int(result["inserted_id"])

    def ingest_file_copy(self, source: Path, zone: str, subzone: str, session_id: str) -> int:
        assert self.work_dir is not None
        dst = self.work_dir / source.name
        shutil.copy2(source, dst)
        result = api.handle_ingest_path(
            {
                "source_type": "file",
                "path": str(dst),
                "session_id": session_id,
                "project": "toolq-zone-pilot",
                "writer": "codo",
                "zone": zone,
                "subzone": subzone,
            }
        )
        self.check(f"ingest file {source.name} {zone}", bool(result.get("ok")) and int(result.get("inserted", 0)) >= 1, json.dumps(result, ensure_ascii=False), "HEAVY")
        return int(result["inserted_id"])

    def run_distill_schema_verify_vector(self) -> dict[str, Any]:
        assert self.db is not None
        with schema_migration.connect(self.db) as con0:
            pre_migration = schema_migration.apply_migration(con0, expected_count=None)
        self.check("schema migration pre-distill applied", bool(pre_migration["after"]["existing_qwen_columns"]), json.dumps(pre_migration["after"], ensure_ascii=False), "HEAVY")

        con = sqlite3.connect(self.db)
        distill.init_db(con)
        stats = distill.distill(
            con,
            argparse.Namespace(limit=20, include_distilled=False, dry_run=False, max_points_per_turn=6),
        )
        con.close()
        self.check("distill creates points", int(stats["points_created"]) >= 3, str(stats), "HEAVY")

        with schema_migration.connect(self.db) as con2:
            migration = schema_migration.apply_migration(con2, expected_count=None)
        self.check("schema migration post-distill idempotent", bool(migration["after"]["existing_qwen_columns"]), json.dumps(migration["after"], ensure_ascii=False), "HEAVY")

        with foundation.connect(self.db) as con_foundation:
            foundation.apply_foundation(con_foundation, self.work_dir / "harness_config.json")
            foundation.validate_foundation(con_foundation, self.work_dir / "harness_config.json")
        self.check("foundation harness tables applied", True, "status_transition_log+harness_evidence", "HEAVY")

        result = verify.run(self.verify_args(self.db))
        self.check("qnight mid verify mock apply", result.get("mode") == "apply" and int(result.get("candidates", 0)) > 0, json.dumps(result, ensure_ascii=False), "HEAVY")

        con3 = sqlite3.connect(self.db)
        con3.row_factory = sqlite3.Row
        stats_v = vector.index_vectors(con3, limit=100, reindex=False)
        con3.close()
        self.check(
            "vectorize qwen v2 blocked before feedback",
            stats_v.get("target") == vector.QWEN_VECTOR_TABLE
            and int(stats_v.get("seen", -1)) == 0
            and int(stats_v.get("indexed", -1)) == 0,
            str(stats_v),
            "HEAVY",
        )
        return {"distill": stats, "verify": result, "vector": stats_v}

    @staticmethod
    def verify_args(db: Path) -> Any:
        return type(
            "Args",
            (),
            {
                "db": str(db),
                "run_id": "zone_pilot_midmode",
                "limit": 100,
                "scorer": "confidence_mock",
                "llama_cli": "llama-cli.exe",
                "qwen_model": "Qwen3-Coder-30B-A3B-Instruct-Q3_K_M.gguf",
                "llama_timeout_sec": 30,
                "ngl": 0,
                "max_tokens": 160,
                "ctx_size": 2048,
                "prompt_format": "auto",
                "verify_latency_budget_ms": 2000.0,
                "calibration_min_sample": 300,
                "allow_local_llm": False,
                "apply": True,
                "allow_mock_apply": True,
            },
        )()

    def benchmark_query(self, zone: str, subzone: str, query: str, expected: str, label: str) -> list[dict[str, Any]]:
        assert self.db is not None
        old = api.DB_PATH
        api.DB_PATH = self.db
        try:
            result = api.handle_query({"query": query, "top_k": 5, "zone": zone, "subzone": subzone})
        finally:
            api.DB_PATH = old
        hits = result.get("hits") or []
        joined = "\n".join(str(h.get("snippet") or h.get("chunk_text") or h) for h in hits)
        self.check(f"benchmark {label}", bool(result.get("ok")) and expected.lower() in joined.lower(), json.dumps(result, ensure_ascii=False)[:1000], "LIGHT")
        return hits

    def feedback_tests(self) -> None:
        assert self.db is not None
        con = sqlite3.connect(self.db)
        con.row_factory = sqlite3.Row
        try:
            zone1 = con.execute(
                """
                SELECT dp.id FROM distilled_points dp
                JOIN raw_turns rt ON rt.id=dp.raw_turn_id
                WHERE rt.zone='Z1'
                ORDER BY dp.id LIMIT 1
                """
            ).fetchone()
            self.check("zone1 point exists for feedback", zone1 is not None, "missing Z1 point", "HEAVY")
            z1_id = int(zone1["id"])

            before = con.execute("SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id=?", (z1_id,)).fetchone()
            self.benchmark_query("Z1", "meta", "OpenRouter Qwen drift guard", "OpenRouter", "zone1 silent usage")
            after = con.execute("SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id=?", (z1_id,)).fetchone()
            self.check("zone1 silent usage does not mutate state", tuple(before) == tuple(after), f"before={tuple(before)} after={tuple(after)}", "HEAVY")

            try:
                feedback.apply_human_override(con, z1_id)
                human_blocked = False
            except PermissionError as exc:
                human_blocked = "human_override_blocked_for_zone1" in str(exc)
            self.check("zone1 human override blocked", human_blocked, "human_override unexpectedly allowed", "HEAVY")

            con.execute("UPDATE distilled_points SET qwen_verify_status='needs_review', vector_eligible=0, verify_source='qwen_auto' WHERE id=?", (z1_id,))
            con.commit()
            pos = feedback.record_feedback(con, z1_id, "rating", "codo-session-zone1", rating=5, query="route rule qwen")
            row = con.execute("SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id=?", (z1_id,)).fetchone()
            self.check("zone1 explicit positive feedback promotes", row["qwen_verify_status"] == "semantic_verified" and row["vector_eligible"] == 1 and row["verify_source"] == "agent_feedback_promote", json.dumps(pos, ensure_ascii=False), "HEAVY")

            con.execute("UPDATE distilled_points SET qwen_verify_status='semantic_verified', vector_eligible=1, verify_source='qwen_auto' WHERE id=?", (z1_id,))
            con.commit()
            for idx, fb in enumerate(("wrong", "missing", "contradicted"), start=1):
                feedback.record_feedback(con, z1_id, fb, f"ca-neg-{idx}", query="bad result", now=f"2026-07-0{idx}T00:00:00+00:00")
            row2 = con.execute("SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id=?", (z1_id,)).fetchone()
            self.check("zone1 explicit negative feedback quarantines", row2["qwen_verify_status"] == "quarantine" and row2["vector_eligible"] == 0 and row2["verify_source"] == "agent_quarantine", str(tuple(row2)), "HEAVY")

            for zone, subzone, label in (("Z2", "schema", "zone2"), ("Z3", "docs", "zone3")):
                row = con.execute(
                    """
                    SELECT dp.id FROM distilled_points dp
                    JOIN raw_turns rt ON rt.id=dp.raw_turn_id
                    JOIN zone_index zi ON zi.raw_turn_id=rt.id
                    WHERE zi.zone=? AND zi.subzone=?
                    ORDER BY dp.id LIMIT 1
                    """,
                    (zone, subzone),
                ).fetchone()
                self.check(f"{label} point exists for CA feedback", row is not None, f"missing {zone}/{subzone}", "HEAVY")
                pid = int(row["id"])
                con.execute("UPDATE distilled_points SET qwen_verify_status='needs_review', vector_eligible=0, verify_source='qwen_auto' WHERE id=?", (pid,))
                con.commit()
                result = feedback.record_feedback(con, pid, "correct", f"ca-{label}", query=f"{label} benchmark")
                state = con.execute("SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id=?", (pid,)).fetchone()
                self.check(f"{label} CA feedback promotes", state["qwen_verify_status"] == "semantic_verified" and state["verify_source"] == "agent_feedback_promote", json.dumps(result, ensure_ascii=False), "HEAVY")
        finally:
            con.close()

    def delete_tests(self) -> None:
        assert self.db is not None
        old = api.DB_PATH
        api.DB_PATH = self.db
        try:
            pre = api.handle_query({"query": "PREDEVINE_CONSOLE_PLAN", "zone": "Z2", "subzone": "schema", "top_k": 5})
            dev = api.handle_query({"query": "DEVINE BREAKDOWN PLAN", "zone": "Z3", "subzone": "docs", "top_k": 5})
            pre_ids = [int(h["raw_turn_id"]) for h in pre.get("hits", []) if h.get("raw_turn_id")]
            dev_ids = [int(h["raw_turn_id"]) for h in dev.get("hits", []) if h.get("raw_turn_id")]
            ids = sorted(set(pre_ids + dev_ids))
            self.check("delete target ids found", bool(ids), f"pre={pre_ids} dev={dev_ids}", "HEAVY")
            delete = api.handle_filter_delete({"raw_turn_ids": ids, "actor": "zone-pilot", "reason": "post-benchmark cleanup"})
            self.check("soft delete predevine/devine rows", bool(delete.get("ok")) and int(delete.get("affected", 0)) > 0, json.dumps(delete, ensure_ascii=False), "HEAVY")
            after_pre = api.handle_query({"query": "PREDEVINE_CONSOLE_PLAN", "zone": "Z2", "subzone": "schema", "top_k": 5})
            after_dev = api.handle_query({"query": "DEVINE BREAKDOWN PLAN", "zone": "Z3", "subzone": "docs", "top_k": 5})
            self.check("deleted predevine not retrieved", not after_pre.get("hits"), json.dumps(after_pre, ensure_ascii=False)[:1000], "HEAVY")
            self.check("deleted devine not retrieved", not after_dev.get("hits"), json.dumps(after_dev, ensure_ascii=False)[:1000], "HEAVY")
            purge = api.handle_filter_purge({"event_id": delete.get("event_id"), "confirm": "PURGE", "actor": "zone-pilot"})
            purged_total = int(purge.get("total") or sum((purge.get("purged") or {}).values()))
            self.check("purge deleted benchmark rows", bool(purge.get("ok")) and purged_total > 0, json.dumps(purge, ensure_ascii=False), "HEAVY")
            con = sqlite3.connect(self.db)
            remaining = con.execute(
                "SELECT COUNT(*) FROM raw_turns WHERE id IN ({})".format(",".join("?" * len(ids))),
                ids,
            ).fetchone()[0]
            con.close()
            self.check("purged raw rows gone", int(remaining) == 0, f"remaining={remaining}", "HEAVY")
        finally:
            api.DB_PATH = old

    def vectorize_after_feedback(self) -> None:
        assert self.db is not None
        con = sqlite3.connect(self.db)
        con.row_factory = sqlite3.Row
        try:
            stats_v = vector.index_vectors(con, limit=100, reindex=False)
            count_v2 = con.execute(f"SELECT COUNT(*) FROM {vector.QWEN_VECTOR_TABLE}").fetchone()[0]
            self.check(
                "vectorize qwen v2 after CA feedback",
                stats_v.get("target") == vector.QWEN_VECTOR_TABLE
                and int(stats_v.get("indexed", 0)) >= 1
                and int(count_v2) >= int(stats_v.get("indexed", 0)),
                f"stats={stats_v} count_v2={count_v2}",
                "HEAVY",
            )
        finally:
            con.close()

    def run(self, plan_root: Path) -> dict[str, Any]:
        assert self.work_dir is not None and self.db is not None
        predevine = plan_root / "PREDEVINE_CONSOLE_PLAN.md"
        devine = plan_root / "DEVINE_BREAKDOWN_PLAN_6R_CONSOLE.md"
        self.check("predevine file exists", predevine.exists(), str(predevine), "HEAVY")
        self.check("devine file exists", devine.exists(), str(devine), "HEAVY")

        z1_content = (
            "Zone1 session-history pilot. Codo remembers this session locked route rules: "
            "high dev Codo leader, mid dev ComC1/ComC3, low dev HermC1/OpeC4/OpeC2. "
            "OpenRouter is DeepSeek v4 Flash librarian lane only. Qwen coder and VERIFY are local via llama/Hermes CLI. "
            "PREDEVINE and DEVINE final execution lock passed, but live P2/P3/P4 still require real pilot metrics."
        )
        self.ingest_manual("Z1", "meta", z1_content, "zone1-session-memory", "session://codo-current")
        self.ingest_file_copy(predevine, "Z2", "schema", "zone2-predevine-file")
        self.ingest_file_copy(devine, "Z3", "docs", "zone3-devine-file")

        pipeline = self.run_distill_schema_verify_vector()
        self.benchmark_query("Z1", "meta", "OpenRouter Qwen drift guard", "OpenRouter", "zone1 session memory")
        self.benchmark_query("Z2", "schema", "PREDEVINE_CONSOLE_PLAN Zone 1 human override", "Zone 1", "zone2 predevine")
        self.benchmark_query("Z3", "docs", "DEVINE BREAKDOWN PLAN release gates", "Release", "zone3 devine")
        self.feedback_tests()
        self.vectorize_after_feedback()
        self.delete_tests()

        return {
            "status": "PASS" if not self.bugs else "PASS_WITH_LIGHT_BUGS",
            "db": str(self.db),
            "work_dir": str(self.work_dir),
            "pipeline": pipeline,
            "checks": [asdict(c) for c in self.checks],
            "bugs": self.bugs,
        }

    def write_report(self, data: dict[str, Any]) -> None:
        self.out_dir.mkdir(parents=True, exist_ok=True)
        (self.out_dir / "zone_pilot_result.json").write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        lines = ["PASS" if data["status"].startswith("PASS") else "BLOCK", "", "# ZONE PILOT MID-MODE REPORT", ""]
        lines.append(f"Status: {data['status']}")
        lines.append(f"Sandbox DB: {data['db']}")
        lines.append("")
        lines.append("## Checks")
        for c in data["checks"]:
            lines.append(f"- {c['status']} [{c['severity']}] {c['name']}: {c.get('detail','')[:220]}")
        lines.append("")
        lines.append("## Bugs")
        if data["bugs"]:
            for bug in data["bugs"]:
                lines.append(f"- {bug['severity']} {bug['name']}: {bug['detail']}")
        else:
            lines.append("- None.")
        lines.append("")
        lines.append("## Boundary")
        lines.append("- Sandbox/mid-mode only. No live production DB mutation.")
        lines.append("- Qwen path uses confidence_mock, not live local model inference.")
        (self.out_dir / "ZONE_PILOT_REPORT.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run ToolQ Zone1/2/3 pilot mid-mode test")
    parser.add_argument("--plan-root", default=str(DEFAULT_PLAN_ROOT))
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT))
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()

    pilot = Pilot(Path(args.out_dir), keep=args.keep)
    pilot.setup()
    try:
        try:
            data = pilot.run(Path(args.plan_root))
        except Exception as exc:
            data = {
                "status": "BLOCK",
                "error": str(exc),
                "db": str(pilot.db),
                "work_dir": str(pilot.work_dir),
                "checks": [asdict(c) for c in pilot.checks],
                "bugs": pilot.bugs,
            }
        pilot.write_report(data)
        _ = json.dumps(data, ensure_ascii=False, indent=2)
        return 0 if data["status"].startswith("PASS") else 1
    finally:
        pilot.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
