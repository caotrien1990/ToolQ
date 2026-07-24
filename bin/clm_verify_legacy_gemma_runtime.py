#!/usr/bin/env python3
"""Read-only verifier for Phase1 legacy Gemma runtime cleanup."""
from __future__ import annotations

import argparse
import importlib.util
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
DEFAULT_DB = ROOT / "librarian.db"
DEFAULT_CONFIG = ROOT / "gemma-audit.json"
BAD_MODEL_LITERAL = "gemma4-coding-Q4_K_M"
BAD_SCORER_LITERAL = "gemma4-night-audit-v1"
NEW_SCORER = "legacy-heuristic-audit-v1"
DISABLED_RUNNERS = (
    "clm_gemma_audit_runner.ps1",
    "clm_gemma_score_import_runner.ps1",
    "clm_gemma_quality_digest_runner.ps1",
)


def load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"module_load_failed:{path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def scan_active_literals(paths: list[Path]) -> dict[str, list[str]]:
    hits = {BAD_MODEL_LITERAL: [], BAD_SCORER_LITERAL: []}
    for path in paths:
        text = path.read_text(encoding="utf-8", errors="replace")
        for literal in hits:
            if literal in text:
                hits[literal].append(str(path))
    return hits


def runner_status() -> dict[str, Any]:
    result: dict[str, Any] = {}
    for name in DISABLED_RUNNERS:
        path = BIN / name
        text = path.read_text(encoding="utf-8", errors="replace") if path.exists() else ""
        result[name] = {
            "exists": path.exists(),
            "disabled": "[DISABLED]" in text and "exit 0" in text,
            "invokes_python": "python @" in text or "python " in text,
        }
    return result


def db_scorer_counts(db: Path) -> dict[str, Any]:
    out: dict[str, Any] = {"db": str(db), "exists": db.exists(), "legacy_scorer_count": None}
    if not db.exists():
        return out
    con = sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    try:
        tables = {str(r["name"]) for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        out["memory_quality_scores_exists"] = "memory_quality_scores" in tables
        if out["memory_quality_scores_exists"]:
            out["legacy_scorer_count"] = int(
                con.execute(
                    "SELECT COUNT(*) FROM memory_quality_scores WHERE scorer=?",
                    (BAD_SCORER_LITERAL,),
                ).fetchone()[0]
            )
    finally:
        con.close()
    return out


def verify(db: Path, config: Path) -> dict[str, Any]:
    cluster = load_module(BIN / "clm_gemma_cluster_candidate.py", "clm_gemma_cluster_phase1_verify")
    score_import = load_module(BIN / "clm_gemma_score_import.py", "clm_gemma_score_import_phase1_verify")
    active_paths = [
        BIN / "clm_gemma_audit.py",
        BIN / "clm_gemma_score_import.py",
        BIN / "clm_gemma_cluster_candidate.py",
        config,
        *[BIN / name for name in DISABLED_RUNNERS],
    ]
    literal_hits = scan_active_literals([p for p in active_paths if p.exists()])
    audit_text = (BIN / "clm_gemma_audit.py").read_text(encoding="utf-8", errors="replace")
    cluster_args = cluster.parse_args(["--cluster", "dummy.json", "--out-dir", "dummy", "--mock"])
    runners = runner_status()
    checks = {
        "bad_model_literal_absent": not literal_hits[BAD_MODEL_LITERAL],
        "bad_scorer_literal_absent_from_active_files": not literal_hits[BAD_SCORER_LITERAL],
        "audit_default_no_llama": "parser.set_defaults(no_llama=True)" in audit_text,
        "cluster_legacy_alias_default_off": not bool(cluster_args.legacy_gemma_alias),
        "score_import_new_scorer": getattr(score_import, "SCORER_NAME", "") == NEW_SCORER,
        "runners_disabled": all(item["disabled"] and not item["invokes_python"] for item in runners.values()),
    }
    db_counts = db_scorer_counts(db)
    return {
        "ok": all(checks.values()),
        "checks": checks,
        "literal_hits": literal_hits,
        "runners": runners,
        "db_scorer_audit": db_counts,
        "db_mutations": 0,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify Phase1 legacy Gemma runtime cleanup")
    parser.add_argument("--db", default=str(DEFAULT_DB))
    parser.add_argument("--config", default=str(DEFAULT_CONFIG))
    args = parser.parse_args()
    result = verify(Path(args.db), Path(args.config))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
