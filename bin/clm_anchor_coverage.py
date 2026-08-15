"""Anchor coverage gate for code-distill points (FixQ-2626 / ISSUE-07).

The headline "58.45% anchor coverage" was measured against every point classified
as `code`, which silently mixed in three populations that can never carry an
anchor:

  1. data/doc files (package-lock.json, *.md, *.json fixtures) — no symbols exist;
  2. code files absent from the ToolA DTO — nothing to match against;
  3. lines that fall between symbols (module-level statements, imports, comments,
     blank space between functions) — no function/method/class contains them.

Reporting those as "missing anchors" implies work that no backfill can do. This
tool separates the populations and gates on the only meaningful denominator:
points whose source line actually falls inside a real symbol span.

Usage:
    python clm_anchor_coverage.py [--db PATH] [--dto PATH] [--min-coverage 95.0]

Exit code 0 when eligible coverage meets the threshold, 1 when it does not.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from clm_lib.anchor import _path_matches  # noqa: E402

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or _HERE.parent)
DEFAULT_DB = HOME / "librarian.db"
DEFAULT_DTO = HOME / "dto" / "toola_orchestrator_cbm_graph_current.json"

# Extensions whose contents a symbol graph can describe.
CODE_EXT = {".py", ".ts", ".tsx", ".js", ".jsx", ".vue", ".ps1", ".psm1",
            ".bat", ".sh", ".go", ".rs", ".java", ".c", ".h", ".cpp", ".cs",
            ".rb", ".php"}
# Only these kinds own a line range; variables/imports are single-line markers.
SPAN_KINDS = {"function", "method", "class"}


def load_spans(dto_path: Path) -> dict[str, list[tuple[int, int]]]:
    dto = json.loads(dto_path.read_text(encoding="utf-8"))
    by_file: dict[str, list[tuple[int, int]]] = {}
    for sym in dto.get("symbols") or []:
        if sym.get("kind") not in SPAN_KINDS:
            continue
        try:
            start = int(sym.get("line_start", 0) or 0)
            end = int(sym.get("line_end", 0) or 0)
        except (TypeError, ValueError, OverflowError):
            continue
        if end < start:
            continue
        by_file.setdefault(str(sym.get("file", "")), []).append((start, end))
    return by_file


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", default=str(DEFAULT_DB))
    ap.add_argument("--dto", default=str(DEFAULT_DTO))
    ap.add_argument("--min-coverage", type=float, default=95.0)
    args = ap.parse_args(argv)

    conn = sqlite3.connect(f"file:{Path(args.db).as_posix()}?mode=ro",
                           uri=True, timeout=120)
    conn.execute("PRAGMA query_only=ON")
    rows = conn.execute(
        "SELECT rt.source_path, rt.source_line_start, COALESCE(dp.anchor_symbol,'') "
        "FROM distilled_points dp JOIN raw_turns rt ON rt.id = dp.raw_turn_id "
        "WHERE dp.retrieval_class='code' AND dp.deleted_at IS NULL"
    ).fetchall()
    conn.close()

    by_file = load_spans(Path(args.dto))
    span_cache: dict[str, list[tuple[int, int]]] = {}

    def spans_for(path: str) -> list[tuple[int, int]]:
        if path not in span_cache:
            span_cache[path] = [s for f, lst in by_file.items()
                                if _path_matches(f, path) for s in lst]
        return span_cache[path]

    report = {
        "total_code_points": len(rows),
        "non_code_file": 0,       # data/doc: no symbols can exist
        "file_not_in_dto": 0,     # code file the graph does not cover
        "line_outside_symbol": 0, # module-level / between functions
        "eligible": 0,            # line lands inside a real symbol span
        "eligible_anchored": 0,
    }

    for path, line, anchor in rows:
        path = path or ""
        if os.path.splitext(path.lower())[1] not in CODE_EXT:
            report["non_code_file"] += 1
            continue
        spans = spans_for(path)
        if not spans:
            report["file_not_in_dto"] += 1
            continue
        try:
            ln = int(line or 0)
        except (TypeError, ValueError):
            ln = 0
        if not any(start <= ln <= end for start, end in spans):
            report["line_outside_symbol"] += 1
            continue
        report["eligible"] += 1
        if anchor:
            report["eligible_anchored"] += 1

    elig = report["eligible"]
    report["eligible_coverage_pct"] = round(
        100.0 * report["eligible_anchored"] / elig, 2) if elig else 0.0
    report["raw_coverage_pct"] = round(
        100.0 * sum(1 for _p, _l, a in rows if a) / len(rows), 2) if rows else 0.0
    report["min_coverage_pct"] = args.min_coverage
    report["pass"] = report["eligible_coverage_pct"] >= args.min_coverage

    print(json.dumps(report, indent=2))
    return 0 if report["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
