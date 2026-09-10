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

Exit code 0 when eligible coverage meets the threshold, 1 when it does not,
2 when the inputs are invalid or there are no eligible points to measure.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import sys
from contextlib import closing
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
    from clm_lib.graph_adapter import _parse_max_bytes

    limit, _ = _parse_max_bytes()
    with dto_path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("DTO file too large")
    dto = json.loads(raw.decode("utf-8-sig"))
    if not isinstance(dto, dict) or dto.get("dto") != "cbm.graph/v1":
        raise ValueError("invalid DTO version or shape")
    symbols = dto.get("symbols")
    if not isinstance(symbols, list):
        raise ValueError("DTO symbols must be a list")
    by_file: dict[str, list[tuple[int, int]]] = {}
    for sym in symbols:
        if not isinstance(sym, dict) or sym.get("kind") not in SPAN_KINDS:
            continue
        file = sym.get("file")
        if not isinstance(file, str) or not file.strip():
            continue
        try:
            start = int(sym.get("line_start", 0) or 0)
            end = int(sym.get("line_end", 0) or 0)
        except (TypeError, ValueError, OverflowError):
            continue
        if start <= 0 or end < start:
            continue
        by_file.setdefault(file, []).append((start, end))
    return by_file


def evaluate_coverage(rows, by_file, min_coverage):
    """Measure actual eligible rows; rounding is presentation, never the gate."""
    from clm_lib.anchor import _normalise_path

    span_cache = {}
    report = dict(total_code_points=0, non_code_file=0, file_not_in_dto=0,
                  line_outside_symbol=0, missing_line=0, eligible=0,
                  eligible_anchored=0, anchored_ineligible=0)
    raw_anchored = 0
    for path, line, anchor in rows:
        path = path or ""
        anchored = isinstance(anchor, str) and bool(anchor.strip())
        raw_anchored += int(anchored)
        report["total_code_points"] += 1
        if path not in span_cache:
            exact = [s for f, spans in by_file.items()
                     if _normalise_path(f) == _normalise_path(path) for s in spans]
            matches = [f for f in by_file if _path_matches(f, path)]
            span_cache[path] = exact or (by_file[matches[0]] if len(matches) == 1 else [])
        spans = span_cache[path]
        try:
            ln = int(line or 0)
        except (TypeError, ValueError, OverflowError):
            ln = 0
        if not spans:
            bucket = ("non_code_file" if os.path.splitext(path.lower())[1] not in CODE_EXT
                      else "file_not_in_dto")
        elif ln <= 0:
            bucket = "missing_line"
        elif not any(start <= ln <= end for start, end in spans):
            bucket = "line_outside_symbol"
        else:
            report["eligible"] += 1
            report["eligible_anchored"] += int(anchored)
            continue
        report[bucket] += 1
        report["anchored_ineligible"] += int(anchored)
    eligible = report["eligible"]
    total = report["total_code_points"]
    coverage = 100.0 * report["eligible_anchored"] / eligible if eligible else 0.0
    report.update(eligible_coverage_pct=round(coverage, 2),  # type: ignore[arg-type]
                  raw_coverage_pct=round(100.0 * raw_anchored / total, 2) if total else 0.0,  # type: ignore[arg-type]
                  min_coverage_pct=min_coverage,
                  status="measured" if eligible else "inconclusive")  # type: ignore[arg-type]
    report["pass"] = bool(eligible) and coverage >= min_coverage
    return report


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=str(DEFAULT_DB))
    ap.add_argument("--dto", default=str(DEFAULT_DTO))
    ap.add_argument("--min-coverage", type=float, default=95.0)
    args = ap.parse_args(argv)
    if not math.isfinite(args.min_coverage) or not 0 <= args.min_coverage <= 100:
        ap.error("--min-coverage must be finite and within 0..100")
    try:
        by_file = load_spans(Path(args.dto))
        with closing(sqlite3.connect(Path(args.db).resolve().as_uri() + "?mode=ro",
                                     uri=True, timeout=5)) as conn:
            conn.execute("PRAGMA query_only=ON")
            rows = conn.execute(
                "SELECT rt.source_path, rt.source_line_start, COALESCE(dp.anchor_symbol,'') "
                "FROM distilled_points dp JOIN raw_turns rt ON rt.id = dp.raw_turn_id "
                "WHERE dp.retrieval_class='code' AND dp.deleted_at IS NULL "
                "AND rt.deleted_at IS NULL")
            report = evaluate_coverage(rows, by_file, args.min_coverage)
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(json.dumps({"status": "inconclusive", "pass": False,
                          "error": f"{type(exc).__name__}: {exc}"}))
        return 2
    print(json.dumps(report, indent=2))
    if report["status"] == "inconclusive":
        return 2
    return 0 if report["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
