#!/usr/bin/env python3
"""clm_p4_anchor_backfill — CD-P4 Pha 2: BACKFILL symbol anchors onto existing
distilled_points (NOT a modification of the JIT insert path).

Purpose
-------
The CD-P2 JIT block (``clm_librarian_distill.insert_point``) anchors *freshly*
inserted points when ``CODE_MEMORY_GRAPH_ANCHOR=1``. It does NOT touch the
28,335 already-existing rows. This script mirrors the JIT resolution
(``clm_lib.anchor.resolve_anchor_for_point``) over EXISTING rows, keyed by
``raw_turns.source_path`` + the POINT'S OWN fragment line (its
``evidence_snippet`` located in the turn's frozen source window — CD-P2
per-fragment fix 2026-11-19), and writes ``anchor_symbol`` /
``anchor_provenance`` ONLY where the resolver returns a hit.

Design contract (HARD)
----------------------
* **Read-only on graph files** — loads a pre-generated ``cbm.graph/v1`` DTO
  from disk; never re-indexes, never touches ToolA's graph.db.
* **Production-mutation safe** — caller MUST take a librarian.db backup
  BEFORE ``--apply``. Default is ``--dry-run`` (count only, no write).
* **Idempotent** — re-running on the same DB is safe: a row whose existing
  ``anchor_symbol``/``anchor_provenance`` already equals the newly-resolved
  value is counted as ``unchanged`` and not re-written. Rows that were
  previously anchored but whose line no longer resolves are LEFT ALONE
  (never cleared) to avoid destructive churn; only NULL/stale fields are
  re-stamped.
* **Selection** — rows are eligible iff:
    - ``distilled_points.deleted_at IS NULL`` AND ``raw_turns.deleted_at IS NULL``
    - ``raw_turns.source_path`` matches a code extension
      (.py/.ts/.js/.tsx — case-insensitive)
    - the point's evidence_snippet locates to ONE contiguous line run in the
      turn's frozen source window (requires ``source_line_start > 0``)
    - the point has NO anchor yet, OR ``--overwrite`` was passed
  No ``retrieval_class`` filter is applied — the corpus is 100% ``legacy``
  pre-CD-P0-A and source_path is the authoritative code-bearing signal at
  this stage.
* **No eval/exec; no SQL string interpolation with user data.** All queries
  parameterised. No schema mutation. Fail-open on per-row resolution (a bad
  DTO row skips; the script logs the reason and continues).

Outputs
-------
A JSON report to stdout (and an optional ``--report PATH``) with:

  dry_run / applied
  total_rows_scanned        — rows visited in the join
  eligible                  — rows passing the eligibility filter
  anchored_new              — rows that got a fresh anchor written
  anchored_already_same     — rows whose anchor was already correct (no write)
  skipped_no_match_file     — resolver reason: no_matching_file
  skipped_no_contains_line  — resolver reason: no_symbol_contains_line
  skipped_no_symbols        — resolver reason: no_symbols
  skipped_no_input          — no_input / unlocatable or ambiguous fragment
  skipped_other             — rows skipped for any other reason
  overwrite_applied         — count of --overwrite rewrites
  reason_histogram          — full resolver reason histogram
  elapsed_ms

CLI
---
  python bin/clm_p4_anchor_backfill.py \
      --db librarian.db \
      --dto D:/BR/ToolQ_benchmark_archive/2nd_brain/dto/toola_orchestrator_cbm_graph_v1.json \
      --dry-run                 # default, no write
  python bin/clm_p4_anchor_backfill.py --db ... --dto ... --apply
  python bin/clm_p4_anchor_backfill.py --db ... --dto ... --apply --limit 500
  python bin/clm_p4_anchor_backfill.py --db ... --dto ... --apply --overwrite
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import stat
import sys
import time
from pathlib import Path

# Ensure bin/ is importable (script lives in bin/ alongside clm_lib/).
_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from clm_lib.anchor_fragment import (
    dto_postdates_turn,
    live_source_crosscheck,
    locate_fragment_line,
)

CODE_EXTS = (".py", ".ts", ".js", ".tsx")


def _lower(s: str) -> str:
    return (s or "").strip().lower()


def _is_code_path(sp: str) -> bool:
    if not sp:
        return False
    low = _lower(sp)
    return low.endswith(CODE_EXTS)


def _pick_line(row: sqlite3.Row) -> int:
    """Per-fragment line (CD-P2 fix 2026-11-19): locate the point's own
    evidence_snippet in the turn's frozen source window. Returns 0 when the
    fragment is unlocatable/ambiguous (leave alone). Mirrors the JIT block
    in clm_librarian_distill.insert_point."""
    line, _reason = locate_fragment_line(
        row["user_prompt"] or "", row["source_line_start"],
        row["evidence_snippet"] or "")
    return line or 0


def _iter_candidates(conn: sqlite3.Connection, *, limit: int,
                     overwrite: bool, after_id: int = 0):
    """Keyset pages close each SELECT before the caller commits a write batch."""
    conn.row_factory = sqlite3.Row
    emitted = 0
    cursor_id = after_id
    while True:
        predicates = [
            "dp.deleted_at IS NULL", "rt.deleted_at IS NULL",
            "rt.source_path IS NOT NULL", "dp.id > ?",
        ]
        params = [cursor_id]
        if limit > 0 and not overwrite:
            predicates.append("(dp.anchor_symbol IS NULL OR TRIM(dp.anchor_symbol)='')")
        sql = """
            SELECT dp.id AS point_id, dp.anchor_symbol AS cur_anchor,
                   dp.anchor_provenance AS cur_prov, rt.source_path,
                   rt.source_line_start, rt.source_line_end,
                   dp.evidence_snippet, rt.user_prompt,
                   rt.created_at AS turn_created_at
            FROM distilled_points dp JOIN raw_turns rt ON rt.id=dp.raw_turn_id
            WHERE """ + " AND ".join(predicates) + " ORDER BY dp.id LIMIT ?"
        params.append(500)
        cursor = conn.execute(sql, params)
        try:
            page = cursor.fetchall()
        finally:
            cursor.close()
        if not page:
            return
        for row in page:
            cursor_id = row["point_id"]
            if not _is_code_path(row["source_path"] or ""):
                continue
            if limit > 0 and _pick_line(row) <= 0:
                continue
            yield row
            emitted += 1
            if limit > 0 and emitted >= limit:
                return


def main() -> int:
    ap = argparse.ArgumentParser(description="CD-P4 anchor backfill")
    ap.add_argument("--db", required=True, help="Path to librarian.db")
    ap.add_argument("--dto", required=True, help="Path to cbm.graph/v1 DTO JSON")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true",
                    help="Apply writes (default is --dry-run)")
    mode.add_argument("--dry-run", action="store_true",
                    help="Explicit dry-run (default behaviour when --apply absent)")
    ap.add_argument("--limit", type=int, default=0,
                    help="Bound eligible candidates; filled rows do not consume the limit")
    ap.add_argument("--after-id", type=int, default=0, help="Resume after a reported point ID")
    ap.add_argument("--overwrite", action="store_true",
                    help="Allow overwriting existing anchor_symbol values")
    ap.add_argument("--report", default="",
                    help="Optional path to write the JSON report")
    args = ap.parse_args()

    dry_run = not args.apply  # --dry-run flag is the default; --apply negates
    t0 = time.monotonic()

    # Import lazily so a flags-off run never pays the graph_adapter cost.
    from clm_lib.anchor import build_provenance
    from clm_lib import anchor as _anchor
    from clm_lib import graph_adapter as _ga

    # ------------------------------------------------------------------
    # B-03 (LOW): bounded DTO loading. Mirror the committed adapter's guards
    # (regular-file check + CODE_MEMORY_GRAPH_MAX_BYTES cap, default 64 MiB)
    # BEFORE parsing. The backfill is an operator entry point, so unlike the
    # adapter's fail-open envelope we FAIL LOUD with a non-zero exit on a
    # missing / non-regular / oversized DTO. We deliberately reuse the
    # adapter's _parse_max_bytes + stat guards rather than re-implementing
    # them so the two stay in lock-step.
    # ------------------------------------------------------------------
    dto_path = args.dto

    def _fail_load(msg: str) -> int:
        print(json.dumps({
            "error": msg,
            "applied": 0, "dry_run": int(dry_run),
            "complete": False, "partial_applied": False,
        }, indent=2))
        return 2

    try:
        _dto_st = os.stat(dto_path)
    except Exception as exc:
        return _fail_load(f"DTO file not found: {dto_path} "
                          f"({type(exc).__name__}: {exc})")
    if not stat.S_ISREG(_dto_st.st_mode):
        return _fail_load(f"DTO path is not a regular file: {dto_path}")
    _max_bytes, _max_warn = _ga._parse_max_bytes()
    if _dto_st.st_size > _max_bytes:
        _msg = (f"DTO file too large: {_dto_st.st_size} > {_max_bytes} bytes")
        if _max_warn:
            _msg = f"{_msg} ({_max_warn})"
        return _fail_load(_msg)
    try:
        with open(dto_path, "rb") as fh:
            opened = os.fstat(fh.fileno())
            if not stat.S_ISREG(opened.st_mode):
                raise ValueError("not a regular DTO file")
            raw = fh.read(_max_bytes + 1)
            if len(raw) > _max_bytes:
                raise ValueError("DTO file too large")
            dto_payload = json.loads(raw.decode("utf-8-sig"))
    except Exception as exc:
        _msg = f"DTO load failed: {type(exc).__name__}: {exc}"
        if _max_warn:
            _msg = f"{_msg} ({_max_warn})"
        return _fail_load(_msg)
    violations = _ga.validate_dto(dto_payload)
    if violations:
        print(json.dumps({
            "error": "DTO validation failed",
            "violations": violations[:10],
            "applied": 0, "dry_run": int(dry_run),
            "complete": False, "partial_applied": False,
        }, indent=2))
        return 2
    dto = dto_payload  # validated cbm.graph/v1 dict
    symbols = dto.get("symbols") or []
    prov = build_provenance(dto)

    # ------------------------------------------------------------------
    # PERF (root fix): the naive per-row call anchor_point_to_symbol(sp, line,
    # symbols) re-scans + re-normalises ALL symbols for EVERY row — O(rows x
    # symbols) string ops (measured 2026-10-03: _normalise_path 25.9M calls,
    # ~13.4 ms/row -> a full no-limit run over ~105k NULL-anchor code rows
    # exceeds the 1800 s subprocess timeout in clm_cd_maintenance, the daily
    # ClaudeMemLibrarianCodeDistillMaintenance failure since 2026-09-17).
    # anchor_resolver builds the by-normalised-file index ONCE here; each row is
    # then a dict lookup + a scan of only that file's symbols. The resolver
    # applies the SAME matching rule as anchor_point_to_symbol (both live in
    # clm_lib.anchor and share _resolve_in_index), so the per-row (anchor,
    # reason) result is byte-identical.
    # ------------------------------------------------------------------
    resolve = _anchor.anchor_resolver(symbols)

    # D2 cross-check reads live source files; cache text per path for the run.
    _live_file_cache: dict = {}

    # ------------------------------------------------------------------
    # B-01 (MEDIUM): never create / mutate a misspelled DB. Two guards:
    #   1. Path(args.db).is_file() — a typo that points at a non-existent
    #      path fails loudly BEFORE sqlite3 can create a blank DB.
    #   2. Open via the ``file:...?mode=rw`` URI so SQLite itself refuses to
    #      create a database when the file is missing (belt-and-suspenders
    #      against a race between the existence check and connect).
    # Then validate the required schema (distilled_points with anchor_symbol
    # + anchor_provenance) exists BEFORE any write so a wrong DB (e.g. a
    # different project's sqlite file) fails loud instead of erroring
    # mid-batch after partial commits.
    # ------------------------------------------------------------------
    db_path = args.db
    if not Path(db_path).is_file():
        return _fail_load(
            f"DB file not found (refusing to create): {db_path}")
    try:
        mode = "ro" if dry_run else "rw"
        database_uri = Path(db_path).resolve().as_uri() + f"?mode={mode}"
        if dry_run:
            conn = sqlite3.connect(database_uri, uri=True, timeout=1.5)
        else:
            from clm_lib.writer_admission import connect_writer
            conn = connect_writer(database_uri, uri=True, timeout=1.5,
                                  writer="anchor_backfill")
    except Exception as exc:
        return _fail_load(
            f"DB open failed (mode=rw, no-create): "
            f"{type(exc).__name__}: {exc}")
    conn.row_factory = sqlite3.Row

    def _validate_required_schema(c: sqlite3.Connection) -> str | None:
        """Return an error string when the required anchor schema is absent,
        else None. Read-only (PRAGMA table_info); never raises."""
        try:
            tbl = c.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name='distilled_points'").fetchone()
        except Exception as exc:
            return f"schema probe failed: {type(exc).__name__}: {exc}"
        if not tbl:
            return "required table 'distilled_points' is absent"
        try:
            cols = {str(r[1]) for r in
                    c.execute("PRAGMA table_info(distilled_points)")}
        except Exception as exc:
            return f"schema probe failed: {type(exc).__name__}: {exc}"
        missing = [c_ for c_ in ("anchor_symbol", "anchor_provenance")
                   if c_ not in cols]
        if missing:
            return ("distilled_points missing required column(s): "
                    + ", ".join(missing))
        return None

    _schema_err = _validate_required_schema(conn)
    if _schema_err:
        try:
            conn.close()
        except Exception:
            pass
        return _fail_load(f"DB schema validation failed: {_schema_err}")

    if not dry_run:
        # Production safety: single-writer semantics. BEGIN IMMEDIATE grabs the
        # RESERVED lock up-front so we never upgrade mid-batch (WAL writers
        # serialise cleanly). Long busy_timeout rides out transient readers.
        conn.execute("PRAGMA busy_timeout=1500")

    report = {
        "dry_run": int(dry_run),
        "applied": 0,
        "race_skipped": 0,
        "anchored_existing_different": 0,
        "next_after_id": args.after_id,
        "db": args.db,
        "dto": dto_path,
        "dto_symbols": len(symbols),
        "dto_provenance": prov,
        "total_rows_scanned": 0,
        "eligible": 0,
        "anchored_new": 0,
        "anchored_already_same": 0,
        "overwrite_applied": 0,
        "skipped_no_input": 0,
        "skipped_no_symbols": 0,
        "skipped_no_match_file": 0,
        "skipped_no_contains_line": 0,
        "skipped_other": 0,
        "reason_histogram": {},
        "elapsed_ms": 0,
        "errors": [],
        # B-02: operator-facing completion markers. ``complete`` is True only
        # when the run finished with zero errors; ``partial_applied`` is True
        # when at least one batch committed but the run still recorded an
        # error (so the operator knows a resume is safe but required).
        "complete": False,
        "partial_applied": False,
    }

    # Bounded batch size for commits to keep the write window small. Against a
    # live :8082 writer the busy window can be many seconds — backoff rides it.
    BATCH = 25
    MAX_RETRIES = 5
    RETRY_BASE_SEC = 1.0
    pending: list[tuple] = []

    def _flush() -> None:
        """Commit pending batch with bounded BEGIN IMMEDIATE retry. Mirrors the
        lock-retry discipline of routes_write.py (ab7314d) but with longer
        exponential backoff so a live :8082 writer can be ridden out."""
        if not pending:
            return
        attempt = 0
        while attempt < MAX_RETRIES:
            try:
                conn.execute("BEGIN IMMEDIATE")
                updated = conn.executemany(
                    "UPDATE distilled_points SET anchor_symbol=?, anchor_provenance=? "
                    "WHERE id=? AND deleted_at IS NULL "
                    "AND anchor_symbol IS ? AND anchor_provenance IS ? "
                    "AND EXISTS (SELECT 1 FROM raw_turns rt "
                    "WHERE rt.id=distilled_points.raw_turn_id AND rt.deleted_at IS NULL)",
                    pending,
                ).rowcount
                conn.commit()
                report["applied"] += updated
                report["race_skipped"] += len(pending) - updated
                pending.clear()
                return
            except sqlite3.OperationalError as exc:
                attempt += 1
                try:
                    conn.rollback()
                except Exception:
                    pass
                if "locked" not in str(exc).lower() or attempt >= MAX_RETRIES:
                    raise
                backoff = min(8.0, RETRY_BASE_SEC * (1.4 ** attempt))
                time.sleep(backoff)

    try:
        for row in _iter_candidates(conn, limit=args.limit,
                                    overwrite=args.overwrite, after_id=args.after_id):
            report["next_after_id"] = row["point_id"]
            report["total_rows_scanned"] += 1
            sp = row["source_path"] or ""
            # CD-P2 per-fragment fix (2026-11-19, ANCHOR_CLAIM): resolve from
            # the point's OWN fragment line, not the turn-level representative.
            line, frag_reason = locate_fragment_line(
                row["user_prompt"] or "", row["source_line_start"],
                row["evidence_snippet"] or "")
            if not line:
                report["skipped_no_input"] += 1
                report["reason_histogram"][frag_reason] = (
                    report["reason_histogram"].get(frag_reason, 0) + 1)
                continue

            report["eligible"] += 1
            anchor, reason = resolve(sp, line)
            # D2: a DTO newer than the turn's frozen source must agree with
            # the LIVE full-file resolution before it may stamp.
            if anchor and dto_postdates_turn(dto, row["turn_created_at"]):
                _ok, _drift = live_source_crosscheck(
                    sp, row["evidence_snippet"] or "", resolve, anchor,
                    file_cache=_live_file_cache)
                if not _ok:
                    anchor, reason = None, _drift
            report["reason_histogram"][reason] = (
                report["reason_histogram"].get(reason, 0) + 1)

            if anchor is None:
                if reason == "no_matching_file":
                    report["skipped_no_match_file"] += 1
                elif reason == "no_symbol_contains_line":
                    report["skipped_no_contains_line"] += 1
                elif reason == "no_symbols":
                    report["skipped_no_symbols"] += 1
                elif reason == "no_input":
                    report["skipped_no_input"] += 1
                else:
                    report["skipped_other"] += 1
                continue

            cur_anchor = (row["cur_anchor"] or "").strip()
            cur_prov = (row["cur_prov"] or "").strip()
            if cur_anchor == anchor and cur_prov == prov:
                report["anchored_already_same"] += 1
                continue

            if cur_anchor and not args.overwrite:
                # Preserve the existing anchor; it is not an idempotent equality.
                report["anchored_existing_different"] += 1
                continue

            if cur_anchor and args.overwrite:
                report["overwrite_applied"] += 1
            else:
                report["anchored_new"] += 1

            if not dry_run:
                pending.append((anchor, prov, int(row["point_id"]),
                                row["cur_anchor"], row["cur_prov"]))
            if not dry_run and len(pending) >= BATCH:
                _flush()

        if not dry_run and pending:
            _flush()

    except Exception as exc:
        report["errors"].append(f"{type(exc).__name__}: {exc}")
        try:
            conn.rollback()
        except Exception:
            pass
    finally:
        try:
            conn.close()
        except Exception:
            pass

    report["elapsed_ms"] = round((time.monotonic() - t0) * 1000, 1)
    # B-02: completion markers + fail-loud exit. A run is complete iff no
    # error was recorded. partial_applied flags the resume-safe state where
    # earlier batches committed before a later failure.
    report["complete"] = not report["errors"]
    report["partial_applied"] = bool(report["errors"]) and report["applied"] > 0
    out = json.dumps(report, ensure_ascii=True, indent=2)
    print(out)
    if args.report:
        Path(args.report).parent.mkdir(parents=True, exist_ok=True)
        Path(args.report).write_text(out, encoding="utf-8")
    # Fail loud: any recorded error -> non-zero exit so a calling operator /
    # scheduler sees the partial/failed apply instead of a silent success.
    return 0 if not report["errors"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
