#!/usr/bin/env python3
"""Read-only FTS / rag_chunks integrity verifier for the ToolQ librarian.

D4 closure: machine-readable audit of the FTS5 index ``rag_chunks_fts`` against
its source table ``rag_chunks`` and the upstream ``distilled_points`` /
``raw_turns`` referential chain. Opens the DB in SQLite ``?mode=ro`` so this
script can NEVER mutate the live store.

Parity classes
--------------
count_parity
    ``COUNT(rag_chunks WHERE deleted_at IS NULL) == COUNT(rag_chunks_fts)``.

identity_parity
    Bidirectional mapping check:
      * ``orphan_fts_rows``     – FTS rows whose ``rowid`` has no matching live
        rag_chunks row (either the rag_chunks row is missing entirely or is
        soft-deleted).
      * ``missing_in_fts``      – live rag_chunks rows whose ``id`` is not in
        the FTS index.

content_parity (strict mode, ``--parity strict``)
    For every live chunk joined to its FTS row, exact string equality on
    ``chunk_text``, ``subject``, ``subtopic``, and ``tags`` where ``tags`` is
    computed as ``tags_json || ' ' || aliases_json``. This is the predicate
    ``_rebuild_rag_fts`` uses to flag a row as stale. Use this mode to decide
    whether an incremental rebuild will be a no-op (0 stale rows) or will
    rewrite rows.

content_parity (canonical mode, ``--parity canonical``)
    Token-level equality after simulating FTS5 ``unicode61 remove_diacritics 2``
    tokenization: lower-case, strip punctuation/brackets/quotes, collapse
    whitespace, split into tokens. Two tag forms that look different as raw
    strings (``'["a", "b"] []'`` vs ``'a b'``) are equivalent here because the
    FTS5 tokenizer produces the same token stream. Use this mode to decide
    whether the live FTS index is *functionally* correct even if some writer
    used a different storage format.

Invariant checks (always run, both modes)
-----------------------------------------
* ``live_chunks_with_missing_or_deleted_dp`` – live chunks pointing at a
  missing or soft-deleted distilled_point.
* ``fts_rows_for_live_orphan_chunks`` – FTS rows whose rowid is a live chunk
  pointing at a missing or soft-deleted distilled_point (K-37 layer 2: the
  FTS mirror of an orphan chunk can drift independently of the source row).
* ``live_semantic_vectors_for_orphan_chunks`` – live
  ``vector_chunks_semantic`` rows pointing at a live chunk whose
  distilled_point is missing or soft-deleted (K-37 layer 3).
* ``rag_indexed_but_no_live_chunk`` – live dp with ``rag_indexed=1`` but no
  live chunk (drift between dp flag and chunk reality).
* ``live_dp_ok_no_live_chunk`` – eligible live dp (indexable per the P6
  matcher ``clm_lib.schema.indexable_point_sql`` = servable minus the
  ``suspect`` hold, plus non-empty point) with no live chunk (the coverage
  gate). The key name is kept because consumers read it; the eligibility is
  no longer ``verify_status='ok'`` — since RC-C new points are born
  ``pending`` and nothing promotes pending -> ok, so the ok-only predicate
  undercounted the coverage gap (P6/P6b).
* ``duplicate_rowid_in_fts`` – FTS5 rowid duplicates (always 0 in practice
  because rowid is the implicit PK; kept as a fail-loud canary).
* ``trigger_drift`` – count of SQLite triggers on ``rag_chunks`` /
  ``rag_chunks_fts``. Schema is trigger-free by design (manual rebuild only);
  any trigger here indicates schema drift.

Disposition hints (per finding)
-------------------------------
Findings are emitted with ``disposition`` so the caller can route:
* ``fixed``              – verifier detected 0 issues in this class.
* ``repairable``         – bounded repair can restore parity (e.g. incremental
  FTS rebuild) without touching non-candidates.
* ``investigate``        – drift indicates a writer-side bug (e.g. distill
  writes ``" ".join(tags)`` while rebuild expects ``tags_json||' '||aliases_json``);
  fixing the count alone will re-introduce drift on next distill run.
* ``unknown_unverified`` – class could not be checked (schema missing, etc.).

Exit codes
----------
0 – all checks pass.
2 – at least one repairable finding.
3 – at least one investigate-class finding (writer-side inconsistency).
4 – schema / unknown_unverified issue (cannot trust any other signal).

Usage
-----
    python bin/clm_fts_integrity_verify.py                  # live DB, canonical
    python bin/clm_fts_integrity_verify.py --parity strict  # live DB, strict
    python bin/clm_fts_integrity_verify.py --db PATH        # fixture DB
    python bin/clm_fts_integrity_verify.py --json out.json

Tested by ``bin/clm_fts_integrity_verify_test.py``.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from clm_lib.schema import indexable_point_sql
from clm_lib.sql_identifiers import quote_ident
from clm_lib.utf8_stdout import force_utf8_stdout

# Vietnamese text in tags/subject must stay readable on a cp1252 console.
force_utf8_stdout()


DEFAULT_DB = Path(
    os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1]
) / "librarian.db"
VERSION = "fts-integrity-verify.1"
SCHEMA_VERSION = "1.0"


# ---------------------------------------------------------------------------
# FTS5 tokenizer simulation (canonical mode)
# ---------------------------------------------------------------------------

# unicode61 default "separators" class — punctuation + symbols we strip when
# simulating the FTS5 tokenizer. We don't implement the full unicode61 spec;
# we cover the cases that matter for tag reconciliation: JSON punctuation,
# brackets, quotes, comma, colon.
_TOKENIZER_STRIP = set("[]{}\"',:;()<>|\\/@#$%^&*+=~`!?")
_WHITESPACE_RE = re.compile(r"\s+")


def _strip_diacritics(text: str) -> str:
    # remove_diacritics=2 in FTS5 strips combining marks after NFD.
    decomposed = unicodedata.normalize("NFD", text)
    return "".join(ch for ch in decomposed if unicodedata.category(ch) != "Mn")


def canonical_tokens(text: str) -> tuple[str, ...]:
    """Simulate FTS5 unicode61 remove_diacritics 2 tokenization.

    Returns the sorted token stream. Two text forms are considered equivalent
    iff their token streams match. Used for canonical content parity.
    """
    if not text:
        return ()
    lowered = _strip_diacritics(text).casefold()
    cleaned = "".join(" " if ch in _TOKENIZER_STRIP else ch for ch in lowered)
    collapsed = _WHITESPACE_RE.sub(" ", cleaned).strip()
    if not collapsed:
        return ()
    return tuple(sorted(collapsed.split(" ")))


def canonical_equal(a: str, b: str) -> bool:
    return canonical_tokens(a) == canonical_tokens(b)


# ---------------------------------------------------------------------------
# Read-only connection
# ---------------------------------------------------------------------------


def connect_readonly(db: Path) -> sqlite3.Connection:
    uri = db.resolve().as_posix()
    conn = sqlite3.connect(f"file:{uri}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type IN ('table','view') AND name = ?",
        (table,),
    ).fetchone()
    return row is not None


def table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    if not table_exists(conn, table):
        return set()
    # Row factory agnostic: PRAGMA table_info returns (cid, name, type, ...) tuples
    # when row_factory is unset, or Row objects when set. Use index 1 (name).
    return {str(row[1]) for row in conn.execute(f"PRAGMA table_info({quote_ident(table)})")}


# ---------------------------------------------------------------------------
# Verifier
# ---------------------------------------------------------------------------


def _scalar(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> int:
    return int(conn.execute(sql, params).fetchone()[0])


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def verify(conn: sqlite3.Connection, *, parity: str, sample_limit: int = 25) -> dict[str, Any]:
    if parity not in ("strict", "canonical"):
        raise ValueError(f"parity must be 'strict' or 'canonical', got {parity!r}")

    report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "version": VERSION,
        "generated_at": _now_iso(),
        "mode": "read_only",
        "parity_mode": parity,
        "query_only": int(conn.execute("PRAGMA query_only").fetchone()[0]),
        "schema": {},
        "counts": {},
        "identity": {},
        "content": {},
        "invariants": {},
        "findings": [],
        "exit_hint": 0,
    }

    # --- schema gate -------------------------------------------------------
    rc_cols = table_columns(conn, "rag_chunks")
    fts_present = table_exists(conn, "rag_chunks_fts")
    dp_cols = table_columns(conn, "distilled_points")
    rt_cols = table_columns(conn, "raw_turns")

    report["schema"] = {
        "rag_chunks_columns": sorted(rc_cols),
        "rag_chunks_fts_present": bool(fts_present),
        "distilled_points_columns": sorted(dp_cols),
        "raw_turns_columns": sorted(rt_cols),
        "has_aliases_json": "aliases_json" in rc_cols,
        "has_rag_indexed_flag": "rag_indexed" in dp_cols,
        "has_verify_status": "verify_status" in dp_cols,
    }

    schema_issues: list[str] = []
    if not fts_present:
        schema_issues.append("missing_table:rag_chunks_fts")
    if "deleted_at" not in rc_cols:
        schema_issues.append("missing_column:rag_chunks.deleted_at")
    if "chunk_text" not in rc_cols:
        schema_issues.append("missing_column:rag_chunks.chunk_text")
    if schema_issues:
        report["findings"].append({
            "class": "schema",
            "severity": "high",
            "disposition": "unknown_unverified",
            "reason_code": "schema_incomplete",
            "evidence": schema_issues,
        })
        report["exit_hint"] = 4
        return report

    # --- count parity ------------------------------------------------------
    live_chunks = _scalar(conn, "SELECT COUNT(*) FROM rag_chunks WHERE deleted_at IS NULL")
    fts_rows = _scalar(conn, "SELECT COUNT(*) FROM rag_chunks_fts")
    report["counts"] = {
        "live_rag_chunks": live_chunks,
        "rag_chunks_fts_rows": fts_rows,
        "delta": live_chunks - fts_rows,
    }
    if live_chunks != fts_rows:
        report["findings"].append({
            "class": "count_parity",
            "severity": "high",
            "disposition": "repairable",
            "reason_code": "count_divergence",
            "evidence": {"live_chunks": live_chunks, "fts_rows": fts_rows, "delta": live_chunks - fts_rows},
        })

    # --- identity parity ---------------------------------------------------
    orphan_fts = _scalar(
        conn,
        "SELECT COUNT(*) FROM rag_chunks_fts f "
        "LEFT JOIN rag_chunks r ON r.id = f.rowid "
        "WHERE r.id IS NULL OR r.deleted_at IS NOT NULL",
    )
    missing_in_fts = _scalar(
        conn,
        "SELECT COUNT(*) FROM rag_chunks r "
        "WHERE r.deleted_at IS NULL AND r.id NOT IN (SELECT rowid FROM rag_chunks_fts)",
    )
    duplicate_rowid = _scalar(
        conn, "SELECT COUNT(*) - COUNT(DISTINCT rowid) FROM rag_chunks_fts"
    )
    report["identity"] = {
        "orphan_fts_rows": orphan_fts,
        "missing_in_fts": missing_in_fts,
        "duplicate_rowid_in_fts": duplicate_rowid,
    }
    if orphan_fts:
        report["findings"].append({
            "class": "identity_parity",
            "severity": "high",
            "disposition": "repairable",
            "reason_code": "orphan_fts_rows",
            "evidence": {"count": orphan_fts},
        })
    if missing_in_fts:
        report["findings"].append({
            "class": "identity_parity",
            "severity": "high",
            "disposition": "repairable",
            "reason_code": "missing_in_fts",
            "evidence": {"count": missing_in_fts},
        })
    if duplicate_rowid:
        report["findings"].append({
            "class": "identity_parity",
            "severity": "critical",
            "disposition": "investigate",
            "reason_code": "duplicate_rowid_in_fts",
            "evidence": {"count": duplicate_rowid},
        })

    # --- content parity ----------------------------------------------------
    expected_tags_sql = (
        "COALESCE(r.tags_json,'') || ' ' || COALESCE(r.aliases_json,'')"
        if "aliases_json" in rc_cols
        else "COALESCE(r.tags_json,'')"
    )
    joined_rows = conn.execute(
        f"""
        SELECT f.rowid AS rowid,
               f.chunk_text AS f_chunk_text, COALESCE(r.chunk_text,'') AS r_chunk_text,
               f.subject    AS f_subject,    COALESCE(r.subject,'')    AS r_subject,
               f.subtopic   AS f_subtopic,   COALESCE(r.subtopic,'')   AS r_subtopic,
               f.tags       AS f_tags,       {expected_tags_sql}        AS r_tags
        FROM rag_chunks_fts f
        JOIN rag_chunks r ON r.id = f.rowid
        WHERE r.deleted_at IS NULL
        """
    ).fetchall()

    strict_mismatch = 0
    canonical_mismatch = 0
    mismatch_samples: list[dict[str, Any]] = []
    for row in joined_rows:
        # Tuple-index access: row factory agnostic.
        (rowid_raw, f_ct_raw, r_ct_raw, f_su_raw, r_su_raw,
         f_st_raw, r_st_raw, f_tg_raw, r_tg_raw) = row
        rowid = int(rowid_raw)
        f_ct, r_ct = f_ct_raw or "", r_ct_raw or ""
        f_su, r_su = f_su_raw or "", r_su_raw or ""
        f_st, r_st = f_st_raw or "", r_st_raw or ""
        f_tg, r_tg = f_tg_raw or "", r_tg_raw or ""

        strict_bad = (
            f_ct != r_ct or f_su != r_su or f_st != r_st or f_tg != r_tg
        )
        canonical_bad = (
            not canonical_equal(f_ct, r_ct)
            or not canonical_equal(f_su, r_su)
            or not canonical_equal(f_st, r_st)
            or not canonical_equal(f_tg, r_tg)
        )
        if strict_bad:
            strict_mismatch += 1
        if canonical_bad:
            canonical_mismatch += 1
        if (strict_bad if parity == "strict" else canonical_bad) and len(mismatch_samples) < sample_limit:
            mismatch_samples.append({
                "rowid": rowid,
                "chunk_text_equal": f_ct == r_ct,
                "subject_equal": f_su == r_su,
                "subtopic_equal": f_st == r_st,
                "tags_equal_strict": f_tg == r_tg,
                "tags_equal_canonical": canonical_equal(f_tg, r_tg),
                "f_tags_excerpt": f_tg[:200],
                "r_tags_excerpt": r_tg[:200],
            })

    report["content"] = {
        "joined_live_rows": len(joined_rows),
        "strict_mismatch": strict_mismatch,
        "canonical_mismatch": canonical_mismatch,
        "mismatch_samples": mismatch_samples,
    }

    # Disposition logic for content drift:
    # - canonical mismatch > 0  -> functional FTS corruption (repairable).
    # - strict mismatch > 0 but canonical == 0 -> writer-format inconsistency
    #   (investigate; _rebuild_rag_fts will rewrite these rows but they will
    #   drift again on next distill).
    if canonical_mismatch:
        report["findings"].append({
            "class": "content_parity",
            "severity": "high",
            "disposition": "repairable",
            "reason_code": "canonical_content_drift",
            "evidence": {"count": canonical_mismatch, "samples": mismatch_samples[:5]},
        })
    elif strict_mismatch:
        report["findings"].append({
            "class": "content_parity",
            "severity": "medium",
            "disposition": "investigate",
            "reason_code": "writer_format_inconsistency",
            "evidence": {
                "strict_count": strict_mismatch,
                "canonical_count": canonical_mismatch,
                "explanation": (
                    "FTS rows differ from source in raw string form but match "
                    "after FTS5 tokenization. Indicates a writer (likely "
                    "clm_librarian_distill.index_chunk or "
                    "clm_rag_chunks_reconcile.apply_one) stored ' '.join(tags) "
                    "while _rebuild_rag_fts expects tags_json||' '||aliases_json. "
                    "A rebuild will rewrite these rows but the writer will "
                    "re-introduce the same drift on next distill run."
                ),
                "samples": mismatch_samples[:5],
            },
        })

    # --- invariants --------------------------------------------------------
    live_chunks_missing_dp = _scalar(
        conn,
        "SELECT COUNT(*) FROM rag_chunks rc "
        "LEFT JOIN distilled_points dp ON dp.id = rc.point_id "
        "WHERE rc.deleted_at IS NULL AND (dp.id IS NULL OR dp.deleted_at IS NOT NULL)",
    )
    # K-37 layers 2+3: the two downstream mirrors of an orphan chunk. Each
    # mirror can drift independently of the source row (the 2026-11-11 K-37
    # audit found 3,169 live orphan chunks whose FTS rows and 2,973 live
    # semantic vectors were still physically present), so each layer gets
    # its own gauge instead of re-deriving it from the chunk count.
    fts_rows_orphan_chunk = _scalar(
        conn,
        "SELECT COUNT(*) FROM rag_chunks_fts f "
        "JOIN rag_chunks rc ON rc.id = f.rowid "
        "LEFT JOIN distilled_points dp ON dp.id = rc.point_id "
        "WHERE rc.deleted_at IS NULL AND (dp.id IS NULL OR dp.deleted_at IS NOT NULL)",
    )
    semantic_vectors_orphan_chunk = 0
    if table_exists(conn, "vector_chunks_semantic"):
        semantic_vectors_orphan_chunk = _scalar(
            conn,
            "SELECT COUNT(*) FROM vector_chunks_semantic v "
            "JOIN rag_chunks rc ON rc.id = v.chunk_id "
            "LEFT JOIN distilled_points dp ON dp.id = rc.point_id "
            "WHERE v.deleted_at IS NULL AND rc.deleted_at IS NULL "
            "AND (dp.id IS NULL OR dp.deleted_at IS NOT NULL)",
        )
    rag_indexed_no_chunk = 0
    if "rag_indexed" in dp_cols:
        rag_indexed_no_chunk = _scalar(
            conn,
            "SELECT COUNT(*) FROM distilled_points dp "
            "WHERE dp.deleted_at IS NULL AND COALESCE(dp.rag_indexed,0)=1 "
            "AND NOT EXISTS (SELECT 1 FROM rag_chunks rc "
            "  WHERE rc.point_id=dp.id AND rc.deleted_at IS NULL)",
        )
    live_dp_ok_no_chunk = 0
    if "point" in dp_cols:
        # W4/P6: eligibility is the ONE indexable matcher (schema.py), not a
        # private ok-only copy. indexable_point_sql adapts to the columns this
        # DB has (legacy schemas without verify_status/qwen_verify_status get
        # no status clauses), mirroring clm_distill_rag_coverage.eligible_filter.
        live_dp_ok_no_chunk = _scalar(
            conn,
            "SELECT COUNT(*) FROM distilled_points dp "
            "WHERE dp.deleted_at IS NULL"
            f"{indexable_point_sql(dp_cols)} "
            "AND LENGTH(TRIM(COALESCE(dp.point,'')))>0 "
            "AND NOT EXISTS (SELECT 1 FROM rag_chunks rc "
            "  WHERE rc.point_id=dp.id AND rc.deleted_at IS NULL)",
        )
    trigger_count = _scalar(
        conn,
        "SELECT COUNT(*) FROM sqlite_master WHERE type='trigger' "
        "AND tbl_name IN ('rag_chunks','rag_chunks_fts')",
    )
    report["invariants"] = {
        "live_chunks_with_missing_or_deleted_dp": live_chunks_missing_dp,
        "fts_rows_for_live_orphan_chunks": fts_rows_orphan_chunk,
        "live_semantic_vectors_for_orphan_chunks": semantic_vectors_orphan_chunk,
        "rag_indexed_but_no_live_chunk": rag_indexed_no_chunk,
        "live_dp_ok_no_live_chunk": live_dp_ok_no_chunk,
        "trigger_drift_count": trigger_count,
    }
    if live_chunks_missing_dp:
        report["findings"].append({
            "class": "invariant",
            "severity": "high",
            "disposition": "investigate",
            "reason_code": "live_chunks_orphan_dp",
            "evidence": {"count": live_chunks_missing_dp},
        })
    if fts_rows_orphan_chunk:
        report["findings"].append({
            "class": "invariant",
            "severity": "high",
            "disposition": "investigate",
            "reason_code": "fts_rows_orphan_chunk",
            "evidence": {"count": fts_rows_orphan_chunk},
        })
    if semantic_vectors_orphan_chunk:
        report["findings"].append({
            "class": "invariant",
            "severity": "high",
            "disposition": "investigate",
            "reason_code": "semantic_vectors_orphan_chunk",
            "evidence": {"count": semantic_vectors_orphan_chunk},
        })
    if rag_indexed_no_chunk:
        report["findings"].append({
            "class": "invariant",
            "severity": "medium",
            "disposition": "investigate",
            "reason_code": "rag_indexed_flag_drift",
            "evidence": {"count": rag_indexed_no_chunk},
        })
    if live_dp_ok_no_chunk:
        report["findings"].append({
            "class": "invariant",
            "severity": "medium",
            "disposition": "investigate",
            "reason_code": "eligible_dp_missing_chunk",
            "evidence": {"count": live_dp_ok_no_chunk},
        })
    if trigger_count:
        report["findings"].append({
            "class": "invariant",
            "severity": "high",
            "disposition": "investigate",
            "reason_code": "trigger_schema_drift",
            "evidence": {"count": trigger_count},
        })

    # --- exit hint ---------------------------------------------------------
    # Highest severity class wins: schema=4 > investigate=3 > repairable=2 > clean=0.
    if report["exit_hint"] < 4:
        for f in report["findings"]:
            if f["disposition"] == "investigate":
                report["exit_hint"] = max(report["exit_hint"], 3)
            elif f["disposition"] == "repairable":
                report["exit_hint"] = max(report["exit_hint"], 2)
    return report


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(
        description="Read-only FTS / rag_chunks integrity verifier (D4)."
    )
    ap.add_argument("--db", type=Path, default=DEFAULT_DB,
                    help=f"librarian.db path (default: {DEFAULT_DB})")
    ap.add_argument("--parity", choices=("strict", "canonical"), default="canonical",
                    help="Content-parity mode (default: canonical).")
    ap.add_argument("--json", type=Path, default=None,
                    help="Optional output path for the JSON report.")
    ap.add_argument("--sample-limit", type=int, default=25,
                    help="Max mismatch samples to embed in the report (default 25).")
    ap.add_argument("--fail-on-drift", action="store_true",
                    help="Exit non-zero when any finding exists. Default behavior.")
    ap.add_argument("--no-fail", dest="fail_on_drift", action="store_false",
                    help="Always exit 0 (use for ad-hoc inspection).")
    ap.set_defaults(fail_on_drift=True)
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if not args.db.exists():
        print(json.dumps({
            "schema_version": SCHEMA_VERSION,
            "version": VERSION,
            "generated_at": _now_iso(),
            "error": f"db_not_found:{args.db}",
        }, ensure_ascii=False, indent=2))
        return 4
    conn = connect_readonly(args.db)
    try:
        report = verify(conn, parity=args.parity, sample_limit=args.sample_limit)
    finally:
        conn.close()

    payload = json.dumps(report, ensure_ascii=False, indent=2)
    print(payload)
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(payload, encoding="utf-8")

    if not args.fail_on_drift:
        return 0
    return int(report["exit_hint"])


if __name__ == "__main__":
    raise SystemExit(main())
