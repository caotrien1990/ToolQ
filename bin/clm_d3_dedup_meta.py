#!/usr/bin/env python3
# pyright: reportOperatorIssue=false, reportGeneralTypeIssues=false
"""D3: Report duplicate distilled_points per raw_turn_id (D3a, READ-ONLY) +
downgrade legacy_heuristic metadata_reviewed -> pending (D3b, mutating).

Scope
-----
**D3a — collision REPORTING only (no mutation path)**
The D0 audit established that duplicate identity is *the same raw_turn_id
appearing N>1 times in live distilled_points*. D3a is a **detection and
regression artifact only**: it reports how many dup groups exist, how many
FK references currently point at a non-canonical dup id, and which groups
have metadata conflicts. It performs **no writes, no soft-delete, no relink,
no mapping table creation**. Same-raw_turn_id duplicates are a *feature* of
the distillation pipeline (one raw turn legitimately yields multiple distinct
points), so they are NEVER removable by this tool. Any future dedup decision
is a separate, explicitly-governed workflow, not an ``--apply`` flag here.

The CLI hard-fails if ``--phase a --apply`` is requested. ``--phase a
--dry-run`` and ``--phase a --verify-only`` are the only supported modes.

**D3b — metadata_reviewed downgrade**
D0 established the predicate: ``verify_status='metadata_reviewed'`` AND
``verify_source='legacy_heuristic'`` marks rows that were bulk-marked by the
legacy heuristic rather than human review. They are downgraded to
``verify_status='pending'`` with ``verify_source`` preserved as
``'legacy_heuristic'`` so downstream re-verification can re-candidate them.
``human_override``, ``qwen_auto``, ``ok``, ``needs_adjudication`` and
``suspect`` rows are NOT touched. An audit ledger ``d3_meta_ledger`` records
``dp_id, from_status, to_status, from_source, to_source, protected_snapshot``
where ``protected_snapshot`` is a JSON snapshot of the protected fields
(``subject``, ``point``, ``evidence_snippet``, ``rag_indexed``,
``vector_eligible``, ``migration_batch_id``) captured *before* the downgrade.
``verify_d3b`` compares live rows against this snapshot to assert the
downgrade only touched ``verify_status``.

**Dry-run first, then apply** inside a bounded transaction (D3b only).
Idempotent: second apply mutates zero rows. Pre/post counts + invariant
checks.

Usage
-----
    # D3a REPORT on production (read-only, always)
    python bin/clm_d3_dedup_meta.py --db "path/to/librarian.db" --phase a --dry-run
    python bin/clm_d3_dedup_meta.py --db "path/to/librarian.db" --phase a --verify-only

    # D3a --apply is NOT SUPPORTED (hard fail). Same-raw_turn_id duplicates
    # are a feature, not a defect; dedup is out-of-scope for this tool.

    # D3b dry-run / apply
    python bin/clm_d3_dedup_meta.py --db "path/to/librarian.db" --phase b --dry-run
    python bin/clm_d3_dedup_meta.py --db "path/to/librarian.db" --phase b --apply

    # Verify invariants only
    python bin/clm_d3_dedup_meta.py --db "path/to/librarian.db" --phase b --verify-only
"""

from __future__ import annotations

import argparse
import io
import json
import os
import sqlite3
import sys
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path


def _force_utf8_stdout() -> None:
    out = getattr(sys, "stdout", None)
    if out is None or not hasattr(out, "buffer"):
        return
    try:
        if (getattr(out, "encoding", "") or "").lower().replace("-", "") == "utf8":
            return
        if not hasattr(out, "fileno"):
            return
        out.fileno()
    except Exception:
        return
    try:
        sys.stdout = io.TextIOWrapper(out.buffer, encoding="utf-8", errors="replace")
    except Exception:
        pass


if __name__ == "__main__":
    _force_utf8_stdout()


DEFAULT_DB = Path(
    os.environ.get("CLAUDE_MEM_HOME", str(Path.home() / ".claude-mem"))
) / "librarian.db"

ARCHIVE_DIR = Path("D:/BR/ToolQ_benchmark_archive/2nd_brain")

# FK references that WOULD have been re-pointed to canonical if dedup were
# permissible. Kept as a *read-only* accounting target: ``d3a_relink_counts``
# reports how many rows in each FK table currently reference a non-canonical
# dup id, as a report metric. No relink mutation is performed.
RELINK_TARGETS: list[tuple[str, str]] = [
    ("rag_chunks", "point_id"),
    ("vector_chunks", "point_id"),
    ("vector_chunks_v2", "point_id"),
    ("vector_chunks_semantic", "point_id"),
    ("review_queue", "applied_point_id"),
]

D3A_REASON = "D3a REPORT ONLY: same raw_turn_id distilled multiple times; no mutation performed"
D3B_REASON = "D3b metadata downgrade: metadata_reviewed from legacy_heuristic bulk-mark (not human review)"

# Protected D3b fields: these MUST NOT change as a side-effect of the
# metadata_reviewed -> pending downgrade. ``verify_d3b`` asserts equality
# against the ledger snapshot.
D3B_PROTECTED_FIELDS: tuple[str, ...] = (
    "subject",
    "point",
    "evidence_snippet",
    "rag_indexed",
    "vector_eligible",
    "migration_batch_id",
)

# D3b non-candidate (status, source) pairs that MUST be left intact by the
# downgrade. Each entry is (verify_status, verify_source); ``None`` source
# matches NULL / any-source.
D3B_NON_CANDIDATE_PAIRS: tuple[tuple[str, str | None], ...] = (
    ("metadata_reviewed", "human_override"),
    ("metadata_reviewed", "qwen_auto"),
    ("ok", None),
    ("needs_adjudication", None),
    ("suspect", None),
)

LEDGER_DDL = """
CREATE TABLE IF NOT EXISTS d3_meta_ledger (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    dp_id        INTEGER NOT NULL,
    from_status  TEXT    NOT NULL,
    to_status    TEXT    NOT NULL,
    from_source  TEXT,
    to_source    TEXT,
    reason       TEXT    NOT NULL,
    protected_snapshot TEXT,
    snapshot_status TEXT,
    applied_at   TEXT    NOT NULL,
    rolled_back_at TEXT
)
""".strip()

# Legacy d3_meta_ledger schema pre-dates the protected_snapshot column. The
# production database holds ~13,576 ledger rows written before that column
# existed; under the pre-fix ``verify_d3b`` any SELECT on ``protected_snapshot``
# crashed with ``sqlite3.OperationalError: no such column``. B-D3-R01 Option 3:
# add the column NULLable via idempotent migration, treat pre-migration rows
# (snapshot IS NULL) as ``legacy_unverifiable`` and NEVER backfill them, and
# make the verifier version-aware so it does not crash against a pre-schema
# ledger nor silently mark those rows as verified.
D3B_LEDGER_OPTIONAL_COLUMNS: tuple[tuple[str, str], ...] = (
    ("protected_snapshot", "TEXT"),
    ("snapshot_status", "TEXT"),
)


def _ledger_columns(conn: sqlite3.Connection) -> set[str]:
    """Return the set of column names currently present on d3_meta_ledger.

    Returns an empty set when the table does not exist. PRAGMA table_info is
    read-only and safe to call against any connection (including ``mode=ro``).
    """
    rows = conn.execute("PRAGMA table_info(d3_meta_ledger)").fetchall()
    return {str(r[1]) for r in rows}


def d3b_ledger_has_protected_snapshot(conn: sqlite3.Connection) -> bool:
    """True when d3_meta_ledger exists AND has the protected_snapshot column."""
    return "protected_snapshot" in _ledger_columns(conn)


def ensure_d3b_ledger_schema(
    conn: sqlite3.Connection, *, apply_if_missing: bool = True
) -> dict[str, object]:
    """Idempotently upgrade d3_meta_ledger to the current schema.

    Behaviour
    ---------
    - Table absent: create it via ``LEDGER_DDL`` (which already includes the
      optional columns) when ``apply_if_missing`` is True.
    - Table present, column missing: ``ALTER TABLE ... ADD COLUMN <col> TEXT``
      (NULLable, no default) — additive only; existing rows keep NULL.
    - Column already present: no-op.
    - ``apply_if_missing=False`` (read-only verify): never executes DDL; only
      reports what is missing so callers can decide.

    Existing rows are NEVER backfilled — they are the pre-migration legacy
    cohort and must remain distinguishable as ``legacy_unverifiable``.

    Returns a small report dict ``{created_table, added_columns, present_columns,
    missing_columns}`` describing what was (or would be) done.
    """
    cols_before = _ledger_columns(conn)
    report: dict[str, object] = {
        "created_table": False,
        "added_columns": [],
        "present_columns": sorted(cols_before),
        "missing_columns": [],
    }

    if not cols_before:
        # Table absent entirely.
        report["missing_columns"] = [name for name, _ in D3B_LEDGER_OPTIONAL_COLUMNS]
        if not apply_if_missing:
            return report
        conn.execute(LEDGER_DDL)
        report["created_table"] = True
        report["present_columns"] = sorted(_ledger_columns(conn))
        report["missing_columns"] = []
        return report

    missing = [name for name, _ in D3B_LEDGER_OPTIONAL_COLUMNS if name not in cols_before]
    report["missing_columns"] = list(missing)
    if not apply_if_missing or not missing:
        return report

    added: list[str] = []
    for name, col_type in D3B_LEDGER_OPTIONAL_COLUMNS:
        if name in cols_before:
            continue
        # ALTER TABLE ... ADD COLUMN with NULLable TEXT is a metadata-only op
        # in SQLite; it does not rewrite existing rows.
        conn.execute(f"ALTER TABLE d3_meta_ledger ADD COLUMN {name} {col_type}")
        added.append(name)
    report["added_columns"] = added
    report["present_columns"] = sorted(_ledger_columns(conn))
    report["missing_columns"] = []
    return report


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# D3a — REPORT ONLY: dup-group + collision + FK-reference accounting
# ---------------------------------------------------------------------------


@dataclass
class DupGroup:
    raw_turn_id: int
    canonical_id: int
    dup_ids: list[int]
    dup_count: int


@dataclass
class D3aSummary:
    db_path: str
    mode: str
    generated_at: str
    totals: dict[str, int] = field(default_factory=dict)
    relink_counts: dict[str, int] = field(default_factory=dict)
    groups: list[DupGroup] = field(default_factory=list)
    collision_groups: list[dict] = field(default_factory=list)


DISCOVER_DUP_SQL = """
SELECT raw_turn_id, MIN(id) AS canonical_id, COUNT(*) AS cnt
FROM distilled_points
WHERE COALESCE(deleted_at, '') = ''
GROUP BY raw_turn_id
HAVING COUNT(*) > 1
ORDER BY raw_turn_id ASC
""".strip()


def discover_dup_groups(conn: sqlite3.Connection) -> list[DupGroup]:
    """Return every live dp group keyed by raw_turn_id with >1 live rows."""
    out: list[DupGroup] = []
    for raw_turn_id, canonical_id, cnt in conn.execute(DISCOVER_DUP_SQL):
        dup_ids = [
            int(r[0])
            for r in conn.execute(
                "SELECT id FROM distilled_points "
                "WHERE raw_turn_id=? AND COALESCE(deleted_at,'')='' "
                "AND id <> ? ORDER BY id ASC",
                (raw_turn_id, canonical_id),
            )
        ]
        out.append(
            DupGroup(
                raw_turn_id=int(raw_turn_id),
                canonical_id=int(canonical_id),
                dup_ids=dup_ids,
                dup_count=int(cnt),
            )
        )
    return out


def detect_collisions(conn: sqlite3.Connection, groups: list[DupGroup]) -> list[dict]:
    """Find groups whose metadata conflicts with the canonical row.

    Detection only. We NEVER merge conflicting metadata; we report the
    conflict so a human can adjudicate. Conflict = any of (subject, point,
    verify_status, verify_source, migration_batch_id) differs between
    canonical and any dup.
    """
    conflicts: list[dict] = []
    for g in groups:
        canon = conn.execute(
            "SELECT subject, point, verify_status, verify_source, migration_batch_id "
            "FROM distilled_points WHERE id=?",
            (g.canonical_id,),
        ).fetchone()
        if canon is None:
            continue
        for dup_id in g.dup_ids:
            dup = conn.execute(
                "SELECT subject, point, verify_status, verify_source, migration_batch_id "
                "FROM distilled_points WHERE id=?",
                (dup_id,),
            ).fetchone()
            if dup is None:
                continue
            diffs = [
                col
                for col, a, b in zip(
                    ("subject", "point", "verify_status", "verify_source", "migration_batch_id"),
                    canon,
                    dup,
                )
                if (a or "") != (b or "")
            ]
            if diffs:
                conflicts.append(
                    {
                        "raw_turn_id": g.raw_turn_id,
                        "canonical_id": g.canonical_id,
                        "dup_id": dup_id,
                        "diff_columns": diffs,
                    }
                )
    return conflicts


def d3a_relink_counts(conn: sqlite3.Connection, groups: list[DupGroup]) -> dict[str, int]:
    """Count how many rows in each FK table currently point at a dup id.

    REPORT ONLY: this is a report metric; no relink mutation is performed.
    """
    all_dup_ids = [d for g in groups for d in g.dup_ids]
    if not all_dup_ids:
        return {f"{t}.{c}": 0 for t, c in RELINK_TARGETS}
    # Chunked IN-clauses to stay under SQLite's host-parameter limit (default 999).
    counts: dict[str, int] = {}
    for table, col in RELINK_TARGETS:
        total = 0
        for i in range(0, len(all_dup_ids), 500):
            chunk = all_dup_ids[i : i + 500]
            placeholders = ",".join("?" for _ in chunk)
            n = conn.execute(
                f"SELECT COUNT(*) FROM {table} WHERE {col} IN ({placeholders})",
                chunk,
            ).fetchone()[0]
            total += int(n or 0)
        counts[f"{table}.{col}"] = total
    return counts


def run_d3a(conn: sqlite3.Connection, db_path: str, *, apply: bool) -> D3aSummary:
    """Compute the D3a report. ``apply=True`` is NOT SUPPORTED and raises.

    D3a is a detection/regression artifact. Same-raw_turn_id duplicates are
    a feature of the pipeline (one raw turn yields multiple distinct points);
    this tool must not soft-delete them. The ``apply`` parameter exists only
    for backward API compatibility and must be ``False``.
    """
    if apply:
        raise RuntimeError(
            "D3a apply is not supported: same-raw_turn_id duplicates are a "
            "feature, not a defect. Use --phase a --dry-run or --verify-only."
        )
    groups = discover_dup_groups(conn)
    collisions = detect_collisions(conn, groups)
    relink_counts = d3a_relink_counts(conn, groups)

    summary = D3aSummary(
        db_path=db_path,
        mode="report",
        generated_at=_now_iso(),
        groups=groups,
        collision_groups=collisions,
        relink_counts=relink_counts,
    )
    summary.totals = {
        "raw_turns_live": conn.execute(
            "SELECT COUNT(*) FROM raw_turns WHERE COALESCE(deleted_at,'')=''"
        ).fetchone()[0],
        "distilled_points_live": conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE COALESCE(deleted_at,'')=''"
        ).fetchone()[0],
        "dup_groups": len(groups),
        "dup_rows_total": sum(g.dup_count for g in groups),
        "collision_groups": len(collisions),
    }
    return summary


def verify_d3a(conn: sqlite3.Connection) -> dict[str, object]:
    """Read-only post-hoc invariant checks for D3a.

    All checks are pure SELECTs. They describe the current state of the
    database without mutating it.
    """
    checks: dict[str, object] = {}

    # 1. Live dup-group count (REPORT METRIC — same-raw_turn_id duplicates are
    # expected; this is a regression tracker, not a "must be zero" invariant).
    checks["live_dup_groups"] = conn.execute(
        "SELECT COUNT(*) FROM (SELECT raw_turn_id FROM distilled_points "
        "WHERE COALESCE(deleted_at,'')='' GROUP BY raw_turn_id HAVING COUNT(*)>1)"
    ).fetchone()[0]

    # 2. No live dp has a smaller SOFT-DELETED sibling with the same
    # raw_turn_id (i.e. nothing outside this tool soft-deleted the canonical
    # while leaving a larger id live). Live dup groups are a feature and are
    # NOT a violation.
    checks["smaller_soft_deleted_sibling_violations"] = conn.execute(
        """
        SELECT COUNT(*) FROM distilled_points live
        WHERE COALESCE(live.deleted_at,'')=''
          AND EXISTS (
            SELECT 1 FROM distilled_points other
            WHERE other.raw_turn_id = live.raw_turn_id
              AND other.id < live.id
              AND other.deleted_at IS NOT NULL
          )
        """
    ).fetchone()[0]

    # 3. No live rag_chunks referencing a soft-deleted dp (dangling ref check).
    checks["rag_chunks_orphaned_to_soft_deleted_dp"] = conn.execute(
        """
        SELECT COUNT(*) FROM rag_chunks rc
        JOIN distilled_points dp ON dp.id = rc.point_id
        WHERE COALESCE(rc.deleted_at,'')='' AND dp.deleted_at IS NOT NULL
        """
    ).fetchone()[0]

    # 4. No live rag_chunks whose point_id does not exist at all.
    checks["rag_chunks_orphaned_no_dp"] = conn.execute(
        """
        SELECT COUNT(*) FROM rag_chunks rc
        LEFT JOIN distilled_points dp ON dp.id = rc.point_id
        WHERE COALESCE(rc.deleted_at,'')='' AND dp.id IS NULL
        """
    ).fetchone()[0]

    # 5. Vector references still point at existing dp rows.
    for table in ("vector_chunks", "vector_chunks_v2", "vector_chunks_semantic"):
        checks[f"{table}_orphan_live_dp"] = conn.execute(
            f"""
            SELECT COUNT(*) FROM {table} v
            LEFT JOIN distilled_points dp ON dp.id = v.point_id
            WHERE dp.id IS NULL
            """
        ).fetchone()[0]

    # 6. FTS agreement: live rag_chunks == live rag_chunks_fts.
    live_chunks = conn.execute(
        "SELECT COUNT(*) FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
    ).fetchone()[0]
    fts_rows = conn.execute("SELECT COUNT(*) FROM rag_chunks_fts").fetchone()[0]
    checks["live_chunks"] = live_chunks
    checks["fts_rows"] = fts_rows
    checks["fts_match"] = live_chunks == fts_rows

    return checks


# ---------------------------------------------------------------------------
# D3b — metadata_reviewed downgrade (the only mutating phase)
# ---------------------------------------------------------------------------


@dataclass
class MetaCandidate:
    dp_id: int
    raw_turn_id: int
    subject: str
    verify_status: str
    verify_source: str | None
    migration_batch_id: str | None


@dataclass
class D3bSummary:
    db_path: str
    mode: str
    generated_at: str
    totals: dict[str, int] = field(default_factory=dict)
    pre_counts: dict[str, int] = field(default_factory=dict)
    post_counts: dict[str, int] = field(default_factory=dict)
    candidates: list[MetaCandidate] = field(default_factory=list)
    downgraded_count: int = 0
    ledger_inserted: int = 0


D3B_PREDICATE = (
    "COALESCE(dp.deleted_at,'')='' "
    "AND dp.verify_status='metadata_reviewed' "
    "AND dp.verify_source='legacy_heuristic'"
)


def discover_meta_candidates(conn: sqlite3.Connection) -> list[MetaCandidate]:
    out: list[MetaCandidate] = []
    sql = (
        "SELECT dp.id, dp.raw_turn_id, dp.subject, dp.verify_status, dp.verify_source, dp.migration_batch_id "
        "FROM distilled_points dp WHERE " + D3B_PREDICATE + " ORDER BY dp.id ASC"
    )
    for row in conn.execute(sql):
        dp_id, raw_turn_id, subject, vs, vsrc, mbid = row
        out.append(
            MetaCandidate(
                dp_id=int(dp_id),
                raw_turn_id=int(raw_turn_id),
                subject=subject or "",
                verify_status=vs or "",
                verify_source=vsrc,
                migration_batch_id=mbid,
            )
        )
    return out


def _meta_counts(conn: sqlite3.Connection) -> dict[str, int]:
    out: dict[str, int] = {}
    for row in conn.execute(
        "SELECT verify_status, COALESCE(verify_source,''), COUNT(*) FROM distilled_points "
        "WHERE COALESCE(deleted_at,'')='' GROUP BY 1,2"
    ):
        vs, vsrc, n = row
        out[f"{vs}|{vsrc}"] = int(n)
    return out


def _snapshot_protected_fields(conn: sqlite3.Connection, dp_id: int) -> dict[str, object]:
    """Capture pre-downgrade values of D3B_PROTECTED_FIELDS for one dp row."""
    cols = ", ".join(D3B_PROTECTED_FIELDS)
    row = conn.execute(
        f"SELECT {cols} FROM distilled_points WHERE id=?",
        (dp_id,),
    ).fetchone()
    if row is None:
        return {}
    return {col: row[i] for i, col in enumerate(D3B_PROTECTED_FIELDS)}


def apply_d3b(conn: sqlite3.Connection, candidates: list[MetaCandidate]) -> tuple[int, int]:
    """Downgrade metadata_reviewed/legacy_heuristic -> pending (source preserved).

    Idempotent: a second run finds zero rows still matching the predicate, so
    no UPDATEs execute and no ledger rows are inserted. For every downgraded
    row, a JSON snapshot of D3B_PROTECTED_FIELDS is captured BEFORE the UPDATE
    and stored in the ledger so ``verify_d3b`` can assert the protected fields
    were not altered by the downgrade.
    """
    now = _now_iso()
    # Idempotent schema migration BEFORE any ledger INSERT. Additive only —
    # adds protected_snapshot (and snapshot_status) when missing, never
    # backfills existing rows. Safe to call on every apply run.
    ensure_d3b_ledger_schema(conn, apply_if_missing=True)
    downgraded = 0
    ledger_inserted = 0

    for c in candidates:
        # Idempotent guard inside transaction: re-check predicate before write.
        row = conn.execute(
            "SELECT verify_status, verify_source FROM distilled_points WHERE id=?",
            (c.dp_id,),
        ).fetchone()
        if row is None:
            continue
        vs, vsrc = row
        if vs != "metadata_reviewed" or vsrc != "legacy_heuristic":
            continue

        # Snapshot protected fields BEFORE the UPDATE.
        snapshot = _snapshot_protected_fields(conn, c.dp_id)

        cur = conn.execute(
            "UPDATE distilled_points "
            "SET verify_status='pending' "
            "WHERE id=? AND verify_status='metadata_reviewed' AND verify_source='legacy_heuristic' "
            "AND COALESCE(deleted_at,'')=''",
            (c.dp_id,),
        )
        if cur.rowcount:
            downgraded += int(cur.rowcount)
            conn.execute(
                "INSERT INTO d3_meta_ledger(dp_id, from_status, to_status, from_source, to_source, reason, protected_snapshot, applied_at) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (
                    c.dp_id,
                    "metadata_reviewed",
                    "pending",
                    "legacy_heuristic",
                    "legacy_heuristic",
                    D3B_REASON,
                    json.dumps(snapshot, ensure_ascii=False, default=str),
                    now,
                ),
            )
            ledger_inserted += 1

    return downgraded, ledger_inserted


def run_d3b(conn: sqlite3.Connection, db_path: str, *, apply: bool) -> D3bSummary:
    candidates = discover_meta_candidates(conn)
    summary = D3bSummary(
        db_path=db_path,
        mode="apply" if apply else "dry-run",
        generated_at=_now_iso(),
        candidates=candidates,
    )
    summary.pre_counts = _meta_counts(conn)
    summary.totals = {
        "candidates_live": len(candidates),
        "live_dp": conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE COALESCE(deleted_at,'')=''"
        ).fetchone()[0],
    }
    if not apply:
        return summary

    downgraded, ledger_inserted = apply_d3b(conn, candidates)
    summary.downgraded_count = downgraded
    summary.ledger_inserted = ledger_inserted
    summary.post_counts = _meta_counts(conn)
    return summary


def verify_d3b(conn: sqlite3.Connection, *, strict: bool = False) -> dict[str, object]:
    """Read-only post-downgrade invariant checks for D3b (version-aware).

    Asserts (a) no remaining live candidates, (b) every non-candidate
    status/source bucket is intact, (c) ledger rows match downgraded rows,
    (d) verify_source preserved, and (e) protected-field equality against the
    JSON snapshot — but ONLY for ledger rows that actually carry a snapshot.

    Schema-awareness (B-D3-R01 Option 3)
    ------------------------------------
    The production ledger pre-dates the ``protected_snapshot`` column. This
    verifier probes ``PRAGMA table_info`` BEFORE touching that column, so it
    never crashes on a pre-schema ledger. Rows are bucketed as:

    - ``legacy_unverifiable`` — snapshot IS NULL (pre-migration rows; nothing
      to compare against; NEVER counted as verified, NEVER counted as a
      mismatch, NEVER backfilled).
    - ``future_verified`` — snapshot present AND every protected field equal.
    - ``future_mismatch`` — snapshot present BUT at least one protected field
      differs (hard failure regardless of ``strict``).

    ``overall_verdict``:
    - ``PASS`` — no candidates, no future mismatch, AND (no legacy rows OR
      ``strict=False`` with zero legacy rows … see below).
    - ``PASS_WITH_LEGACY_UNVERIFIABLE`` — ``strict=False`` (default), zero
      candidates, zero future mismatches, but at least one legacy row exists.
    - ``FAIL`` — any candidate remaining, any future mismatch, or any other
      hard violation. Also returned when ``strict=True`` and legacy rows
      exist (strict mode treats legacy_unverifiable as a failure).
    """
    checks: dict[str, object] = {}

    # 1. No remaining live candidate.
    checks["candidates_remaining"] = conn.execute(
        f"SELECT COUNT(*) FROM distilled_points dp WHERE {D3B_PREDICATE}"
    ).fetchone()[0]

    # 2. Non-candidate (status, source) buckets intact. For each entry in
    # D3B_NON_CANDIDATE_PAIRS, report the live count. A non-zero count is
    # "intact" only when the pair was present pre-apply; we report raw counts
    # and let callers compare against their own pre-apply snapshot. These
    # buckets MUST NOT be decremented by the D3b downgrade.
    for status, source in D3B_NON_CANDIDATE_PAIRS:
        if source is None:
            key = f"non_candidate_{status}_any_source_intact"
            checks[key] = conn.execute(
                "SELECT COUNT(*) FROM distilled_points "
                "WHERE COALESCE(deleted_at,'')='' AND verify_status=?",
                (status,),
            ).fetchone()[0]
        else:
            key = f"non_candidate_{status}_{source}_intact"
            checks[key] = conn.execute(
                "SELECT COUNT(*) FROM distilled_points "
                "WHERE COALESCE(deleted_at,'')='' AND verify_status=? AND verify_source=?",
                (status, source),
            ).fetchone()[0]

    # 3. Schema probe BEFORE any reference to protected_snapshot. If the
    # ledger table is absent or the column is missing, every ledger row is
    # by definition legacy_unverifiable and we skip the snapshot SELECT.
    ledger_present = bool(_ledger_columns(conn))
    has_snapshot_col = d3b_ledger_has_protected_snapshot(conn)
    checks["ledger_table_present"] = ledger_present
    checks["ledger_has_protected_snapshot_column"] = has_snapshot_col

    # 4. Ledger rows == downgraded count. When the table is absent both are 0.
    if ledger_present:
        checks["ledger_rows"] = conn.execute(
            "SELECT COUNT(*) FROM d3_meta_ledger WHERE rolled_back_at IS NULL"
        ).fetchone()[0]
        checks["downgraded_to_pending"] = conn.execute(
            "SELECT COUNT(*) FROM distilled_points dp "
            "WHERE COALESCE(dp.deleted_at,'')='' AND dp.verify_status='pending' "
            "AND dp.verify_source='legacy_heuristic' "
            "AND EXISTS (SELECT 1 FROM d3_meta_ledger L WHERE L.dp_id=dp.id AND L.rolled_back_at IS NULL)"
        ).fetchone()[0]

        # 5. verify_source preserved across the downgrade.
        checks["verify_source_preserved"] = conn.execute(
            "SELECT COUNT(*) FROM distilled_points dp "
            "JOIN d3_meta_ledger L ON L.dp_id=dp.id AND L.rolled_back_at IS NULL "
            "WHERE dp.verify_source = L.from_source"
        ).fetchone()[0]
    else:
        checks["ledger_rows"] = 0
        checks["downgraded_to_pending"] = 0
        checks["verify_source_preserved"] = 0

    # 6. Protected-field comparison (version-aware). Three buckets:
    # legacy_unverifiable / future_verified / future_mismatch. When the column
    # is absent we do NOT run the snapshot SELECT at all.
    cols = ", ".join(["dp.id"] + [f"dp.{c}" for c in D3B_PROTECTED_FIELDS])
    mismatches: list[dict] = []
    legacy_unverifiable_rows = 0
    future_verified_rows = 0

    if has_snapshot_col:
        for ledger_id, dp_id, snapshot_json in conn.execute(
            "SELECT id, dp_id, protected_snapshot FROM d3_meta_ledger "
            "WHERE rolled_back_at IS NULL"
        ):
            if snapshot_json is None or snapshot_json == "":
                # Pre-migration legacy row: cannot compare, do NOT count as
                # verified, do NOT count as a mismatch, NEVER backfill.
                legacy_unverifiable_rows += 1
                continue
            try:
                snapshot = json.loads(snapshot_json)
            except Exception:
                mismatches.append(
                    {"ledger_id": ledger_id, "dp_id": dp_id, "field": "<snapshot>",
                     "error": "snapshot_json_unparseable"}
                )
                continue
            row = conn.execute(
                f"SELECT {cols} FROM distilled_points dp WHERE dp.id=?",
                (dp_id,),
            ).fetchone()
            if row is None:
                mismatches.append(
                    {"ledger_id": ledger_id, "dp_id": dp_id, "field": "<row>",
                     "error": "dp_row_missing"}
                )
                continue
            live = {col: row[i + 1] for i, col in enumerate(D3B_PROTECTED_FIELDS)}
            row_had_mismatch = False
            for f in D3B_PROTECTED_FIELDS:
                snap_v = snapshot.get(f)
                live_v = live.get(f)
                if (snap_v or None) != (live_v or None) and str(snap_v) != str(live_v):
                    row_had_mismatch = True
                    mismatches.append(
                        {
                            "ledger_id": ledger_id,
                            "dp_id": dp_id,
                            "field": f,
                            "snapshot": snap_v,
                            "live": live_v,
                        }
                    )
            if not row_had_mismatch:
                future_verified_rows += 1
    else:
        # Column missing entirely: every ledger row is legacy by definition.
        # We cannot classify per-row without the column, so report the count
        # of non-rolled-back ledger rows as the legacy cohort size.
        legacy_unverifiable_rows = int(checks["ledger_rows"]) if ledger_present else 0

    checks["legacy_unverifiable_rows"] = legacy_unverifiable_rows
    checks["future_verified_rows"] = future_verified_rows
    checks["future_mismatch_count"] = len(mismatches)
    # Backwards-compatible aliases for the pre-fix key names. ``rows_checked``
    # now means "rows whose protected fields were actually compared" (i.e.
    # future_verified + future_mismatch rows), NOT the legacy cohort.
    compared_rows = future_verified_rows + sum(
        1 for m in mismatches if "field" in m and not str(m.get("field", "")).startswith("<")
    )
    # A mismatch row may contribute multiple field-level entries; collapse to
    # distinct ledger_ids for the "rows_checked" alias.
    mismatch_ledger_ids = {
        m.get("ledger_id") for m in mismatches if m.get("ledger_id") is not None
    }
    compared_rows = future_verified_rows + len(mismatch_ledger_ids)
    checks["protected_fields_rows_checked"] = compared_rows
    checks["protected_fields_mismatch_count"] = len(mismatches)
    checks["protected_fields_mismatches_sample"] = mismatches[:20]

    # 7. Overall verdict.
    candidates_remaining = int(checks["candidates_remaining"])
    future_mismatch_count = int(checks["future_mismatch_count"])
    if candidates_remaining > 0 or future_mismatch_count > 0:
        verdict = "FAIL"
    elif strict and legacy_unverifiable_rows > 0:
        # Strict mode refuses to PASS while any ledger row is unverifiable.
        verdict = "FAIL"
    elif legacy_unverifiable_rows > 0:
        verdict = "PASS_WITH_LEGACY_UNVERIFIABLE"
    else:
        verdict = "PASS"
    checks["overall_verdict"] = verdict
    checks["strict_mode"] = bool(strict)

    return checks


# ---------------------------------------------------------------------------
# Manifest
# ---------------------------------------------------------------------------


def write_manifest(obj: object, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(obj, D3aSummary):
        payload = {
            "schema_version": 2,
            "phase": "a",
            "mode": obj.mode,
            "note": "D3a is REPORT ONLY; no mutation path exists.",
            "db_path": obj.db_path,
            "generated_at": obj.generated_at,
            "totals": obj.totals,
            "relink_counts": obj.relink_counts,
            "collision_groups_count": len(obj.collision_groups),
            "collision_groups_sample": obj.collision_groups[:20],
            "groups_count": len(obj.groups),
            "groups_sample": [asdict(g) for g in obj.groups[:10]],
        }
    elif isinstance(obj, D3bSummary):
        payload = {
            "schema_version": 2,
            "phase": "b",
            "db_path": obj.db_path,
            "mode": obj.mode,
            "generated_at": obj.generated_at,
            "totals": obj.totals,
            "pre_counts": obj.pre_counts,
            "post_counts": obj.post_counts,
            "downgraded_count": obj.downgraded_count,
            "ledger_inserted": obj.ledger_inserted,
            "candidates_count": len(obj.candidates),
            "candidates_sample": [asdict(c) for c in obj.candidates[:10]],
        }
    else:
        payload = obj  # type: ignore[assignment]
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False, default=str), encoding="utf-8")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=((__doc__ or "").splitlines() or [""])[0])
    ap.add_argument("--db", default=str(DEFAULT_DB))
    ap.add_argument("--phase", choices=("a", "b"), required=True,
                    help="a=D3a collision REPORT (read-only, no apply); b=D3b metadata downgrade")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--apply", action="store_true",
                    help="D3b only. D3a has no apply path; --phase a --apply hard-fails.")
    ap.add_argument("--verify-only", action="store_true")
    ap.add_argument("--manifest", default=None)
    return ap.parse_args()


def open_db(db_path: str, readonly: bool) -> sqlite3.Connection:
    if readonly:
        uri = "file:" + db_path.replace("\\", "/") + "?mode=ro"
        return sqlite3.connect(uri, uri=True)
    return sqlite3.connect(db_path)


def main() -> int:
    args = parse_args()
    if args.apply and args.dry_run:
        print("ERROR: --apply and --dry-run are mutually exclusive")
        return 1
    if args.phase == "a" and args.apply:
        print(
            "ERROR: --phase a --apply is NOT SUPPORTED. "
            "D3a is a detection/regression artifact only; same-raw_turn_id "
            "duplicates are a feature, not a defect. Use --phase a --dry-run "
            "or --phase a --verify-only."
        )
        return 2

    # Phase a is always read-only; phase b is read-only unless --apply.
    readonly = not args.apply

    conn = open_db(args.db, readonly=readonly)
    try:
        if args.verify_only:
            if args.phase == "b":
                # Probe-only migration check on a readonly connection. Reports
                # missing columns via the verify output but NEVER issues DDL.
                # On a writable connection (--apply already ran migration), we
                # could auto-heal; for safety in --verify-only mode we do not.
                ensure_d3b_ledger_schema(conn, apply_if_missing=False)
                checks = verify_d3b(conn, strict=False)
            else:
                checks = verify_d3a(conn)
            print(json.dumps(checks, indent=2, ensure_ascii=False))
            # Nonzero exit when the phase-b verifier reports a hard failure.
            # PASS and PASS_WITH_LEGACY_UNVERIFIABLE both exit 0; FAIL exits 1.
            if args.phase == "b":
                verdict = checks.get("overall_verdict", "FAIL")
                return 0 if verdict in ("PASS", "PASS_WITH_LEGACY_UNVERIFIABLE") else 1
            return 0

        if args.phase == "a":
            manifest_path = Path(args.manifest) if args.manifest else (
                ARCHIVE_DIR / "d3a_report_manifest.json"
            )
            summary = run_d3a(conn, str(args.db), apply=False)
            write_manifest(summary, manifest_path)
            print(f"[clm_d3_dedup_meta] phase=a mode={summary.mode} (READ-ONLY)")
            print(f"  db={summary.db_path}")
            print(f"  manifest={manifest_path}")
            for k, v in summary.totals.items():
                print(f"  {k}={v}")
            for k, v in summary.relink_counts.items():
                print(f"  fk_ref[{k}]={v}")
            return 0

        # phase b
        manifest_path = Path(args.manifest) if args.manifest else (
            ARCHIVE_DIR / ("d3b_apply_manifest.json" if args.apply else "d3b_dryrun_manifest.json")
        )
        summary = run_d3b(conn, str(args.db), apply=args.apply)
        if args.apply:
            conn.commit()
        write_manifest(summary, manifest_path)
        print(f"[clm_d3_dedup_meta] phase=b mode={summary.mode}")
        print(f"  db={summary.db_path}")
        print(f"  manifest={manifest_path}")
        for k, v in summary.totals.items():
            print(f"  {k}={v}")
        print("  pre_counts:")
        for k, v in sorted(summary.pre_counts.items()):
            print(f"    {k}={v}")
        if summary.mode == "apply":
            print(f"  downgraded={summary.downgraded_count}")
            print(f"  ledger_inserted={summary.ledger_inserted}")
            print("  post_counts:")
            for k, v in sorted(summary.post_counts.items()):
                print(f"    {k}={v}")
            print("\n=== POST-APPLY D3b INVARIANTS ===")
            checks = verify_d3b(conn)
            for k, v in checks.items():
                if k == "protected_fields_mismatches_sample":
                    continue
                print(f"  {k}: {v}")
            # Idempotency-safe verdict: either this run downgraded N rows and
            # ledger/verify_source match that N, or this run downgraded 0 rows
            # (rerun) and ledger/verify_source still agree with each other.
            # Protected-field mismatches are a HARD failure regardless. The
            # version-aware verifier's ``overall_verdict`` already encodes the
            # candidates/mismatch gates; we additionally preserve the legacy
            # ledger-vs-preserved equality check for backward compatibility
            # with the pre-fix CLI's success criteria. Legacy rows (pre-migration
            # snapshots) do NOT block PASS here — apply writes fresh snapshots
            # for every row it touches, so any row it owns is verifiable.
            ok = (
                checks["overall_verdict"] in ("PASS", "PASS_WITH_LEGACY_UNVERIFIABLE")
                and checks["candidates_remaining"] == 0
                and checks["ledger_rows"] == checks["verify_source_preserved"]
                and checks["ledger_rows"] >= summary.downgraded_count
                and checks["future_mismatch_count"] == 0
            )
            print(f"\n  D3b INVARIANTS: {'PASS' if ok else 'FAIL'} ({checks['overall_verdict']})")
            if checks["future_mismatch_count"]:
                print("  protected_fields_mismatches_sample:")
                for m in checks["protected_fields_mismatches_sample"]:
                    print(f"    {m}")
            return 0 if ok else 1
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
