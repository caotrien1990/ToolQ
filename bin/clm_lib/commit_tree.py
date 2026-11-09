"""Commit-tree pin mechanisms for ToolQ Pha 1 (package 2, inert).

Implements the pin lifecycle (propose / cancel / promote), the shadow
attach-line operation, the merge-relabel law, orphan-quarantine cleanup,
the two-layer runs count and the per-root stop flag described by
EXEC_SPEC2 / PLAN Q1-Q2-Q5-Q8 / TRACE-T2 step (7)-(8).

COLUMN REALITY (verified against bin/clm_lib/schema.py DDL, which wins
over the plan/spec prose wherever the names drifted):
  ingest_pins(root, pin_commit, state, created_at, zone, proposed_by,
              approved_by, pinned_at, approved_at, promoted_at,
              prev_hash, PRIMARY KEY(root, pin_commit))
  ingest_pin_batches(batch_id PRIMARY KEY, root, pin_commit, kind,
              created_at, parent_batch_id, note, started_at, ended_at,
              row_count, raw_id_lo, raw_id_hi, shadow_raw_id_lo,
              shadow_raw_id_hi, attached_count, converted_count,
              retired_count, adopted_count, quarantine_cleared_count,
              phase, discharged_at)
  zone_index(id, raw_turn_id, zone, subzone, ingested_at, batch_id,
              retired_by_batch, deleted_at) + partial unique index on
              live lines (raw_turn_id, zone, COALESCE(subzone, ''))
              WHERE deleted_at IS NULL.
The public parameter names below keep the spec wording (root_path,
commit_hash); they map onto the real columns (root, pin_commit).

Conventions:
  * Every function takes an open sqlite3.Connection and NEVER commits;
    the caller owns the outer transaction. Functions that must be
    atomic on their own (propose, cancel, promote) bracket their work
    in a SAVEPOINT so a failure rolls back only their own writes.
  * "Live" always means the zone_index line has deleted_at IS NULL
    (the Q5 counting unit is the line, not the raw_turn).
"""
from __future__ import annotations

import sqlite3
import uuid

CANDIDATE_SUFFIX = "+pin-candidate"
QUARANTINE_SUFFIX = "+quarantine"
LEGACY_SUFFIX = "+legacy"
RUNS_PATH_MARKER = "\\qsleep\\runs\\"


# ---------------------------------------------------------------- helpers

def _row_dict(cur: sqlite3.Cursor, row) -> dict | None:
    if row is None:
        return None
    if isinstance(row, sqlite3.Row):
        return dict(row)
    cols = [str(d[0]) for d in cur.description]
    return dict(zip(cols, row))


def _live_line(conn: sqlite3.Connection, raw_turn_id: int, zone, subzone):
    """The live zone_index line for (raw_turn_id, zone, subzone), or None.

    Subzone matching is NULL-safe in the same sense as the partial
    unique index: NULL and '' are one key (COALESCE form).
    """
    cur = conn.execute(
        "SELECT id, batch_id FROM zone_index WHERE raw_turn_id=? AND zone IS ? "
        "AND COALESCE(subzone, '')=COALESCE(?, '') AND deleted_at IS NULL "
        "ORDER BY id LIMIT 1",
        (raw_turn_id, zone, subzone),
    )
    row = cur.fetchone()
    if row is None:
        return None
    return {"id": int(row[0]), "batch_id": row[1]}


def _is_alpha(from_subzone, to_subzone) -> bool:
    """True for the candidate -> main conversion of TRACE-T2 step (7)(a)."""
    if not from_subzone or not from_subzone.endswith(CANDIDATE_SUFFIX):
        return False
    return to_subzone == from_subzone[: -len(CANDIDATE_SUFFIX)]


def _rel_to_root(source_path: str, root_path: str) -> str:
    """source_path made root-relative with '/' separators (Q5 matching)."""
    src = str(source_path).replace("\\", "/")
    root = str(root_path).replace("\\", "/").rstrip("/")
    if src.lower().startswith(root.lower() + "/"):
        return src[len(root) + 1:]
    return src


def _prefix_matches(rel_path: str, prefix: str) -> bool:
    """Segment-prefix match (PLAN Q5): 'qsleep/staging/' matches
    'qsleep/staging/x' but NOT 'qsleep/staging-old/x'. No globbing."""
    rel = str(rel_path).replace("\\", "/").lstrip("/")
    pre = str(prefix).replace("\\", "/").lstrip("/")
    if not pre:
        return False
    if not pre.endswith("/"):
        pre += "/"
    return rel.startswith(pre) or rel.rstrip("/") == pre.rstrip("/")


# ------------------------------------------------------------- pin lifecycle

def propose_pin(conn: sqlite3.Connection, root_path: str, commit_hash: str,
                zone, proposed_by, now: str) -> str:
    """Propose a new pin as 'shadow' and open its batch ledger row.

    INSERTs one ingest_pins row (state='shadow', pinned_at=now,
    prev_hash = pin_commit of the root's current active pin or None)
    and one ingest_pin_batches row (kind='shadow', phase='shadow',
    started_at=now, every count 0). Returns the generated batch_id.

    A duplicate (root, commit_hash) proposal raises
    sqlite3.IntegrityError from the ingest_pins PRIMARY KEY -- an
    explicit error, never an overwrite (EXEC_SPEC2 section 1).
    """
    active = conn.execute(
        "SELECT pin_commit FROM ingest_pins WHERE root=? AND state='active' "
        "ORDER BY pinned_at DESC, pin_commit LIMIT 1",
        (root_path,),
    ).fetchone()
    prev_hash = active[0] if active else None
    batch_id = f"pin-{str(commit_hash)[:12]}-{uuid.uuid4().hex[:12]}"
    conn.execute("SAVEPOINT commit_tree_propose_pin")
    try:
        conn.execute(
            "INSERT INTO ingest_pins(root, pin_commit, state, created_at, zone, "
            "proposed_by, pinned_at, prev_hash) VALUES(?,?,'shadow',?,?,?,?,?)",
            (root_path, commit_hash, now, zone, proposed_by, now, prev_hash),
        )
        conn.execute(
            "INSERT INTO ingest_pin_batches(batch_id, root, pin_commit, kind, "
            "created_at, started_at, phase, row_count, attached_count, "
            "converted_count, retired_count, adopted_count, "
            "quarantine_cleared_count) VALUES(?,?,?,'shadow',?,?,'shadow',0,0,0,0,0,0)",
            (batch_id, root_path, commit_hash, now, now),
        )
        conn.execute("RELEASE SAVEPOINT commit_tree_propose_pin")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT commit_tree_propose_pin")
        conn.execute("RELEASE SAVEPOINT commit_tree_propose_pin")
        raise
    return batch_id


def cancel_shadow(conn: sqlite3.Connection, root_path: str, commit_hash: str,
                  now: str, reason) -> str | None:
    """Cancel a shadow pin: pin -> 'retired', its batch -> phase='retired'.

    The cancellation reason is written to the batch ledger's `note`
    column -- the only free-text note column on ingest_pin_batches in
    the real DDL (appended after any existing note). Sets ended_at=now.
    Returns the retired batch_id, or None when the pin had no ledger
    row. Raises ValueError when no shadow pin exists for the pair.
    """
    pin = conn.execute(
        "SELECT state FROM ingest_pins WHERE root=? AND pin_commit=?",
        (root_path, commit_hash),
    ).fetchone()
    if pin is None or pin[0] != "shadow":
        raise ValueError(
            f"cancel_shadow: no shadow pin for root={root_path!r} commit={commit_hash!r}")
    batch = conn.execute(
        "SELECT batch_id, note FROM ingest_pin_batches WHERE root=? AND pin_commit=? "
        "AND phase='shadow' ORDER BY created_at DESC, rowid DESC LIMIT 1",
        (root_path, commit_hash),
    ).fetchone()
    conn.execute("SAVEPOINT commit_tree_cancel_shadow")
    try:
        conn.execute(
            "UPDATE ingest_pins SET state='retired' WHERE root=? AND pin_commit=?",
            (root_path, commit_hash),
        )
        batch_id = None
        if batch is not None:
            batch_id = batch[0]
            note = batch[1]
            if reason:
                note = f"{note} | {reason}" if note else str(reason)
            conn.execute(
                "UPDATE ingest_pin_batches SET phase='retired', ended_at=?, note=? "
                "WHERE batch_id=?",
                (now, note, batch_id),
            )
        conn.execute("RELEASE SAVEPOINT commit_tree_cancel_shadow")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT commit_tree_cancel_shadow")
        conn.execute("RELEASE SAVEPOINT commit_tree_cancel_shadow")
        raise
    return batch_id


def promote(conn: sqlite3.Connection, root_path: str, commit_hash: str,
            now: str, exclusions=None) -> dict:
    """Promote a shadow pin to active in ONE transaction (TRACE-T2 (7)).

    (a) alpha relabel: every live '+pin-candidate' line carrying the
        shadow batch's batch_id is merged into the main subzone via
        merge_relabel (attach-merge lines are soft-deleted in place,
        lines on candidate-only rows are relabelled in place);
        converted_count counts BOTH outcomes.
    (b) beta retire, POLICY PRONG ONLY in this package: when
        `exclusions` (an iterable of root-relative segment prefixes,
        the ingest_pin_exclusions semantics of PLAN Q5) is given, live
        main lines and live '+legacy' lines whose source_path falls
        under a prefix are soft-deleted with retired_by_batch set to
        this batch. Prongs 1 (path absent from the new ls-tree) and 2
        (digest differs from the new pin's blob) need the ls-tree and
        blob digests, which are NOT inputs of this signature, so they
        are not computed here; with exclusions=None retired_count is 0
        (EXEC_SPEC2 section 1).
    (c) pin flip: shadow -> 'active' (promoted_at=now), the previous
        active pin -> 'retired'; the batch row is UPDATEd to
        phase='promoted' with converted_count / retired_count.
        ended_at stays empty -- closing the promote window is step (8),
        a later UPDATE by the caller's gate flow.

    Any failure rolls the whole transaction back to the pre-promote
    state. Returns {"batch_id", "converted_count", "retired_count",
    "prev_hash"}.
    """
    pin_cur = conn.execute(
        "SELECT state, zone, prev_hash FROM ingest_pins WHERE root=? AND pin_commit=?",
        (root_path, commit_hash),
    )
    pin = pin_cur.fetchone()
    if pin is None or pin[0] != "shadow":
        raise ValueError(
            f"promote: no shadow pin for root={root_path!r} commit={commit_hash!r}")
    zone = pin[1]
    batch = conn.execute(
        "SELECT batch_id FROM ingest_pin_batches WHERE root=? AND pin_commit=? "
        "AND phase='shadow' ORDER BY created_at DESC, rowid DESC LIMIT 1",
        (root_path, commit_hash),
    ).fetchone()
    if batch is None:
        raise ValueError(
            f"promote: no shadow batch ledger row for root={root_path!r} commit={commit_hash!r}")
    batch_id = batch[0]

    conn.execute("SAVEPOINT commit_tree_promote")
    try:
        # (a) candidate -> main for every live candidate line of this batch.
        cand = conn.execute(
            "SELECT DISTINCT raw_turn_id, zone, subzone FROM zone_index "
            "WHERE batch_id=? AND deleted_at IS NULL AND subzone LIKE '%+pin-candidate' "
            "ORDER BY raw_turn_id, zone, subzone",
            (batch_id,),
        ).fetchall()
        converted = 0
        for raw_turn_id, line_zone, from_subzone in cand:
            to_subzone = from_subzone[: -len(CANDIDATE_SUFFIX)]
            outcome = merge_relabel(conn, int(raw_turn_id), line_zone,
                                    from_subzone, to_subzone, batch_id, now)
            if outcome in ("merged", "relabeled"):
                converted += 1

        # (b) policy-prong retire (only prong computable from the inputs).
        retired = 0
        if exclusions:
            prefixes = [str(p) for p in exclusions if str(p)]
            if prefixes:
                line_rows = conn.execute(
                    "SELECT z.id, z.subzone, r.source_path FROM zone_index z "
                    "JOIN raw_turns r ON r.id = z.raw_turn_id "
                    "WHERE z.deleted_at IS NULL AND (? IS NULL OR z.zone = ?) "
                    "AND (z.subzone IS NULL OR z.subzone NOT LIKE '%+pin-candidate') "
                    "AND (z.subzone IS NULL OR z.subzone NOT LIKE '%+draft') "
                    "AND (z.subzone IS NULL OR z.subzone NOT LIKE '%+quarantine')",
                    (zone, zone),
                ).fetchall()
                root_norm = str(root_path).replace("\\", "/").rstrip("/").lower()
                for line_id, subzone, source_path in line_rows:
                    src_norm = str(source_path).replace("\\", "/").lower()
                    if not src_norm.startswith(root_norm + "/"):
                        continue  # not this root's row: beta never touches it
                    is_main = subzone is None or "+" not in str(subzone)
                    is_legacy = bool(subzone) and str(subzone).endswith(LEGACY_SUFFIX)
                    if not (is_main or is_legacy):
                        continue
                    rel = _rel_to_root(str(source_path), root_path)
                    if any(_prefix_matches(rel, p) for p in prefixes):
                        cur = conn.execute(
                            "UPDATE zone_index SET deleted_at=?, retired_by_batch=? "
                            "WHERE id=? AND deleted_at IS NULL",
                            (now, batch_id, int(line_id)),
                        )
                        retired += int(cur.rowcount)

        # (c) flip the pins and stamp the ledger.
        old_active = conn.execute(
            "SELECT pin_commit FROM ingest_pins WHERE root=? AND state='active'",
            (root_path,),
        ).fetchall()
        conn.execute(
            "UPDATE ingest_pins SET state='retired' WHERE root=? AND state='active'",
            (root_path,),
        )
        conn.execute(
            "UPDATE ingest_pins SET state='active', promoted_at=? "
            "WHERE root=? AND pin_commit=?",
            (now, root_path, commit_hash),
        )
        conn.execute(
            "UPDATE ingest_pin_batches SET phase='promoted', converted_count=?, "
            "retired_count=? WHERE batch_id=?",
            (converted, retired, batch_id),
        )
        conn.execute("RELEASE SAVEPOINT commit_tree_promote")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT commit_tree_promote")
        conn.execute("RELEASE SAVEPOINT commit_tree_promote")
        raise
    return {
        "batch_id": batch_id,
        "converted_count": converted,
        "retired_count": retired,
        "prev_hash": old_active[0][0] if old_active else None,
    }


def active_pin(conn: sqlite3.Connection, root_path: str) -> dict | None:
    """The root's active ingest_pins row as a dict, or None.

    This is the only pin row the watcher may consult (TRACE-T5).
    """
    cur = conn.execute(
        "SELECT * FROM ingest_pins WHERE root=? AND state='active' "
        "ORDER BY promoted_at DESC, pinned_at DESC LIMIT 1",
        (root_path,),
    )
    return _row_dict(cur, cur.fetchone())


# ------------------------------------------------------------- attach lines

def find_row_by_path_digest(conn: sqlite3.Connection, source_path: str,
                            content_digest: str) -> int | None:
    """Find the live file raw_turn for (source_path, content digest).

    Looks on the raw_turns rows THEMSELVES (PLAN Q1 locus ruling --
    never via get_db_file_state / the shared (path, zone) state cell).
    The per-row content digest stored on raw_turns is `prompt_sha256`
    (sha256 of the row's own chunk text, written by ingest_file); the
    lookup also accepts `content_hash` (the row identity hash) so a
    caller holding either stored digest resolves the same row. The
    file-level digest _content_digest(whole file) is NOT stored on any
    row and therefore cannot be looked up here -- callers pass the
    digest of the chunk/row they mean. Path matching uses COLLATE
    NOCASE, the watcher's own precedent for source_path identity.
    Returns the raw_turn id or None.
    """
    row = conn.execute(
        "SELECT id FROM raw_turns WHERE source_path=? COLLATE NOCASE "
        "AND (prompt_sha256=? OR content_hash=?) "
        "AND deleted_at IS NULL AND source_type='file' "
        "ORDER BY turn_index, id LIMIT 1",
        (source_path, content_digest, content_digest),
    ).fetchone()
    return int(row[0]) if row else None


def attach_line(conn: sqlite3.Connection, raw_turn_id: int, zone, subzone,
                batch_id, ingested_at: str) -> str:
    """Attach one track line to a raw_turn, idempotent within a batch.

    Returns 'attached' (new physical line INSERTed), 'adopted' (a live
    orphan line from an earlier batch had its batch_id updated to the
    current batch) or 'no-op' (this batch's live line already exists).
    A soft-deleted line never blocks the key: the partial unique index
    covers live lines only, so a fresh physical line is inserted.
    """
    live = _live_line(conn, raw_turn_id, zone, subzone)
    if live is not None:
        if live["batch_id"] == batch_id:
            return "no-op"
        conn.execute(
            "UPDATE zone_index SET batch_id=? WHERE id=?",
            (batch_id, live["id"]),
        )
        return "adopted"
    conn.execute(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at, batch_id) "
        "VALUES(?,?,?,?,?)",
        (raw_turn_id, zone, subzone, ingested_at, batch_id),
    )
    return "attached"


# ------------------------------------------------------------- merge law

def merge_relabel(conn: sqlite3.Connection, raw_turn_id: int, zone,
                  from_subzone, to_subzone, batch_id, now: str) -> str:
    """The one merge law for every subzone relabel (PLAN Q1, v7).

    If the raw_turn already has a live line with the target subzone,
    the SOURCE line is soft-deleted in place (deleted_at=now, its
    batch_id / retired_by_batch marks kept untouched as history) and
    the target line stays live:
      * alpha (candidate -> main, CWC-1 exception): the existing main
        line KEEPS its own batch_id -- it is not restamped.
      * beta (-> '+quarantine' or -> '+legacy'): the existing target
        line IS restamped to the current batch_id (the current batch
        becomes its batch of origin and restarts its disposition
        clock).
    Returns 'merged'.

    If no live target line exists, the source line itself is
    relabelled (subzone updated in place): for beta its batch_id is
    restamped to the current batch; for alpha it KEEPS its own
    batch_id (the candidate line becomes the main line carrying the
    shadow batch's mark, per PLAN:37 as read in EXEC_SPEC2 section 3).
    Returns 'relabeled'.

    If the raw_turn has no live source line, returns 'missing' and
    changes nothing.
    """
    source = _live_line(conn, raw_turn_id, zone, from_subzone)
    if source is None:
        return "missing"
    alpha = _is_alpha(from_subzone, to_subzone)
    beta = bool(to_subzone) and (str(to_subzone).endswith(QUARANTINE_SUFFIX)
                                 or str(to_subzone).endswith(LEGACY_SUFFIX))
    target = _live_line(conn, raw_turn_id, zone, to_subzone)
    if target is not None and target["id"] != source["id"]:
        conn.execute(
            "UPDATE zone_index SET deleted_at=? WHERE id=?",
            (now, source["id"]),
        )
        if beta and not alpha:
            conn.execute(
                "UPDATE zone_index SET batch_id=? WHERE id=?",
                (batch_id, target["id"]),
            )
        return "merged"
    if beta and not alpha:
        conn.execute(
            "UPDATE zone_index SET subzone=?, batch_id=? WHERE id=?",
            (to_subzone, batch_id, source["id"]),
        )
    else:
        conn.execute(
            "UPDATE zone_index SET subzone=? WHERE id=?",
            (to_subzone, source["id"]),
        )
    return "relabeled"


def clear_orphan_quarantine(conn: sqlite3.Connection, raw_turn_id: int,
                            batch_id, now: str) -> int:
    """Disposition (ii): clear orphan '+quarantine' lines after a PASS.

    When the raw_turn has a live MAIN line (base subzone, no '+' track
    suffix) and still holds live '+quarantine' lines, those quarantine
    lines are soft-deleted in place (their batch marks kept as
    history). `batch_id` is the closing batch the caller records the
    returned count against (quarantine_cleared_count); it is NOT
    written onto the cleared lines. Returns the number cleared (0 when
    the raw_turn has no live main line or no live quarantine line).
    """
    lines = conn.execute(
        "SELECT id, subzone FROM zone_index WHERE raw_turn_id=? AND deleted_at IS NULL",
        (raw_turn_id,),
    ).fetchall()
    has_main = any(
        subzone is None or "+" not in str(subzone) for _id, subzone in lines)
    if not has_main:
        return 0
    cleared = 0
    for line_id, subzone in lines:
        if subzone and str(subzone).endswith(QUARANTINE_SUFFIX):
            cur = conn.execute(
                "UPDATE zone_index SET deleted_at=? WHERE id=? AND deleted_at IS NULL",
                (now, int(line_id)),
            )
            cleared += int(cur.rowcount)
    return cleared


# ------------------------------------------------------------- runs count

def count_runs_layers(conn: sqlite3.Connection) -> tuple[int, int]:
    """Two-layer runs count (PLAN:125-126, TRACE-T4 protection).

    Raw layer: LIVE raw_turns (deleted_at IS NULL on the row) whose
    source_path contains the literal '\\qsleep\\runs\\' (matched with
    instr(), not LIKE, so path characters can never act as wildcards).
    Points layer: LIVE distilled_points (their own deleted_at IS NULL)
    joined via raw_turn_id to those same live runs raw_turns. Both
    layers count the live corpus only, so the pair is comparable
    before/after any promote as long as this one function is used.
    """
    raw_count = int(conn.execute(
        "SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NULL "
        "AND instr(source_path, ?) > 0",
        (RUNS_PATH_MARKER,),
    ).fetchone()[0])
    points_count = int(conn.execute(
        "SELECT COUNT(*) FROM distilled_points dp "
        "JOIN raw_turns r ON r.id = dp.raw_turn_id "
        "WHERE dp.deleted_at IS NULL AND r.deleted_at IS NULL "
        "AND instr(r.source_path, ?) > 0",
        (RUNS_PATH_MARKER,),
    ).fetchone()[0])
    return (raw_count, points_count)


# ------------------------------------------------------------- root stop

def is_root_stopped(conn: sqlite3.Connection, root_path: str) -> bool:
    """True when the root's stop flag is set (promote window, Q8).

    Fail-closed with one narrow fail-open exception (F-2 fix, G3b pkg2):
    a missing ingest_root_stop table (a DB that has not run the
    2026110902 migration yet, or a read-only dry-run against such a DB)
    means NOT stopped, so the watcher never breaks on an old DB. Every
    other query error (missing column, locked DB, I/O, ...) is RAISED
    to the caller instead of being swallowed: the caller (watcher
    guard) treats a raised error as stopped and logs it, so a broken
    stop-flag read can never silently reopen the promote window.
    A missing row also means NOT stopped.
    """
    try:
        row = conn.execute(
            "SELECT stopped FROM ingest_root_stop WHERE root_path=?",
            (root_path,),
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc):
            return False
        raise
    return bool(row and row[0])


def set_root_stop(conn: sqlite3.Connection, root_path: str, stopped,
                  reason, now: str) -> None:
    """Set or clear the per-root stop flag (upsert on root_path).

    Ensures the table exists first (same idempotent CREATE the schema
    migration uses), so the flag can be set even on a connection that
    has not run ensure_schema yet. The caller owns the commit.
    """
    conn.execute(
        "CREATE TABLE IF NOT EXISTS ingest_root_stop("
        "root_path TEXT PRIMARY KEY, stopped INTEGER, reason TEXT, updated_at TEXT)")
    conn.execute(
        "INSERT INTO ingest_root_stop(root_path, stopped, reason, updated_at) "
        "VALUES(?,?,?,?) ON CONFLICT(root_path) DO UPDATE SET "
        "stopped=excluded.stopped, reason=excluded.reason, "
        "updated_at=excluded.updated_at",
        (root_path, 1 if stopped else 0, reason, now),
    )
