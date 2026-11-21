"""Canonical SQLite schema and lineage-deletion primitives for ToolQ."""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from typing import Iterable

# Commit-tree Pha 1 (2026-11-09): bump 2026101901 -> 2026110901 - them bang
# ingest_pins / ingest_pin_batches / ingest_pin_exclusions va rebuild
# zone_index sang khoa thay the (id) + batch_id/retired_by_batch/deleted_at
# o tang dong + partial unique index tren dong live. Xem
# migrate_commit_tree_schema() o cuoi file: buoc di tru chay tu ensure_schema,
# version-gated theo hinh bang zone_index hien tai va idempotent.
# Commit-tree Pha 1 goi 2 (2026-11-09): bump 2026110901 -> 2026110902 - them
# bang ingest_root_stop (co dung-theo-root cho cua so promote Q8). Xem
# migrate_root_stop_schema(): CREATE TABLE IF NOT EXISTS idempotent, chay
# tu ensure_schema ngay sau migrate_commit_tree_schema.
# Fix-AAK 2026-08-23: bump tu 2026081102 -> them bang source_signature.
# BAT BUOC phai bump: clm_librarian_api._ensure_review_table() return SOM (khong
# chay ensure_schema) khi max(version) FROM schema_versions >= SCHEMA_VERSION,
# nen DDL moi se vo hinh voi duong API neu khong bump. Watcher tu goi
# ensure_schema() nen no van tu tao duoc, nhung de lech thi bang chi ton tai o
# mot nua he thong.
SCHEMA_VERSION = 2026111401

# CD-P0-A containment (2026-08-11): retrieval_class policy labels.
# Used by code_classifier.classify_retrieval_class() and by clm_librarian_distill
# when CODE_MEMORY_TAXONOMY_ENABLED=1. Pure constants — no behaviour change by
# themselves; retrieval-time filtering is gated separately on
# CODE_MEMORY_FILTER_ENABLED=1.
#
# B-04 fix (2026-08-11): the previous revision also introduced a parallel
# point_type taxonomy (POINT_TYPES, POINT_TYPE_TAXONOMY_VERSION,
# POINT_TYPE_LEGACY_DEFAULT, plus a distilled_points.point_subtype column).
# Only ONE of the two taxonomies was actually wired: insert_point() writes
# retrieval_class but never wrote point_subtype. Two authoritative taxonomy
# fields with only one writer is a contract drift hazard, so the unwired
# point_subtype / POINT_TYPES constants are REMOVED here (deferred, not
# redesigned). There is now exactly ONE authoritative taxonomy field —
# retrieval_class — and the additive-column invariant still holds.
RETRIEVAL_CLASSES = ("conversation", "code", "documentation", "mixed", "legacy")
RETRIEVAL_CLASS_LEGACY = "legacy"

# F4 (2026-09-23): the ONE answer to "may retrieval serve this point?".
# A rejected/quarantine verdict -- legacy verify_status or Qwen
# qwen_verify_status -- hides the point from retrieval and keeps it out of the
# vector index. RULE: every query that SELECTs a chunk or a vector for serving
# appends this clause at the producer, and a new retrieval channel owes it too.
# Each path used to carry its own copy and they drifted: the lexical read
# checked one column, the hash-vector read checked none, so 53 vectors of
# quarantined points were still served. The first F4 pass then missed three
# producers (sparse rows, schema-hint fast path, semantic cache load) because it
# fixed the paths it had listed instead of every serving SELECT of rag_chunks.
NON_SERVABLE_POINT_STATUSES = ("rejected", "quarantine")
SERVABLE_STATUS_COLUMNS = ("verify_status", "qwen_verify_status")


def servable_point_sql(point_columns: Iterable[str], alias: str = "dp") -> str:
    """` AND ...` clauses on distilled_points `alias` for the status columns this DB has."""
    present = set(point_columns)
    statuses = ", ".join(f"'{status}'" for status in NON_SERVABLE_POINT_STATUSES)
    return "".join(f" AND COALESCE({alias}.{column}, '') NOT IN ({statuses})"
                   for column in SERVABLE_STATUS_COLUMNS if column in present)


# P6 (2026-09-28): the ONE answer to "must this live point carry a live
# rag_chunk?" -- read by the distill producer (index_chunk), the backfill
# (clm_rag_chunks_reconcile) and the gauge (clm_distill_rag_coverage).
# Indexable = servable minus the low-confidence hold. RC-C (2026-09-03) made a
# fresh point an honest `pending` instead of `ok`, but the index gate still
# admitted `ok` only and nothing promotes pending -> ok, so 117681 servable
# points had no chunk (7d RAG coverage 0.49 %) while the gauge, counting `ok`
# only, reported 1.0.
INDEX_HELD_POINT_STATUSES = ("suspect",)


def point_is_indexable(verify_status: str | None, qwen_verify_status: str | None = None) -> bool:
    if verify_status in NON_SERVABLE_POINT_STATUSES or qwen_verify_status in NON_SERVABLE_POINT_STATUSES:
        return False
    return verify_status not in INDEX_HELD_POINT_STATUSES


def indexable_point_sql(point_columns: Iterable[str], alias: str = "dp") -> str:
    """SQL twin of `point_is_indexable`: `servable_point_sql` plus the hold."""
    present = set(point_columns)
    held = ", ".join(f"'{status}'" for status in INDEX_HELD_POINT_STATUSES)
    hold = f" AND COALESCE({alias}.verify_status, '') NOT IN ({held})" if "verify_status" in present else ""
    return servable_point_sql(present, alias) + hold

TABLE_SQL = """
CREATE TABLE IF NOT EXISTS schema_versions(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS model_registry(role TEXT PRIMARY KEY, model_id TEXT NOT NULL, model_version TEXT, dim INTEGER, build_time TEXT, recorded_at TEXT NOT NULL, notes TEXT);
CREATE TABLE IF NOT EXISTS file_state(path TEXT PRIMARY KEY, writer TEXT NOT NULL, size INTEGER NOT NULL, mtime_epoch REAL NOT NULL, line_count INTEGER NOT NULL, last_seen_at TEXT NOT NULL);
-- Fix-AAK 2026-08-23 (Bug 4): chu ky NGUON cua file phai decode qua vision.
-- Rieng bang, KHONG dung file_state: file_state co `path` la PRIMARY KEY don va
-- chu so huu duy nhat cua no la clm_librarian_capture.update_file_state() (ghi
-- qua ON CONFLICT(path) DO UPDATE). Dung chung PK do thi watcher va capture ghi
-- de len nhau. Day khoa (source_path, zone) va chi clm_folder_watcher ghi.
-- Ly do ton tai: vision decode KHONG tien dinh (do live: 1 PNG -> 102 row voi
-- 102 sha256 khac nhau), nen so digest van ban da giai ma khong bao gio hoi tu.
-- mtime+size la thu tien dinh duy nhat de biet nguon co that su doi hay khong.
-- text_digest chi de audit/doi chieu, KHONG dung de quyet dinh skip.
CREATE TABLE IF NOT EXISTS source_signature(source_path TEXT NOT NULL, zone TEXT NOT NULL DEFAULT '', size INTEGER NOT NULL, mtime_epoch REAL NOT NULL, text_digest TEXT, recorded_at TEXT NOT NULL, PRIMARY KEY(source_path, zone));
CREATE TABLE IF NOT EXISTS raw_turns(id INTEGER PRIMARY KEY AUTOINCREMENT, writer TEXT NOT NULL, session_id TEXT NOT NULL, project TEXT, source_path TEXT NOT NULL, source_line_start INTEGER NOT NULL DEFAULT 0, source_line_end INTEGER NOT NULL DEFAULT 0, source_user_id TEXT, source_assistant_id TEXT, turn_index INTEGER NOT NULL DEFAULT 0, user_timestamp TEXT, assistant_timestamp TEXT, user_prompt TEXT NOT NULL DEFAULT '', assistant_response TEXT NOT NULL DEFAULT '', prompt_sha256 TEXT NOT NULL DEFAULT '', response_sha256 TEXT NOT NULL DEFAULT '', content_hash TEXT NOT NULL UNIQUE, redacted INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'captured', created_at TEXT NOT NULL, zone TEXT DEFAULT 'Z3', source_type TEXT DEFAULT 'manual', deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT);
CREATE TABLE IF NOT EXISTS distilled_points(id INTEGER PRIMARY KEY AUTOINCREMENT, raw_turn_id INTEGER NOT NULL, subject TEXT NOT NULL DEFAULT '', subtopic TEXT, point TEXT NOT NULL, point_type TEXT NOT NULL DEFAULT 'candidate', confidence REAL NOT NULL DEFAULT 0.5, evidence_snippet TEXT, verify_status TEXT NOT NULL DEFAULT 'pending', rag_indexed INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, observation_count INTEGER NOT NULL DEFAULT 1, session_ids TEXT NOT NULL DEFAULT '[]', last_seen TEXT, tags TEXT NOT NULL DEFAULT '[]', aliases TEXT NOT NULL DEFAULT '[]', mood TEXT NOT NULL DEFAULT 'neutral', priority INTEGER NOT NULL DEFAULT 1, suggested_subjects TEXT, qwen_verify_status TEXT, vector_eligible INTEGER NOT NULL DEFAULT 0, verify_source TEXT, qwen_score REAL, qwen_scored_at TEXT, migration_batch_id TEXT, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT);
CREATE TABLE IF NOT EXISTS rag_chunks(id INTEGER PRIMARY KEY AUTOINCREMENT, point_id INTEGER NOT NULL, raw_turn_id INTEGER NOT NULL, writer TEXT NOT NULL DEFAULT '', session_id TEXT NOT NULL DEFAULT '', project TEXT, subject TEXT NOT NULL DEFAULT '', subtopic TEXT, chunk_text TEXT NOT NULL DEFAULT '', tags_json TEXT NOT NULL DEFAULT '[]', aliases_json TEXT NOT NULL DEFAULT '[]', source_path TEXT NOT NULL DEFAULT '', source_line_start INTEGER NOT NULL DEFAULT 0, source_line_end INTEGER NOT NULL DEFAULT 0, token_estimate INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT);
CREATE TABLE IF NOT EXISTS vector_chunks(id INTEGER PRIMARY KEY AUTOINCREMENT, chunk_id INTEGER NOT NULL, point_id INTEGER NOT NULL, raw_turn_id INTEGER NOT NULL, model TEXT NOT NULL, dim INTEGER NOT NULL, vector_blob BLOB NOT NULL, text_sha256 TEXT NOT NULL, mood TEXT NOT NULL DEFAULT 'neutral', priority INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT, UNIQUE(chunk_id));
CREATE TABLE IF NOT EXISTS vector_chunks_v2(id INTEGER PRIMARY KEY AUTOINCREMENT, chunk_id INTEGER NOT NULL, point_id INTEGER NOT NULL, raw_turn_id INTEGER NOT NULL, model TEXT NOT NULL, dim INTEGER NOT NULL, vector_blob BLOB NOT NULL, text_sha256 TEXT NOT NULL, mood TEXT NOT NULL DEFAULT 'neutral', priority INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT, UNIQUE(chunk_id, model));
CREATE TABLE IF NOT EXISTS vector_chunks_semantic(id INTEGER PRIMARY KEY AUTOINCREMENT, chunk_id INTEGER NOT NULL, point_id INTEGER, embedding BLOB, dim INTEGER NOT NULL DEFAULT 0, model_version TEXT, model TEXT, vector_blob BLOB, created_at TEXT NOT NULL, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT, UNIQUE(chunk_id, model_version));
CREATE TABLE IF NOT EXISTS memory_tags(id INTEGER PRIMARY KEY AUTOINCREMENT, point_id INTEGER NOT NULL, raw_turn_id INTEGER NOT NULL, tag TEXT NOT NULL, priority INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL, UNIQUE(point_id, tag));
CREATE TABLE IF NOT EXISTS zone_index(id INTEGER PRIMARY KEY, raw_turn_id INTEGER NOT NULL, zone TEXT NOT NULL, subzone TEXT, ingested_at TEXT NOT NULL, batch_id TEXT, retired_by_batch TEXT, deleted_at TEXT);
CREATE TABLE IF NOT EXISTS zones(name TEXT PRIMARY KEY, description TEXT, subzones_json TEXT NOT NULL DEFAULT '[]', auto_update INTEGER NOT NULL DEFAULT 0, rank INTEGER NOT NULL DEFAULT 9, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS watched_folders(path TEXT PRIMARY KEY, db_path TEXT NOT NULL, zone TEXT NOT NULL, subzone TEXT, recursive INTEGER NOT NULL DEFAULT 1, auto_delete_after_hours INTEGER, added_at TEXT NOT NULL, last_scanned_at TEXT);
CREATE TABLE IF NOT EXISTS rule_bridge_index(id INTEGER PRIMARY KEY AUTOINCREMENT, source_path TEXT NOT NULL UNIQUE, scope TEXT NOT NULL, sha256 TEXT NOT NULL, mtime_epoch REAL NOT NULL, size INTEGER NOT NULL, indexed_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS distill_runs(id INTEGER PRIMARY KEY AUTOINCREMENT, started_at TEXT NOT NULL, finished_at TEXT, raw_seen INTEGER NOT NULL DEFAULT 0, points_created INTEGER NOT NULL DEFAULT 0, chunks_indexed INTEGER NOT NULL DEFAULT 0, skipped INTEGER NOT NULL DEFAULT 0, mode TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS filter_events(id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE, action TEXT NOT NULL, actor TEXT, reason TEXT, query TEXT, match_json TEXT, affected_json TEXT, affected_count INTEGER DEFAULT 0, created_at TEXT NOT NULL, undone_at TEXT, undone_by TEXT);
CREATE TABLE IF NOT EXISTS review_queue(queue_id TEXT PRIMARY KEY, candidate_type TEXT, target_id INTEGER, payload_json TEXT, source_refs_json TEXT, status TEXT NOT NULL DEFAULT 'pending', ingested_at TEXT, decided_at TEXT, decided_by TEXT, applied_point_id INTEGER);
CREATE TABLE IF NOT EXISTS retrieval_log(id INTEGER PRIMARY KEY AUTOINCREMENT, point_id INTEGER NOT NULL, query TEXT NOT NULL DEFAULT '', rank INTEGER NOT NULL DEFAULT 0, used INTEGER NOT NULL DEFAULT 0, ts TEXT NOT NULL);
"""

INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_raw_turns_writer_session ON raw_turns(writer, session_id);
CREATE INDEX IF NOT EXISTS idx_raw_turns_status ON raw_turns(status);
CREATE INDEX IF NOT EXISTS idx_raw_file_live_source ON raw_turns(source_path, zone, turn_index, id)
    WHERE source_type='file' AND deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_raw_file_live_nocase ON raw_turns(source_path COLLATE NOCASE, COALESCE(zone,''), turn_index, id)
    WHERE source_type='file' AND deleted_at IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_distilled_points_unique ON distilled_points(raw_turn_id, point);
CREATE INDEX IF NOT EXISTS idx_rag_chunks_subject ON rag_chunks(subject);
CREATE INDEX IF NOT EXISTS idx_rag_chunks_project ON rag_chunks(project);
CREATE INDEX IF NOT EXISTS idx_rag_chunks_point_id ON rag_chunks(point_id);
CREATE INDEX IF NOT EXISTS idx_vector_chunks_model ON vector_chunks(model);
CREATE INDEX IF NOT EXISTS idx_vector_chunks_v2_model ON vector_chunks_v2(model);
CREATE INDEX IF NOT EXISTS idx_vcs_chunk_model ON vector_chunks_semantic(chunk_id, model_version);
CREATE INDEX IF NOT EXISTS idx_vcs_live_model ON vector_chunks_semantic(model_version) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_zone_index_raw ON zone_index(raw_turn_id);
CREATE INDEX IF NOT EXISTS idx_zone_index_zone_subzone ON zone_index(zone, subzone);
CREATE INDEX IF NOT EXISTS idx_zone_index_subzone ON zone_index(subzone);
CREATE UNIQUE INDEX IF NOT EXISTS idx_zone_index_live_unique ON zone_index(raw_turn_id, zone, COALESCE(subzone, '')) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_zone_index_batch ON zone_index(batch_id);
CREATE INDEX IF NOT EXISTS idx_ingest_pins_root_state ON ingest_pins(root, state);
CREATE INDEX IF NOT EXISTS idx_ingest_pin_batches_root ON ingest_pin_batches(root, pin_commit, created_at);
CREATE INDEX IF NOT EXISTS idx_ingest_pin_exclusions_root ON ingest_pin_exclusions(root, pin_commit);
CREATE INDEX IF NOT EXISTS idx_watched_folders_zone ON watched_folders(zone);
CREATE INDEX IF NOT EXISTS idx_rule_bridge_scope ON rule_bridge_index(scope);
CREATE INDEX IF NOT EXISTS idx_filter_events_action ON filter_events(action);
CREATE INDEX IF NOT EXISTS idx_filter_events_created ON filter_events(created_at);
"""

COLUMNS = {
    "raw_turns": {
        "writer": "TEXT NOT NULL DEFAULT 'codex'", "session_id": "TEXT NOT NULL DEFAULT ''",
        # SQLite needs a constant default to add a NOT NULL column to populated tables.
        # An empty path leaves pre-existing rows without an invented file association.
        "source_path": "TEXT NOT NULL DEFAULT ''", "turn_index": "INTEGER NOT NULL DEFAULT 0",
        "status": "TEXT NOT NULL DEFAULT 'captured'", "zone": "TEXT DEFAULT 'Z3'",
        "source_type": "TEXT DEFAULT 'manual'", "deleted_at": "TEXT", "deleted_by": "TEXT", "deleted_reason": "TEXT",
    },
    "distilled_points": {"point": "TEXT NOT NULL DEFAULT ''", "observation_count": "INTEGER NOT NULL DEFAULT 1", "session_ids": "TEXT NOT NULL DEFAULT '[]'", "last_seen": "TEXT", "tags": "TEXT NOT NULL DEFAULT '[]'", "aliases": "TEXT NOT NULL DEFAULT '[]'", "mood": "TEXT NOT NULL DEFAULT 'neutral'", "priority": "INTEGER NOT NULL DEFAULT 1", "suggested_subjects": "TEXT", "qwen_verify_status": "TEXT", "vector_eligible": "INTEGER NOT NULL DEFAULT 0", "verify_source": "TEXT", "qwen_score": "REAL", "qwen_scored_at": "TEXT", "migration_batch_id": "TEXT", "deleted_at": "TEXT", "deleted_by": "TEXT", "deleted_reason": "TEXT", "retrieval_hits": "INTEGER NOT NULL DEFAULT 0", "last_retrieved_at": "TEXT",
        # CD-P0-A containment (2026-08-11): additive retrieval_class policy
        # column. Defaults to the benign "legacy" sentinel so existing rows
        # and flags-off behaviour remain byte-identical to P1a. New writers
        # populate it ONLY when CODE_MEMORY_TAXONOMY_ENABLED=1; readers
        # filter ONLY when CODE_MEMORY_FILTER_ENABLED=1. Existing rows with
        # the 'legacy' sentinel are never re-written (no migration).
        # B-04 fix (2026-08-11): point_subtype is REMOVED — it was an unwired
        # parallel taxonomy with no writer, which risked contract drift.
        "retrieval_class": "TEXT NOT NULL DEFAULT 'legacy'",
        # CD-P2 containment (2026-08-11): additive JIT symbol-anchor columns.
        # ``anchor_symbol`` carries the graph qualified_name that owns the
        # point's source line (e.g. "mod.alpha"); ``anchor_provenance`` carries
        # a compact "<dto_version>|<index_tool>|<commit_or_mtime>" string
        # identifying which DTO produced the anchor. Both are NULLABLE with no
        # default — when CODE_MEMORY_GRAPH_ANCHOR=0 (default) they are simply
        # never populated, so flags-off rows stay byte-identical to P1a and
        # retrieval never consults them. No backfill / no migration of
        # existing rows: writers populate them only when the gate is ON.
        "anchor_symbol": "TEXT",
        "anchor_provenance": "TEXT",
    },
    "rag_chunks": {"point_id": "INTEGER", "writer": "TEXT NOT NULL DEFAULT ''", "session_id": "TEXT NOT NULL DEFAULT ''", "project": "TEXT", "subject": "TEXT NOT NULL DEFAULT ''", "subtopic": "TEXT", "chunk_text": "TEXT NOT NULL DEFAULT ''", "tags_json": "TEXT NOT NULL DEFAULT '[]'", "aliases_json": "TEXT NOT NULL DEFAULT '[]'", "source_path": "TEXT NOT NULL DEFAULT ''", "source_line_start": "INTEGER NOT NULL DEFAULT 0", "source_line_end": "INTEGER NOT NULL DEFAULT 0", "token_estimate": "INTEGER NOT NULL DEFAULT 0", "created_at": "TEXT", "deleted_at": "TEXT", "deleted_by": "TEXT", "deleted_reason": "TEXT"},
    "vector_chunks": {"chunk_id": "INTEGER", "model": "TEXT", "point_id": "INTEGER", "raw_turn_id": "INTEGER", "dim": "INTEGER", "vector_blob": "BLOB", "text_sha256": "TEXT", "mood": "TEXT NOT NULL DEFAULT 'neutral'", "priority": "INTEGER NOT NULL DEFAULT 1", "deleted_at": "TEXT", "deleted_by": "TEXT", "deleted_reason": "TEXT"},
    "vector_chunks_v2": {"chunk_id": "INTEGER", "model": "TEXT", "deleted_at": "TEXT", "deleted_by": "TEXT", "deleted_reason": "TEXT"},
    "vector_chunks_semantic": {"point_id": "INTEGER", "embedding": "BLOB", "dim": "INTEGER NOT NULL DEFAULT 0", "model_version": "TEXT", "model": "TEXT", "vector_blob": "BLOB", "deleted_at": "TEXT", "deleted_by": "TEXT", "deleted_reason": "TEXT"},
    "review_queue": {"cluster_id": "TEXT NOT NULL DEFAULT ''"},
    # P7a 2026-09-28: vi sao run ket thuc (NULL = xong sach; repr loi; hoac mo coi).
    "distill_runs": {"error": "TEXT"},
}
COMMIT_TREE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS ingest_pins(root TEXT NOT NULL, pin_commit TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'shadow', created_at TEXT NOT NULL, zone TEXT, proposed_by TEXT, approved_by TEXT, pinned_at TEXT, approved_at TEXT, promoted_at TEXT, prev_hash TEXT, PRIMARY KEY(root, pin_commit), CHECK(state IN ('active', 'shadow', 'retired')));
CREATE TABLE IF NOT EXISTS ingest_pin_batches(batch_id TEXT PRIMARY KEY, root TEXT NOT NULL, pin_commit TEXT, kind TEXT NOT NULL, created_at TEXT NOT NULL, parent_batch_id TEXT, note TEXT, started_at TEXT, ended_at TEXT, row_count INTEGER, raw_id_lo INTEGER, raw_id_hi INTEGER, shadow_raw_id_lo INTEGER, shadow_raw_id_hi INTEGER, attached_count INTEGER, converted_count INTEGER, retired_count INTEGER, adopted_count INTEGER, quarantine_cleared_count INTEGER, phase TEXT, discharged_at TEXT, CHECK(kind IN ('shadow', 'promote', 'rollback', 'retire')));
CREATE TABLE IF NOT EXISTS ingest_pin_exclusions(root TEXT NOT NULL, pin_commit TEXT NOT NULL, path_prefix TEXT NOT NULL, kind TEXT NOT NULL, created_at TEXT NOT NULL, reason TEXT, approved_by TEXT, PRIMARY KEY(root, pin_commit, path_prefix), CHECK(kind IN ('self-gen', 'staging-artifact', 'runtime-output', 'generated-log', 'other-approved')));
CREATE TABLE IF NOT EXISTS ingest_root_stop(root_path TEXT PRIMARY KEY, stopped INTEGER, reason TEXT, updated_at TEXT);
"""

# Commit-tree Pha 1 (2026-11-09): zone_index rebuild sang khoa thay the.
# Bang cu: PRIMARY KEY(raw_turn_id, zone), khong co batch_id /
# retired_by_batch / deleted_at o tang dong. Bang moi: id INTEGER PRIMARY
# KEY lam khoa thay the, giu nguyen 4 cot cu, them 3 cot dau vet dot.
# Partial unique index tren dong live nam o INDEX_SQL
# (idx_zone_index_live_unique, WHERE deleted_at IS NULL).
_ZONE_INDEX_NEW_COLUMNS = ("id", "raw_turn_id", "zone", "subzone", "ingested_at", "batch_id", "retired_by_batch", "deleted_at")


def _zone_index_needs_rebuild(conn: sqlite3.Connection) -> bool:
    exists = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='zone_index'"
    ).fetchone()
    if exists is None:
        return False
    cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(zone_index)")}
    return not set(_ZONE_INDEX_NEW_COLUMNS).issubset(cols)


def rebuild_zone_index_commit_tree(conn: sqlite3.Connection, stamp: str | None = None) -> dict[str, int]:
    """Rebuild zone_index cu sang hinh moi, giu TOAN BO dong (ke ca dong mo coi).

    Nhom trung live theo (raw_turn_id, zone, subzone): dong ingested_at som
    nhat giu live, cac dong con lai bi soft-delete ngay tai di tru
    (deleted_at = stamp cua lan di tru). So dong trung duoc dem va tra ve
    trong dict ket qua (duplicates_soft_deleted). Toan bo rebuild chay
    trong mot SAVEPOINT: chi DROP bang cu sau khi verify so dong copy bang
    so dong goc; loi o bat ky buoc nao thi rollback ve bang cu nguyen ven.
    """
    stamp = stamp or datetime.now(timezone.utc).isoformat()
    old_rows = conn.execute(
        "SELECT raw_turn_id, zone, subzone, ingested_at FROM zone_index "
        "ORDER BY raw_turn_id, zone, COALESCE(subzone, ''), ingested_at, rowid"
    ).fetchall()
    total = len(old_rows)
    seen: set[tuple] = set()
    new_rows = []
    duplicates = 0
    for raw_turn_id, zone, subzone, ingested_at in old_rows:
        key = (raw_turn_id, zone, subzone)
        deleted_at = None
        if key in seen:
            deleted_at = stamp
            duplicates += 1
        else:
            seen.add(key)
        new_rows.append((raw_turn_id, zone, subzone, ingested_at, None, None, deleted_at))
    conn.execute("SAVEPOINT zone_index_commit_tree_rebuild")
    try:
        conn.execute("DROP TABLE IF EXISTS zone_index_commit_tree_new")
        conn.execute(
            "CREATE TABLE zone_index_commit_tree_new(id INTEGER PRIMARY KEY, "
            "raw_turn_id INTEGER NOT NULL, zone TEXT NOT NULL, subzone TEXT, "
            "ingested_at TEXT NOT NULL, batch_id TEXT, retired_by_batch TEXT, deleted_at TEXT)"
        )
        conn.executemany(
            "INSERT INTO zone_index_commit_tree_new(raw_turn_id, zone, subzone, ingested_at, batch_id, retired_by_batch, deleted_at) "
            "VALUES(?,?,?,?,?,?,?)",
            new_rows,
        )
        copied = int(conn.execute("SELECT COUNT(*) FROM zone_index_commit_tree_new").fetchone()[0])
        if copied != total:
            raise RuntimeError(f"zone_index rebuild copy mismatch: copied={copied} original={total}")
        conn.execute("DROP TABLE zone_index")
        conn.execute("ALTER TABLE zone_index_commit_tree_new RENAME TO zone_index")
        conn.execute("RELEASE SAVEPOINT zone_index_commit_tree_rebuild")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT zone_index_commit_tree_rebuild")
        conn.execute("RELEASE SAVEPOINT zone_index_commit_tree_rebuild")
        raise
    return {"rows_copied": total, "duplicates_soft_deleted": duplicates}


_ZONE_INDEX_LIVE_UNIQUE_SQL = (
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_zone_index_live_unique "
    "ON zone_index(raw_turn_id, zone, COALESCE(subzone, '')) "
    "WHERE deleted_at IS NULL"
)


def _upgrade_zone_index_live_unique(conn: sqlite3.Connection, stamp: str | None = None) -> dict[str, object]:
    """F-1 PA-3: upgrade a 1A plain live-unique index to the COALESCE form.

    Only for DBs already migrated to the new zone_index shape whose
    idx_zone_index_live_unique still keys the plain subzone column (its
    sqlite_master definition has no COALESCE). Live rows colliding
    under the COALESCE key (NULL and '' are one key) are deduped first
    with the 1A disposition: the earliest ingested_at stays live, the
    later duplicates are soft-deleted (deleted_at = stamp). The old
    index is then dropped and recreated in expression form.
    Idempotent: a definition already containing COALESCE is a no-op,
    and so is a missing index (INDEX_SQL in ensure_schema creates it
    in the new form; the legacy-shape rebuild path drops it with the
    old table and likewise goes through INDEX_SQL).
    """
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_zone_index_live_unique'"
    ).fetchone()
    if row is None or row[0] is None:
        return {"index_upgraded": False, "index_duplicates_soft_deleted": 0}
    if "COALESCE" in str(row[0]).upper():
        return {"index_upgraded": False, "index_duplicates_soft_deleted": 0}
    stamp = stamp or datetime.now(timezone.utc).isoformat()
    rows = conn.execute(
        "SELECT id, raw_turn_id, zone, COALESCE(subzone, '') FROM zone_index "
        "WHERE deleted_at IS NULL "
        "ORDER BY raw_turn_id, zone, COALESCE(subzone, ''), ingested_at, id"
    ).fetchall()
    seen: set[tuple] = set()
    dup_ids = []
    for row_id, raw_turn_id, zone, key_subzone in rows:
        key = (raw_turn_id, zone, key_subzone)
        if key in seen:
            dup_ids.append(row_id)
        else:
            seen.add(key)
    if dup_ids:
        conn.executemany(
            "UPDATE zone_index SET deleted_at=? WHERE id=?",
            [(stamp, row_id) for row_id in dup_ids],
        )
    conn.execute("DROP INDEX idx_zone_index_live_unique")
    conn.execute(_ZONE_INDEX_LIVE_UNIQUE_SQL)
    return {"index_upgraded": True, "index_duplicates_soft_deleted": len(dup_ids)}


def migrate_commit_tree_schema(conn: sqlite3.Connection) -> dict[str, object]:
    """Buoc di tru version-gated + idempotent cua Commit-tree Pha 1.

    Tao 3 bang ingest_pin* neu chua co (CREATE TABLE IF NOT EXISTS) va
    rebuild zone_index CHI KHI bang dang o hinh cu (thieu cot cua hinh
    moi). Chay lai lan hai la no-op: bang da o hinh moi thi khong rebuild,
    so dong va deleted_at giu nguyen.

    F-1 PA-3: DB da di tru ban 1A goc (index thuong, khong COALESCE)
    duoc nang cap index tai cho qua _upgrade_zone_index_live_unique;
    DB hinh cu di duong rebuild o tren, khong qua buoc nang cap nay.
    """
    conn.executescript(COMMIT_TREE_TABLE_SQL)
    stats: dict[str, object] = {"rebuilt": False, "rows_copied": 0, "duplicates_soft_deleted": 0,
                                "index_upgraded": False, "index_duplicates_soft_deleted": 0}
    if _zone_index_needs_rebuild(conn):
        result = rebuild_zone_index_commit_tree(conn)
        stats.update(result)
        stats["rebuilt"] = True
    else:
        stats.update(_upgrade_zone_index_live_unique(conn))
    return stats


ROOT_STOP_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS ingest_root_stop(root_path TEXT PRIMARY KEY, stopped INTEGER, reason TEXT, updated_at TEXT);
"""


def migrate_root_stop_schema(conn: sqlite3.Connection) -> dict[str, object]:
    """Commit-tree Pha 1 goi 2 (2026-11-09): bang co dung-theo-root.

    Dung DUNG mau di tru idempotent cua migrate_commit_tree_schema:
    CREATE TABLE IF NOT EXISTS thuan tuy, chay lai bao nhieu lan cung
    la no-op va khong cham du lieu da co. Bang phuc vu cua so promote
    Q8 (TRACE-T2 buoc (7)-(8)): watcher bo qua toan bo vong quet cua
    root dang stopped. Xem clm_lib/commit_tree.is_root_stopped /
    set_root_stop.
    """
    conn.executescript(ROOT_STOP_TABLE_SQL)
    return {"root_stop_table": True}


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript(TABLE_SQL)
    from clm_lib.sql_identifiers import quote_ident
    for table, definitions in COLUMNS.items():
        existing = {str(row[1]) for row in conn.execute(f"PRAGMA table_info({quote_ident(table)})")}
        for column, definition in definitions.items():
            if column not in existing:
                conn.execute(f"ALTER TABLE {quote_ident(table)} ADD COLUMN {quote_ident(column)} {definition}")
    # Commit-tree Pha 1: di tru phai chay TRUOC INDEX_SQL vi INDEX_SQL dung
    # cac cot moi cua zone_index (batch_id, deleted_at) va cac bang
    # ingest_pin*; tren DB cu, zone_index van o hinh cu cho toi buoc nay.
    migrate_commit_tree_schema(conn)
    migrate_root_stop_schema(conn)
    conn.executescript(INDEX_SQL)
    from clm_lib.semantic_epoch import ensure_epoch
    ensure_epoch(conn)
    try:
        conn.execute("CREATE VIRTUAL TABLE IF NOT EXISTS rag_chunks_fts USING fts5(chunk_text, subject, subtopic, tags, tokenize='unicode61 remove_diacritics 2')")
    except sqlite3.OperationalError as exc:
        if "fts5" not in str(exc).lower():
            raise
    # Warm startup must remain a reader while another writer owns SQLite.
    # Do not fast-path the whole migration: columns/indexes may still be missing.
    if conn.execute("SELECT 1 FROM schema_versions WHERE version=?", (SCHEMA_VERSION,)).fetchone() is None:
        conn.execute("INSERT OR IGNORE INTO schema_versions(version, applied_at) VALUES(?, ?)", (SCHEMA_VERSION, datetime.now(timezone.utc).isoformat()))
    # Model-registry seed: runs after TABLE_SQL so the model_registry table
    # is guaranteed to exist. Localised import avoids a top-level cycle
    # (model_meta has no schema imports, but keeping it lazy matches the
    # existing style and lets schema.py stay a pure DDL document until run).
    from clm_lib.model_meta import seed_model_registry
    seed_model_registry(conn)

def _ids(values: Iterable[int] | None) -> list[int]:
    return sorted({int(value) for value in (values or ())})

# S25 quarantine vocabulary (Phase A documentation; the operation itself is
# Phase B, separately approved): actor 'quarantine_p1fix', reason
# 'p1fix_nul_quarantine'. The reason MUST NOT contain 'chunk changed' (the
# immediate-purge trigger, watcher :1216-1223). SC-6: a point is excluded
# from enrichment iff tombstoned OR verify_status='quarantine' OR holding
# a pending/applying/applied queue row OR holding a live parked row; a
# 'quarantine_p1fix' tombstone is a verdict no code path may clear except
# the approved restore procedure.
def soft_delete_subtree(conn: sqlite3.Connection, raw_turn_ids: Iterable[int] | None = None, point_ids: Iterable[int] | None = None, *, actor: str, reason: str, chunk_ids: Iterable[int] | None = None, stamp: str | None = None, affected: dict[str, list[int]] | None = None) -> dict[str, int]:
    import json

    raw_ids = _ids(raw_turn_ids)
    points = set(_ids(point_ids))
    if raw_ids:
        ph = "SELECT value FROM json_each(?)"
        points.update(int(row[0]) for row in conn.execute(f"SELECT id FROM distilled_points WHERE raw_turn_id IN ({ph})", [json.dumps(raw_ids)]))
    point_list = sorted(points)
    chunks = set(_ids(chunk_ids))
    if raw_ids:
        ph = "SELECT value FROM json_each(?)"
        chunks.update(int(row[0]) for row in conn.execute(f"SELECT id FROM rag_chunks WHERE raw_turn_id IN ({ph})", [json.dumps(raw_ids)]))
    if point_list:
        ph = "SELECT value FROM json_each(?)"
        chunks.update(int(row[0]) for row in conn.execute(f"SELECT id FROM rag_chunks WHERE point_id IN ({ph})", [json.dumps(point_list)]))
    chunks = sorted(chunks)
    now = stamp or datetime.now(timezone.utc).isoformat()
    counts = {}
    def tombstone(table, where, params):
        changed = conn.execute(
            f"UPDATE {table} SET deleted_at=?, deleted_by=?, deleted_reason=? "
            f"WHERE deleted_at IS NULL AND ({where}) RETURNING id",
            [now, actor, reason, *params]).fetchall()
        counts[table] = len(changed)
        if affected is not None and changed:
            affected.setdefault(table, []).extend(int(row[0]) for row in changed)
    if raw_ids:
        ph = "SELECT value FROM json_each(?)"; tombstone("raw_turns", f"id IN ({ph})", [json.dumps(raw_ids)])
    if point_list:
        ph = "SELECT value FROM json_each(?)"
        tombstone("distilled_points", f"id IN ({ph})", [json.dumps(point_list)])
        # rag_indexed drift guard: when we tombstone a distilled_point, reset its
        # rag_indexed flag in the SAME transaction. The coverage gate
        # (clm_distill_rag_coverage.py) treats `rag_indexed=1 + live dp + no live
        # chunk` as drift. If this dp is later revived without its chunk (e.g., a
        # partial folder_watcher.revive_derived run, or a manual SQL UPDATE), the
        # flag would still be 1 and the dp would surface as drift. Resetting here
        # keeps the invariant `rag_indexed=1 -> live chunk exists` true for every
        # live dp; the dp will be re-indexed by QNight / reconcile and the flag
        # re-set to 1 only after a fresh chunk is written.
        conn.execute(
            f"UPDATE distilled_points SET rag_indexed=0 WHERE id IN ({ph}) AND rag_indexed != 0",
            [json.dumps(point_list)],
        )
    if chunks:
        ph = "SELECT value FROM json_each(?)"
        tombstone("rag_chunks", f"id IN ({ph})", [json.dumps(chunks)])
        # Chunk-only deletion leaves its point live: clear the flag only when
        # no other live chunk remains for that point.
        conn.execute(
            "UPDATE distilled_points SET rag_indexed=0 WHERE deleted_at IS NULL"
            f" AND id IN (SELECT point_id FROM rag_chunks WHERE id IN ({ph}))"
            " AND NOT EXISTS(SELECT 1 FROM rag_chunks c WHERE c.point_id=distilled_points.id AND c.deleted_at IS NULL)",
            [json.dumps(chunks)],
        )
    for table in ("vector_chunks", "vector_chunks_v2"):
        table_cols = {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})")}
        if "deleted_at" not in table_cols:
            continue
        clauses, values = [], []
        if raw_ids and "raw_turn_id" in table_cols:
            clauses.append("raw_turn_id IN (" + "SELECT value FROM json_each(?)" + ")")
            values.append(json.dumps(raw_ids))
        if chunks and "chunk_id" in table_cols:
            clauses.append("chunk_id IN (" + "SELECT value FROM json_each(?)" + ")")
            values.append(json.dumps(chunks))
        if clauses:
            tombstone(table, " OR ".join(clauses), values)
    if chunks:
        ph = "SELECT value FROM json_each(?)"
        tombstone("vector_chunks_semantic", f"chunk_id IN ({ph})", [json.dumps(chunks)])
        try: conn.execute(f"DELETE FROM rag_chunks_fts WHERE rowid IN ({ph})", [json.dumps(chunks)])
        except sqlite3.OperationalError as exc:
            if "no such table" not in str(exc).lower():
                raise
    if raw_ids:
        ph = "SELECT value FROM json_each(?)"; conn.execute(f"DELETE FROM zone_index WHERE raw_turn_id IN ({ph})", [json.dumps(raw_ids)])
    counts["total"] = sum(counts.values())
    if int(counts.get("total") or 0) > 0:
        try:
            from clm_semantic_embed import invalidate_live_rows_cache
            invalidate_live_rows_cache()
        except Exception:
            pass
    return counts




