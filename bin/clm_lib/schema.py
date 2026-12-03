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
SCHEMA_VERSION = 2026112401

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
-- S26: raw_turns / distilled_points / rag_chunks are declared below from their
-- reconciled LIVE DDL + the generated CHECK backstop (see _S26_LIVE_DDL + DDL_CHECK_COLUMNS).
-- FW-L8 (documentation only, NO DDL change): the LIVE vector_chunks table has 15
-- columns; this DDL declares 14. The extra live column is model_version TEXT
-- DEFAULT 'v1' -- a pre-baseline artifact captured verbatim by the S26 census
-- (tests/fixtures/s26_live_schema.sql, acb29b7 2026-11-24). No tracked migration
-- creates it (schema.py TABLE_SQL/COLUMNS never did; the baseline
-- clm_librarian_vector.py init_db had 11 columns). CREATE TABLE IF NOT EXISTS
-- leaves the live shape untouched, so the column persists inert: no watcher
-- query references vector_chunks.model_version. Dropping it is DESTRUCTIVE
-- (Anh's separate 2-turn approval required) -- deliberately NOT done here.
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
    # FW-L8 (documentation only, NO DDL change): the LIVE vector_chunks carries a
    # 15th column model_version TEXT DEFAULT 'v1' that this COLUMNS map does not
    # declare, so ensure_schema never adds it to a fresh DB and never drops it
    # from the live one. Origin: a pre-baseline live artifact -- the S26 census
    # (acb29b7, 2026-11-24) captured the live DDL verbatim into
    # tests/fixtures/s26_live_schema.sql; _S26_LIVE_DDL reconciles only raw_turns/
    # distilled_points/rag_chunks, NOT vector_chunks. No tracked code creates the
    # column; no watcher query reads it. Dropping it is DESTRUCTIVE and needs
    # Anh's separate 2-turn approval -- deliberately kept. See the TABLE_SQL note.
    "vector_chunks": {"chunk_id": "INTEGER", "model": "TEXT", "point_id": "INTEGER", "raw_turn_id": "INTEGER", "dim": "INTEGER", "vector_blob": "BLOB", "text_sha256": "TEXT", "mood": "TEXT NOT NULL DEFAULT 'neutral'", "priority": "INTEGER NOT NULL DEFAULT 1", "deleted_at": "TEXT", "deleted_by": "TEXT", "deleted_reason": "TEXT"},
    "vector_chunks_v2": {"chunk_id": "INTEGER", "model": "TEXT", "deleted_at": "TEXT", "deleted_by": "TEXT", "deleted_reason": "TEXT"},
    "vector_chunks_semantic": {"point_id": "INTEGER", "embedding": "BLOB", "dim": "INTEGER NOT NULL DEFAULT 0", "model_version": "TEXT", "model": "TEXT", "vector_blob": "BLOB", "deleted_at": "TEXT", "deleted_by": "TEXT", "deleted_reason": "TEXT"},
    "review_queue": {"cluster_id": "TEXT NOT NULL DEFAULT ''"},
    # P7a 2026-09-28: vi sao run ket thuc (NULL = xong sach; repr loi; hoac mo coi).
    "distill_runs": {"error": "TEXT"},
}

# === S26 live DDL (verbatim from the pre-migration census dump; authoritative) ===
_S26_LIVE_DDL = {
    'distilled_points': 'CREATE TABLE distilled_points (\n            id INTEGER PRIMARY KEY AUTOINCREMENT,\n            raw_turn_id INTEGER NOT NULL,\n            subject TEXT NOT NULL,\n            subtopic TEXT,\n            point TEXT NOT NULL,\n            point_type TEXT NOT NULL DEFAULT \'candidate\',\n            confidence REAL NOT NULL DEFAULT 0.5,\n            evidence_snippet TEXT,\n            verify_status TEXT NOT NULL DEFAULT \'pending\',\n            rag_indexed INTEGER NOT NULL DEFAULT 0,\n            created_at TEXT NOT NULL, observation_count INTEGER NOT NULL DEFAULT 1, session_ids TEXT NOT NULL DEFAULT \'[]\', last_seen TEXT, tags TEXT NOT NULL DEFAULT \'[]\', mood TEXT NOT NULL DEFAULT \'neutral\', priority INTEGER NOT NULL DEFAULT 1, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT, assist_score REAL, suggested_subjects TEXT, "qwen_verify_status" TEXT CHECK(qwen_verify_status IS NULL OR qwen_verify_status IN (\'semantic_verified\',\'needs_review\',\'rejected\',\'quarantine\')), "vector_eligible" INTEGER NOT NULL DEFAULT 0 CHECK(vector_eligible IN (0,1)), "verify_source" TEXT CHECK(verify_source IS NULL OR verify_source IN (\'qwen_auto\',\'agent_feedback_promote\',\'agent_quarantine\',\'human_override\',\'legacy_heuristic\',\'qsleep_repair\')), "qwen_score" REAL, "qwen_scored_at" TEXT, "migration_batch_id" TEXT DEFAULT \'predevine_v0\', "retrieval_hits" INTEGER NOT NULL DEFAULT 0, "last_retrieved_at" TEXT, "aliases" TEXT NOT NULL DEFAULT \'[]\', "retrieval_class" TEXT NOT NULL DEFAULT \'legacy\', "point_subtype" TEXT NOT NULL DEFAULT \'\', "anchor_symbol" TEXT, "anchor_provenance" TEXT,\n            FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)\n        )',
    'raw_turns': 'CREATE TABLE "raw_turns" (id INTEGER PRIMARY KEY AUTOINCREMENT,writer TEXT NOT NULL CHECK(writer IN (\'claude\',\'codex\',\'A\')),session_id TEXT NOT NULL, project TEXT, source_path TEXT NOT NULL,source_line_start INTEGER NOT NULL, source_line_end INTEGER NOT NULL,source_user_id TEXT, source_assistant_id TEXT, turn_index INTEGER NOT NULL,user_timestamp TEXT, assistant_timestamp TEXT, user_prompt TEXT NOT NULL,assistant_response TEXT NOT NULL, prompt_sha256 TEXT NOT NULL, response_sha256 TEXT NOT NULL,content_hash TEXT NOT NULL UNIQUE, redacted INTEGER NOT NULL DEFAULT 0,status TEXT NOT NULL DEFAULT \'captured\', created_at TEXT NOT NULL,deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT, zone TEXT DEFAULT \'Z3\', source_type TEXT DEFAULT \'manual\')',
    'rag_chunks': 'CREATE TABLE rag_chunks (\n            id INTEGER PRIMARY KEY AUTOINCREMENT,\n            point_id INTEGER NOT NULL UNIQUE,\n            raw_turn_id INTEGER NOT NULL,\n            writer TEXT NOT NULL,\n            session_id TEXT NOT NULL,\n            project TEXT,\n            subject TEXT NOT NULL,\n            subtopic TEXT,\n            chunk_text TEXT NOT NULL,\n            tags_json TEXT NOT NULL,\n            source_path TEXT NOT NULL,\n            source_line_start INTEGER NOT NULL,\n            source_line_end INTEGER NOT NULL,\n            token_estimate INTEGER NOT NULL,\n            created_at TEXT NOT NULL, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT, "aliases_json" TEXT NOT NULL DEFAULT \'[]\',\n            FOREIGN KEY(point_id) REFERENCES distilled_points(id),\n            FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)\n        )',
}

# ---------------------------------------------------------------------------
# p1fix S26 (2026-11-24): DDL CHECK backstop + shape-gated rebuild.
# DEC-D13 ordered procedure; DEC-D15 insert_point discrimination; E1 coupling
# (DDL_CHECK_COLUMNS drives BOTH the CHECK SQL and the Python validator).
# The migration is invoked EXPLICITLY by the operator on a dedicated connection
# in the maintenance window -- NEVER wired into ensure_schema (DEC-C35).
# ---------------------------------------------------------------------------

# Grandfather exemptions recorded at the pre-migration census (Stage-3 fresh
# read authoritative). The CHECK carries the recorded range/list, never a
# pattern; any NEW violating row aborts the migration (FAIL CLOSED). The
# distilled_points / rag_chunks ranges are the S25-quarantined IDs (purged
# since; retained in the CHECK for rollback-safety -- restored rows must pass).
_S26_DP_GRANDFATHER = "id BETWEEN 1699254 AND 1699286 OR id IN (1692476, 1692639)"
_S26_RC_GRANDFATHER = "id BETWEEN 1564415 AND 1564438"
# raw_turns: EXPLICIT live NUL-turn IDs re-derived at the census (111 at design
# -> 109 live after the S25 purge; muse1 accepted the 0/0/109 census 24/11).
RAW_TURNS_GRANDFATHER_IDS = (2837132, 2874542, 2874543, 2875151, 2875152, 2875153, 2875154, 2875155, 2875156, 2875157, 2875158, 2875159, 2875160, 2875161, 2875162, 2875163, 2875164, 2875165, 2875166, 2875167, 2875168, 2875169, 2875170, 2875171, 2875172, 2875173, 2875174, 2875175, 2875176, 2875177, 2875178, 2875179, 2875180, 2875181, 2875182, 2875183, 2875184, 2875185, 2875186, 2875187, 2875188, 2875189, 2875190, 2878981, 2878982, 2878983, 2878984, 2878985, 2878986, 2878987, 2878988, 2878989, 2878990, 2878991, 2878992, 2878993, 2878994, 2878995, 2878996, 2878997, 2878998, 2878999, 2879000, 2879001, 2879002, 2879003, 2879004, 2879005, 2879006, 2879007, 2879008, 2879009, 2879010, 2879011, 2879012, 2879013, 2879014, 2879015, 2879016, 2879017, 2879018, 2879019, 2879020, 2879021, 2879022, 2879023, 2879024, 2879025, 2879026, 2879027, 2879028, 2879029, 2879030, 2879031, 2879032, 2879033, 2879034, 2879035, 2879036, 2879037, 2879038, 2879039, 2879040, 2879041, 2879042, 2879043, 2879044, 2879045, 2879046)
_S26_RT_GRANDFATHER = "id IN (" + ", ".join(str(i) for i in RAW_TURNS_GRANDFATHER_IDS) + ")"
_S26_GRANDFATHER = {
    "distilled_points": _S26_DP_GRANDFATHER,
    "raw_turns": _S26_RT_GRANDFATHER,
    "rag_chunks": _S26_RC_GRANDFATHER,
}
S26_TABLES = ("raw_turns", "distilled_points", "rag_chunks")

# E1 coupling: ONE ordered (table, column, predicate-kind) constant from which
# BOTH the generated CHECK SQL and the Python validator's column list derive.
DDL_CHECK_COLUMNS = (
    ("distilled_points", "point", "nul"),
    ("distilled_points", "subject", "nul"),
    ("distilled_points", "subtopic", "nul"),
    ("distilled_points", "evidence_snippet", "nul"),
    ("distilled_points", "confidence", "confidence_range"),
    ("distilled_points", "point", "nonempty"),
    ("raw_turns", "user_prompt", "nul"),
    ("raw_turns", "assistant_response", "nul"),
    ("rag_chunks", "chunk_text", "nul"),
    ("rag_chunks", "subject", "nul"),
    ("rag_chunks", "subtopic", "nul"),
)
# NUL-check expression per the plan's quoted predicates: bare instr for the
# NOT NULL content columns, COALESCE for subject/subtopic/evidence_snippet.
_S26_NUL_BARE = frozenset({"point", "chunk_text", "user_prompt", "assistant_response"})


def _s26_predicate(column: str, kind: str) -> str:
    if kind == "nul":
        expr = column if column in _S26_NUL_BARE else "COALESCE(%s, '')" % column
        return "instr(%s, char(0)) = 0" % expr
    if kind == "confidence_range":
        return "%s BETWEEN 0.0 AND 1.0" % column
    if kind == "nonempty":
        return "%s <> ''" % column
    raise ValueError("unknown S26 predicate kind: %r" % kind)


def s26_check_clauses(table: str) -> list[str]:
    """Generated CHECK clause strings (incl. the CHECK keyword) for a table."""
    gf = _S26_GRANDFATHER[table]
    return ["CHECK (deleted_at IS NOT NULL OR %s OR %s)" % (gf, _s26_predicate(c, k))
            for (t, c, k) in DDL_CHECK_COLUMNS if t == table]


def s26_check_columns(table: str) -> list[str]:
    """Python validator's column list, derived from DDL_CHECK_COLUMNS (E1)."""
    return [c for (t, c, k) in DDL_CHECK_COLUMNS if t == table]


def _s26_id_exempt(table: str, rid) -> bool:
    if rid is None:
        return False
    rid = int(rid)
    if table == "distilled_points":
        return 1699254 <= rid <= 1699286 or rid in (1692476, 1692639)
    if table == "rag_chunks":
        return 1564415 <= rid <= 1564438
    if table == "raw_turns":
        return rid in RAW_TURNS_GRANDFATHER_IDS
    return False


def validate_row_text_integrity(table: str, row: dict) -> list[str]:
    """Python-first validator derived from DDL_CHECK_COLUMNS (E1 coupling).

    Honors the tombstone + grandfather exemptions exactly like the DDL CHECK.
    Returns a list of issue strings (empty = ok). The CHECK is the backstop,
    never the primary (DEC-E12 / DEC-F8 ordering).
    """
    if row.get("deleted_at") is not None or _s26_id_exempt(table, row.get("id")):
        return []
    issues: list[str] = []
    for (t, col, kind) in DDL_CHECK_COLUMNS:
        if t != table:
            continue
        val = row.get(col)
        if kind == "nul":
            if isinstance(val, str) and "\x00" in val:
                issues.append("nul_byte_present:%s" % col)
        elif kind == "confidence_range":
            if val is None or not (0.0 <= float(val) <= 1.0):
                issues.append("confidence_range:%s" % col)
        elif kind == "nonempty":
            if val is None or val == "":
                issues.append("empty:%s" % col)
    return issues


def _s26_insert_checks(create_sql: str, table: str) -> str:
    """Append the generated CHECK clauses before the final closing paren.

    The live body is preserved VERBATIM (live-only columns, inline enum CHECKs,
    UNIQUE constraints, defaults, FK clauses); only the new table-level CHECKs
    are added. Deterministic: the same input always yields the same output, so
    the TABLE_SQL declaration and the migration's rebuilt DDL agree.
    """
    clauses = s26_check_clauses(table)
    if not clauses:
        return create_sql
    body = create_sql.rstrip()
    idx = body.rfind(")")
    if idx < 0:
        raise RuntimeError("S26: cannot locate closing paren in DDL for %s" % table)
    head = body[:idx].rstrip()
    return head + ",\n            " + ",\n            ".join(clauses) + "\n        )"


def _s26_rename_create(create_sql: str, old: str, new: str) -> str:
    """Retarget a CREATE TABLE statement's table name (quoted or bare)."""
    for token in ('CREATE TABLE "%s"' % old, "CREATE TABLE %s " % old, "CREATE TABLE %s(" % old):
        if token in create_sql:
            repl = token.replace(old, new)
            return create_sql.replace(token, repl, 1)
    raise RuntimeError("S26: cannot retarget CREATE TABLE for %s" % old)


# S26: the 3 rebuilt tables are declared from their reconciled LIVE DDL + the
# generated CHECK backstop (single source: _S26_LIVE_DDL + DDL_CHECK_COLUMNS).
# Fresh DBs are born constrained; the live DDL is authoritative and preserved.
TABLE_SQL += "\n" + "\n".join(
    _s26_insert_checks(_S26_LIVE_DDL[t], t).replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1) + ";"
    for t in S26_TABLES
) + "\n"


def _s26_census(conn: sqlite3.Connection) -> dict:
    """Pre-flight census covering ALL CHECK predicates (DEC-C41), FAIL CLOSED."""
    dp_gf = "(deleted_at IS NOT NULL OR " + _S26_DP_GRANDFATHER + ")"
    rc_gf = "(deleted_at IS NOT NULL OR " + _S26_RC_GRANDFATHER + ")"
    rt_gf = "(deleted_at IS NOT NULL OR " + _S26_RT_GRANDFATHER + ")"
    dp_nul_pred = ("instr(point,char(0))>0 OR instr(COALESCE(subject,''),char(0))>0 "
                   "OR instr(COALESCE(subtopic,''),char(0))>0 OR instr(COALESCE(evidence_snippet,''),char(0))>0")
    rc_nul_pred = ("instr(chunk_text,char(0))>0 OR instr(COALESCE(subject,''),char(0))>0 "
                   "OR instr(COALESCE(subtopic,''),char(0))>0")
    rt_nul_pred = "instr(user_prompt,char(0))>0 OR instr(assistant_response,char(0))>0"
    rt_ids = [r[0] for r in conn.execute("SELECT id FROM raw_turns WHERE " + rt_nul_pred + " ORDER BY id")]
    return {
        "dp_nul": int(conn.execute("SELECT count(*) FROM distilled_points WHERE " + dp_nul_pred).fetchone()[0]),
        "rc_nul": int(conn.execute("SELECT count(*) FROM rag_chunks WHERE " + rc_nul_pred).fetchone()[0]),
        "rt_nul": len(rt_ids),
        "rt_grandfather_ids": rt_ids,
        "dp_violations": int(conn.execute("SELECT count(*) FROM distilled_points WHERE NOT " + dp_gf + " AND (" + dp_nul_pred + " OR NOT(confidence BETWEEN 0.0 AND 1.0) OR point='')").fetchone()[0]),
        "rc_violations": int(conn.execute("SELECT count(*) FROM rag_chunks WHERE NOT " + rc_gf + " AND (" + rc_nul_pred + ")").fetchone()[0]),
        "rt_violations": int(conn.execute("SELECT count(*) FROM raw_turns WHERE NOT " + rt_gf + " AND (" + rt_nul_pred + ")").fetchone()[0]),
        "confidence_violations": int(conn.execute("SELECT count(*) FROM distilled_points WHERE NOT " + dp_gf + " AND NOT(confidence BETWEEN 0.0 AND 1.0)").fetchone()[0]),
        "nonempty_violations": int(conn.execute("SELECT count(*) FROM distilled_points WHERE NOT " + dp_gf + " AND point=''").fetchone()[0]),
    }


_S26_EXPECTED_CENSUS = {
    "dp_nul": 0, "rc_nul": 0, "rt_nul": 109,
    "rt_grandfather_ids": list(RAW_TURNS_GRANDFATHER_IDS),
    "dp_violations": 0, "rc_violations": 0, "rt_violations": 0,
    "confidence_violations": 0, "nonempty_violations": 0,
}


def migrate_text_integrity_checks(conn: sqlite3.Connection, *, logger=None) -> dict:
    """S26 shape-gated DDL CHECK backstop rebuild (DEC-D13 ordered procedure).

    EXPLICIT operator invocation on a DEDICATED migration connection in the
    maintenance window -- NEVER via ensure_schema (DEC-C35). FAIL CLOSED: the
    pre-flight census must match the expected counts exactly; any NEW violating
    row aborts (the migration never deletes data). Idempotent: a DB whose 3
    tables already carry the generated CHECKs is a no-op.

    The commit point is conn.commit() INSIDE this function. Failure before
    RELEASE -> ROLLBACK TO SAVEPOINT (old tables intact); failure after commit
    -> restore from the pre-migration backup. FK is toggled OFF outside any
    transaction before BEGIN and re-enabled after commit, with foreign_key_check
    asserted empty. Returns a stats dict.
    """
    log = logger or (lambda *a, **k: None)
    placeholders = ",".join("?" for _ in S26_TABLES)
    master = {name: sql for name, sql in conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='table' AND name IN (%s)" % placeholders, S26_TABLES)}
    if len(master) != 3:
        raise RuntimeError("S26: target tables missing: %s" % sorted(set(S26_TABLES) - set(master)))
    # Shape gate / idempotency: the generated NUL CHECK marker is char(0).
    if all("char(0)" in (master[t] or "") for t in S26_TABLES):
        log("S26 no-op: already constrained")
        return {"migrated": False, "reason": "already_constrained"}

    # --- pre-flight census (FAIL CLOSED, DEC-C41) ---
    census = _s26_census(conn)
    if census != _S26_EXPECTED_CENSUS:
        diff = {k: (census.get(k), _S26_EXPECTED_CENSUS.get(k)) for k in _S26_EXPECTED_CENSUS
                if census.get(k) != _S26_EXPECTED_CENSUS.get(k) and k != "rt_grandfather_ids"}
        if census.get("rt_grandfather_ids") != _S26_EXPECTED_CENSUS["rt_grandfather_ids"]:
            diff["rt_grandfather_ids"] = ("len=%d" % len(census.get("rt_grandfather_ids", [])), "len=109")
        raise RuntimeError("S26 census mismatch (FAIL CLOSED), aborting: %s" % diff)
    log("S26 census OK", {k: v for k, v in census.items() if k != "rt_grandfather_ids"})

    # --- capture live inventory (authoritative fresh read, DEC-B56) ---
    trig_before = conn.execute(
        "SELECT name, tbl_name, sql FROM sqlite_master WHERE type='trigger' AND tbl_name IN (%s) ORDER BY name" % placeholders, S26_TABLES).fetchall()
    idx_before = conn.execute(
        "SELECT name, tbl_name, sql FROM sqlite_master WHERE type='index' AND tbl_name IN (%s) AND sql IS NOT NULL ORDER BY name" % placeholders, S26_TABLES).fetchall()
    if len(trig_before) != 17:
        raise RuntimeError("S26: expected 17 triggers on the 3 tables, found %d (STOP)" % len(trig_before))
    if len(idx_before) != 18:
        raise RuntimeError("S26: expected 18 named indexes on the 3 tables, found %d (STOP)" % len(idx_before))
    epoch_before = conn.execute("SELECT id, revision FROM semantic_snapshot_epoch ORDER BY id").fetchall()
    vecrev_before = int(conn.execute("SELECT count(*) FROM semantic_vector_revision").fetchone()[0])
    digest_before = int(conn.execute("SELECT count(*) FROM watcher_verified_digest").fetchone()[0])
    seq_before = {name: int(seq) for name, seq in conn.execute(
        "SELECT name, seq FROM sqlite_sequence WHERE name IN (%s)" % placeholders, S26_TABLES)}
    counts_before = {t: int(conn.execute("SELECT count(*) FROM %s" % t).fetchone()[0]) for t in S26_TABLES}
    assist_before = int(conn.execute("SELECT count(*) FROM distilled_points WHERE assist_score IS NOT NULL").fetchone()[0])
    fk_before = sorted(conn.execute("PRAGMA foreign_key_check").fetchall())
    master_before = {(typ, name): sql for typ, name, sql in conn.execute(
        "SELECT type, name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name")}
    log("S26 inventory captured: triggers=%d indexes=%d epoch=%s" % (len(trig_before), len(idx_before), epoch_before))

    # --- FK OFF outside any transaction (DEC-D13) ---
    if conn.in_transaction:
        raise RuntimeError("S26: migration connection must not be in a transaction before FK OFF")
    conn.execute("PRAGMA foreign_keys=OFF")
    if int(conn.execute("PRAGMA foreign_keys").fetchone()[0]) != 0:
        raise RuntimeError("S26: foreign_keys not OFF")

    conn.execute("BEGIN")
    conn.execute("SAVEPOINT s26_text_integrity")
    try:
        # cleanup-first DROP stale *_new, build + ID-preserving copy, id-set assert
        for t in S26_TABLES:
            conn.execute("DROP TABLE IF EXISTS %s_new" % t)
            new_sql = _s26_rename_create(_s26_insert_checks(master[t], t), t, t + "_new")
            conn.execute(new_sql)
            cols = [str(r[1]) for r in conn.execute("PRAGMA table_info(%s)" % t)]
            collist = ", ".join('"%s"' % c for c in cols)
            conn.execute("INSERT INTO %s_new (%s) SELECT %s FROM %s" % (t, collist, collist, t))
            d1 = int(conn.execute("SELECT count(*) FROM (SELECT id FROM %s EXCEPT SELECT id FROM %s_new)" % (t, t)).fetchone()[0])
            d2 = int(conn.execute("SELECT count(*) FROM (SELECT id FROM %s_new EXCEPT SELECT id FROM %s)" % (t, t)).fetchone()[0])
            if d1 or d2:
                raise RuntimeError("S26: id-set mismatch for %s (old-new=%d new-old=%d)" % (t, d1, d2))
            copied = int(conn.execute("SELECT count(*) FROM %s_new" % t).fetchone()[0])
            if copied != counts_before[t]:
                raise RuntimeError("S26: row-count mismatch for %s copied=%d original=%d" % (t, copied, counts_before[t]))
            log("S26 copied %s rows=%d id-set OK" % (t, copied))
        # DROP old + RENAME (parent-first), restore sqlite_sequence
        for t in S26_TABLES:
            conn.execute("DROP TABLE %s" % t)
            conn.execute("ALTER TABLE %s_new RENAME TO %s" % (t, t))
        for name, seq in seq_before.items():
            conn.execute("UPDATE sqlite_sequence SET seq=? WHERE name=?", (seq, name))
        # recreate indexes + triggers VERBATIM (after rename, inside savepoint)
        for name, tbl, sql in idx_before:
            conn.execute(sql)
        for name, tbl, sql in trig_before:
            conn.execute(sql)
        # inventory verification AFTER rename
        trig_after = conn.execute("SELECT name, tbl_name, sql FROM sqlite_master WHERE type='trigger' AND tbl_name IN (%s) ORDER BY name" % placeholders, S26_TABLES).fetchall()
        idx_after = conn.execute("SELECT name, tbl_name, sql FROM sqlite_master WHERE type='index' AND tbl_name IN (%s) AND sql IS NOT NULL ORDER BY name" % placeholders, S26_TABLES).fetchall()
        if trig_after != trig_before:
            raise RuntimeError("S26: trigger inventory changed after rebuild")
        if idx_after != idx_before:
            raise RuntimeError("S26: index inventory changed after rebuild")
        epoch_mid = conn.execute("SELECT id, revision FROM semantic_snapshot_epoch ORDER BY id").fetchall()
        if epoch_mid != epoch_before:
            raise RuntimeError("S26: semantic epoch changed during rebuild (triggers fired?): %s -> %s" % (epoch_before, epoch_mid))
        vecrev_mid = int(conn.execute("SELECT count(*) FROM semantic_vector_revision").fetchone()[0])
        digest_mid = int(conn.execute("SELECT count(*) FROM watcher_verified_digest").fetchone()[0])
        if vecrev_mid != vecrev_before or digest_mid != digest_before:
            raise RuntimeError("S26: revision/digest state changed during rebuild")
        conn.execute("RELEASE SAVEPOINT s26_text_integrity")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT s26_text_integrity")
        conn.execute("RELEASE SAVEPOINT s26_text_integrity")
        conn.execute("PRAGMA foreign_keys=ON")
        raise
    # THE commit point (committer: this function, DEC-D13)
    conn.commit()
    conn.execute("PRAGMA foreign_keys=ON")
    if int(conn.execute("PRAGMA foreign_keys").fetchone()[0]) != 1:
        raise RuntimeError("S26: foreign_keys not ON after commit")
    # S26 preserves ids, so the FK-violation set must be UNCHANGED. The live DB
    # carries 620 pre-existing tombstoned-orphan chunks (1240 FK rows; parents
    # purged) -- EXEMPT by Anh's decision A (24/11 22:38), recorded in
    # s26_fk_exempt_record.json; never auto-deleted. Gate = "no NEW violations"
    # (plan's FK-empty assumption amended WITH approval, not silently). DDL
    # CHECKs still reject all new bad data.
    fk_after = sorted(conn.execute("PRAGMA foreign_key_check").fetchall())
    if fk_after != fk_before:
        raise RuntimeError("S26: foreign_key_check changed post-commit (new violations): before=%d after=%d" % (len(fk_before), len(fk_after)))

    # --- post-migration assertions ---
    counts_after = {t: int(conn.execute("SELECT count(*) FROM %s" % t).fetchone()[0]) for t in S26_TABLES}
    if counts_after != counts_before:
        raise RuntimeError("S26: post row-count mismatch %s != %s" % (counts_after, counts_before))
    assist_after = int(conn.execute("SELECT count(*) FROM distilled_points WHERE assist_score IS NOT NULL").fetchone()[0])
    if assist_after != assist_before:
        raise RuntimeError("S26: assist_score non-null count changed %d -> %d" % (assist_before, assist_after))
    epoch_after = conn.execute("SELECT id, revision FROM semantic_snapshot_epoch ORDER BY id").fetchall()
    vecrev_after = int(conn.execute("SELECT count(*) FROM semantic_vector_revision").fetchone()[0])
    digest_after = int(conn.execute("SELECT count(*) FROM watcher_verified_digest").fetchone()[0])
    if epoch_after != epoch_before or vecrev_after != vecrev_before or digest_after != digest_before:
        raise RuntimeError("S26: post epoch/revision/digest state changed")
    # all 23 triggers present (17 rebuilt + 6 vector_chunks_semantic untouched)
    all_trig = int(conn.execute("SELECT count(*) FROM sqlite_master WHERE type='trigger'").fetchone()[0])
    if all_trig != 23:
        raise RuntimeError("S26: expected 23 triggers total post-migration, found %d" % all_trig)
    # FTS rowid set == LIVE rag_chunks id set (both directions, DEC-G5)
    fts_d1 = int(conn.execute("SELECT count(*) FROM (SELECT rowid FROM rag_chunks_fts EXCEPT SELECT id FROM rag_chunks WHERE COALESCE(deleted_at,'')='')").fetchone()[0])
    fts_d2 = int(conn.execute("SELECT count(*) FROM (SELECT id FROM rag_chunks WHERE COALESCE(deleted_at,'')='' EXCEPT SELECT rowid FROM rag_chunks_fts)").fetchone()[0])
    if fts_d1 or fts_d2:
        raise RuntimeError("S26: FTS rowid != live chunk id set (fts-live=%d live-fts=%d)" % (fts_d1, fts_d2))
    # sqlite_master comparison: only the 3 table DDLs differ (gained CHECKs)
    master_after = {(typ, name): sql for typ, name, sql in conn.execute(
        "SELECT type, name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name")}
    changed = sorted(k for k in set(master_before) | set(master_after)
                     if master_before.get(k) != master_after.get(k))
    expected_changed = sorted(("table", t) for t in S26_TABLES)
    if changed != expected_changed:
        raise RuntimeError("S26: unexpected sqlite_master changes: %s (expected %s)" % (changed, expected_changed))
    # autoindexes follow the UNIQUE constraints
    autoidx = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'sqlite_autoindex_%'")}
    if "sqlite_autoindex_raw_turns_1" not in autoidx or "sqlite_autoindex_rag_chunks_1" not in autoidx:
        raise RuntimeError("S26: autoindexes missing post-rebuild: %s" % sorted(autoidx))
    log("S26 migration committed OK", counts_after)
    return {
        "migrated": True, "counts": counts_after, "assist_score_nonnull": assist_after,
        "triggers": all_trig, "indexes_rebuilt": len(idx_before), "triggers_rebuilt": len(trig_before),
        "epoch": epoch_after, "foreign_key_check": "unchanged", "fk_preexisting_violations": len(fk_before), "fts_aligned": True,
        "sqlite_master_changed": [list(k) for k in changed],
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




