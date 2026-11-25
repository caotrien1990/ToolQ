"""F2 SAFE DELETE (25/11) - the semantic soft-delete phase must free the
embedding BLOBs WITHOUT breaking the anti-re-embed tombstone, and must only
touch the measured soft-deleted set.

WHY (the leak this closes): PURGE_STALL report F2 - 82,106 soft-deleted
vector_chunks_semantic rows (~336MB) that NO existing purge step reaches:
q7_near_dup_merge tombstones behind a LIVE chunk (orphan phase needs a deleted
chunk, hard_purge_dead a deleted raw_turn) and muse1 k37_orphan_cascade rows
behind a chunk whose raw_turn is GONE (orphan phase JOINs raw_turns).

The tombstone is the ROW, not the BLOB: all three re-embed guards read
deleted_reason/deleted_at only - select_pending NOT EXISTS
(clm_semantic_embed.py:677-681), the resolved recheck (:862-876), the upsert
guard (:907-908). So STRIP (embedding := zeroblob(0), row kept) is safe for
near_duplicate% rows; non-near-dup rows behind a non-live chunk carry no guard
signal and are DELETEd outright. folder_watcher rows are KEPT (revive_derived
resurrects them on byte-identical re-ingest - same exclusion as the orphan
phase). Live vectors are never touched.

Red-before: every gate calls hard_purge_semantic_soft_deleted /
the hard_purge_semantic_soft_deleted count key, which do not exist on the
pre-fix code -> AttributeError/KeyError on all 12. Green-after: all pass.
"""
from __future__ import annotations

import importlib.util
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from test_folder_watcher_regressions import create_db, load_watcher

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "bin") not in sys.path:
    sys.path.insert(0, str(ROOT / "bin"))

import clm_semantic_embed as sem  # noqa: E402  (real select_pending + guards)

OLD = "2026-11-10T00:00:00+00:00"   # far past the 5-day grace
RECENT = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
NOW = datetime.now(timezone.utc).isoformat()

PROD_DDL = """
CREATE TABLE vector_chunks_semantic (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    chunk_id INTEGER NOT NULL,
    point_id INTEGER,
    embedding BLOB NOT NULL,
    dim INTEGER NOT NULL,
    model_version TEXT,
    created_at TEXT NOT NULL, deleted_at TEXT, deleted_by TEXT,
    deleted_reason TEXT, "model" TEXT, "vector_blob" BLOB,
    UNIQUE(chunk_id, model_version)
);
CREATE INDEX IF NOT EXISTS idx_vcs_chunk_model
    ON vector_chunks_semantic(chunk_id, model_version);
CREATE INDEX IF NOT EXISTS idx_vcs_live_model
    ON vector_chunks_semantic(model_version) WHERE deleted_at IS NULL;
"""


def _load_epoch():
    spec = importlib.util.spec_from_file_location(
        "semantic_epoch_f2_test", ROOT / "bin" / "clm_lib" / "semantic_epoch.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def fw(tmp_path, monkeypatch):
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_PURGE_CURSOR", {})
    monkeypatch.setattr(mod, "_PURGE_T0", None, raising=False)
    monkeypatch.setattr(mod, "purge_deadline", None, raising=False)
    conn = create_db(tmp_path / "librarian.db")
    # the base fixture's semantic table is minimal; recreate the production
    # DDL (measured live 25/11) so BLOB/UNIQUE/trigger behavior is faithful.
    conn.execute("DROP TABLE vector_chunks_semantic")
    conn.executescript(PROD_DDL)
    # ensure_epoch fail-closes without verify_status (semantic_epoch.py:11,130-141);
    # production carries it, the base fixture predates it.
    dp_cols = {r[1] for r in conn.execute("PRAGMA table_info(distilled_points)")}
    if "verify_status" not in dp_cols:
        conn.execute("ALTER TABLE distilled_points ADD COLUMN verify_status TEXT")
    epoch = _load_epoch()
    epoch.ensure_epoch(conn)   # installs the real revision triggers
    assert conn.execute(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='trigger' "
        "AND name LIKE 'semantic_epoch_%'").fetchone()[0] > 0, "epoch contract not installed"
    conn.commit()
    yield mod, conn
    conn.close()


_n = [0]


def _chain(conn, chunk_deleted=False, rt_missing=False):
    """live rt -> dp -> chunk with text; optionally retire chunk / drop rt."""
    _n[0] += 1
    cur = conn.execute(
        "INSERT INTO raw_turns(content_hash, status, source_type) VALUES(?,?,?)",
        ("f2-hash-%d" % _n[0], "done", "conversation"))
    rt = int(cur.lastrowid)
    cur = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id, point) VALUES(?,?)", (rt, _n[0]))
    dp = int(cur.lastrowid)
    cur = conn.execute(
        "INSERT INTO rag_chunks(raw_turn_id, point_id, chunk_text, deleted_at, "
        "deleted_by, deleted_reason) VALUES(?,?,?,?,?,?)",
        (rt, dp, "f2 chunk text %d" % _n[0],
         OLD if chunk_deleted else None,
         "apply_all" if chunk_deleted else None,
         "dedup_parent_removed" if chunk_deleted else None))
    ch = int(cur.lastrowid)
    if rt_missing:
        conn.execute("DELETE FROM raw_turns WHERE id=?", (rt,))
    conn.commit()
    return rt, dp, ch


def _sem(conn, ch, dp=None, deleted_at=None, deleted_by=None, deleted_reason=None):
    cur = conn.execute(
        "INSERT INTO vector_chunks_semantic(chunk_id, point_id, embedding, dim, "
        "model_version, created_at, deleted_at, deleted_by, deleted_reason) "
        "VALUES(?,?,?,?,?,?,?,?,?)",
        (ch, dp, b"\x02" * (sem.DIM * 4), sem.DIM, sem.MODEL_VERSION, OLD,
         deleted_at, deleted_by, deleted_reason))
    conn.commit()
    return int(cur.lastrowid)


def _row(conn, vid):
    return conn.execute("SELECT * FROM vector_chunks_semantic WHERE id=?", (vid,)).fetchone()


def _run(mod, conn):
    conn.commit()
    return mod.hard_purge_semantic_soft_deleted(conn)


def test_1_strip_keeps_tombstone_row_and_frees_blob(fw):
    mod, conn = fw
    rt, dp, ch = _chain(conn)                      # chunk LIVE
    vid = _sem(conn, ch, dp, OLD, "q7_near_dup_merge", "near_duplicate_of:1893")
    out = _run(mod, conn)
    r = _row(conn, vid)
    assert r is not None, "tombstone row must survive"
    assert len(r["embedding"]) == 0
    assert r["deleted_at"] == OLD and r["deleted_by"] == "q7_near_dup_merge"
    assert r["deleted_reason"] == "near_duplicate_of:1893"
    assert r["chunk_id"] == ch and r["dim"] == sem.DIM
    assert out["semantic_stripped"] == 1 and out.get("semantic_deleted", 0) == 0
    assert out["bytes_freed"] == sem.DIM * 4 and out["total"] == 1
    # the live chain is untouched
    assert conn.execute("SELECT deleted_at FROM rag_chunks WHERE id=?", (ch,)).fetchone()[0] is None
    assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=?", (rt,)).fetchone()[0] is None


def test_2_strip_respects_grace(fw):
    mod, conn = fw
    _, dp, ch = _chain(conn)
    vid = _sem(conn, ch, dp, RECENT, "q7_near_dup_merge", "near_duplicate_of:1")
    out = _run(mod, conn)
    assert out["total"] == 0
    assert len(_row(conn, vid)["embedding"]) == sem.DIM * 4


def test_3_strip_idempotent_second_run(fw):
    mod, conn = fw
    _, dp, ch = _chain(conn)
    vid = _sem(conn, ch, dp, OLD, "q7_near_dup_merge", "near_duplicate_of:1")
    assert _run(mod, conn)["semantic_stripped"] == 1
    out2 = _run(mod, conn)
    assert out2["total"] == 0
    assert _row(conn, vid) is not None and len(_row(conn, vid)["embedding"]) == 0


def test_4_delete_non_neardup_behind_deleted_chunk(fw):
    mod, conn = fw
    _, dp, ch = _chain(conn, chunk_deleted=True)
    vid = _sem(conn, ch, dp, OLD, "apply_all", "dedup_parent_removed")
    out = _run(mod, conn)
    assert _row(conn, vid) is None
    assert out["semantic_deleted"] == 1 and out.get("semantic_stripped", 0) == 0


def test_5_delete_rt_missing_cascade(fw):
    mod, conn = fw
    _, dp, ch = _chain(conn, chunk_deleted=True, rt_missing=True)
    vid = _sem(conn, ch, dp, OLD, "muse1", "k37_orphan_cascade")
    out = _run(mod, conn)
    assert _row(conn, vid) is None
    assert out["semantic_deleted"] == 1


def test_6_keep_folder_watcher_rows(fw):
    mod, conn = fw
    _, dp, ch = _chain(conn, chunk_deleted=True)
    vid = _sem(conn, ch, dp, OLD, "folder_watcher", "chunk changed (replaced)")
    out = _run(mod, conn)
    assert out["total"] == 0
    r = _row(conn, vid)
    assert r is not None and len(r["embedding"]) == sem.DIM * 4


def test_7_keep_non_neardup_behind_live_chunk(fw):
    mod, conn = fw
    _, dp, ch = _chain(conn)                       # chunk LIVE
    vid = _sem(conn, ch, dp, OLD, "apply_all", "too short (<15)")
    out = _run(mod, conn)
    assert out["total"] == 0
    assert len(_row(conn, vid)["embedding"]) == sem.DIM * 4


def test_8_live_vectors_never_touched(fw):
    mod, conn = fw
    _, dp, ch = _chain(conn)
    vid = _sem(conn, ch, dp)                       # deleted_at NULL
    out = _run(mod, conn)
    assert out["total"] == 0
    r = _row(conn, vid)
    assert r["deleted_at"] is None and len(r["embedding"]) == sem.DIM * 4


def test_9_no_reembed_select_pending_after_strip(fw):
    mod, conn = fw
    _, dp, ch = _chain(conn)                       # loser: live chunk + tombstone
    _sem(conn, ch, dp, OLD, "q7_near_dup_merge", "near_duplicate_of:1893")
    _, _, ch2 = _chain(conn)                       # control: fresh live chunk
    _run(mod, conn)
    conn.commit()
    pending = {int(r["chunk_id"]) for r in sem.select_pending(conn, sem.MODEL_VERSION)}
    assert ch not in pending, "stripped loser must NOT be re-selected for embedding"
    assert ch2 in pending, "control: a fresh live chunk without vector must be pending"


def test_10_no_reembed_resolved_and_upsert_guards(fw):
    mod, conn = fw
    _, dp, ch = _chain(conn)
    vid = _sem(conn, ch, dp, OLD, "q7_near_dup_merge", "near_duplicate_of:1893")
    _run(mod, conn)
    conn.commit()
    # resolved recheck - exact SQL from clm_semantic_embed.py:864-867
    resolved = conn.execute(
        "SELECT 1 FROM vector_chunks_semantic WHERE chunk_id=? AND model_version=? "
        "AND (deleted_at IS NULL OR deleted_reason LIKE 'near_duplicate%')",
        (ch, sem.MODEL_VERSION)).fetchone()
    assert resolved is not None, "stripped tombstone must still resolve"
    # merge re-disposal upsert - exact statement from :898-913; the
    # near_duplicate guard must block it (rowcount 0, BLOB stays empty).
    cur = conn.execute(
        """
        INSERT INTO vector_chunks_semantic
            (chunk_id, point_id, embedding, dim, model_version, created_at,
             deleted_at, deleted_by, deleted_reason)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(chunk_id, model_version) DO UPDATE SET
            point_id=excluded.point_id, embedding=excluded.embedding,
            dim=excluded.dim, created_at=excluded.created_at,
            deleted_at=excluded.deleted_at, deleted_by=excluded.deleted_by,
            deleted_reason=excluded.deleted_reason
        WHERE vector_chunks_semantic.deleted_at IS NOT NULL
          AND COALESCE(vector_chunks_semantic.deleted_reason, '') NOT LIKE 'near_duplicate%'
        """,
        (ch, dp, b"\x03" * (sem.DIM * 4), sem.DIM, sem.MODEL_VERSION, NOW,
         NOW, "q7_near_dup_merge", "near_duplicate_of:999"))
    assert cur.rowcount == 0
    r = _row(conn, vid)
    assert len(r["embedding"]) == 0 and r["deleted_reason"] == "near_duplicate_of:1893"


def test_11_cursor_and_count_key(fw):
    mod, conn = fw
    _, dp1, ch1 = _chain(conn)
    v1 = _sem(conn, ch1, dp1, OLD, "q7_near_dup_merge", "near_duplicate_of:1")
    _, dp2, ch2 = _chain(conn, chunk_deleted=True)
    v2 = _sem(conn, ch2, dp2, OLD, "muse1", "k37_orphan_cascade")
    _, dp3, ch3 = _chain(conn)
    _sem(conn, ch3, dp3)                           # live: never counted
    key = "hard_purge_semantic_soft_deleted"
    before = mod._purge_remaining_counts(conn)["by_step"][key]
    assert before == 2
    mod._PURGE_CURSOR[key] = v1                    # bound in the step's id space
    assert mod._purge_remaining_counts(conn)["by_step"][key] == 1
    out = _run(mod, conn)
    assert out["total"] == 1 and _row(conn, v1) is not None
    assert len(_row(conn, v1)["embedding"]) == sem.DIM * 4   # below cursor: untouched
    assert _row(conn, v2) is None
    mod._PURGE_CURSOR[key] = 0
    assert mod._purge_remaining_counts(conn)["by_step"][key] == 1
    _run(mod, conn)
    assert mod._purge_remaining_counts(conn)["by_step"][key] == 0


def test_12_epoch_triggers_survive_strip_and_delete(fw):
    mod, conn = fw
    _, dp1, ch1 = _chain(conn)
    v1 = _sem(conn, ch1, dp1, OLD, "q7_near_dup_merge", "near_duplicate_of:1")
    _, dp2, ch2 = _chain(conn, chunk_deleted=True)
    v2 = _sem(conn, ch2, dp2, OLD, "apply_all", "dedup_parent_removed")
    rev0 = conn.execute("SELECT revision FROM semantic_snapshot_epoch WHERE id=1").fetchone()[0]
    _run(mod, conn)
    conn.commit()
    rev1 = conn.execute("SELECT revision FROM semantic_snapshot_epoch WHERE id=1").fetchone()[0]
    assert rev1 > rev0, "strip/delete must bump the epoch like any semantic write"
    # stripped tombstone keeps its per-vector revision row (UPDATE trigger)
    assert conn.execute("SELECT 1 FROM semantic_vector_revision WHERE vector_id=?",
                        (v1,)).fetchone() is not None
    # deleted row's revision entry is cleaned (DELETE trigger)
    assert conn.execute("SELECT 1 FROM semantic_vector_revision WHERE vector_id=?",
                        (v2,)).fetchone() is None


def test_13_uppercase_reason_strips_not_deletes(fw):
    """F2 verify R1 blocking finding: SQLite LIKE 'near_duplicate%' is
    ASCII-case-insensitive, so an uppercase tombstone IS a near-dup; the
    old Python startswith() re-check missed it and DELETEd the row (guard
    signal lost -> chunk re-embeddable). Classification must follow SQL."""
    mod, conn = fw
    _, dp, ch = _chain(conn)                      # chunk LIVE
    vid = _sem(conn, ch, dp, OLD, "q7_near_dup_merge", "NEAR_DUPLICATE_OF:1893")
    out = _run(mod, conn)
    r = _row(conn, vid)
    assert r is not None, "uppercase near-dup tombstone row must survive"
    assert len(r["embedding"]) == 0
    assert r["deleted_reason"] == "NEAR_DUPLICATE_OF:1893"
    assert out["semantic_stripped"] == 1 and out.get("semantic_deleted", 0) == 0


def test_14_mixed_case_reason_strips(fw):
    mod, conn = fw
    _, dp, ch = _chain(conn)
    vid = _sem(conn, ch, dp, OLD, "q7_near_dup_merge", "Near_Duplicate_Of:7")
    out = _run(mod, conn)
    assert _row(conn, vid) is not None and len(_row(conn, vid)["embedding"]) == 0
    assert out["semantic_stripped"] == 1 and out.get("semantic_deleted", 0) == 0


def test_15_like_wildcard_variant_strips_consistent_with_mirror(fw):
    """'_' in LIKE is a single-char wildcard: 'nearXduplicate%' matches too.
    Whatever the count mirror counts as strip backlog, the step must STRIP
    (same predicate, single authority) - never route it to delete_ids."""
    mod, conn = fw
    _, dp, ch = _chain(conn)
    vid = _sem(conn, ch, dp, OLD, "q7_near_dup_merge", "nearXduplicate_of:9")
    key = "hard_purge_semantic_soft_deleted"
    assert mod._purge_remaining_counts(conn)["by_step"][key] == 1
    out = _run(mod, conn)
    assert _row(conn, vid) is not None and len(_row(conn, vid)["embedding"]) == 0
    assert out["semantic_stripped"] == 1 and out.get("semantic_deleted", 0) == 0
    assert mod._purge_remaining_counts(conn)["by_step"][key] == 0


def test_16_case_variants_step_mirror_guard_alignment(fw):
    """End-to-end alignment: uppercase tombstone + delete-eligible row.
    Mirror counts both; step STRIPs the tombstone (row kept, guard still
    resolves via the embed guard's own LIKE) and DELETEs only the other."""
    mod, conn = fw
    _, dp1, ch1 = _chain(conn)
    v1 = _sem(conn, ch1, dp1, OLD, "q7_near_dup_merge", "NEAR_DUPLICATE_OF:42")
    _, dp2, ch2 = _chain(conn, chunk_deleted=True)
    v2 = _sem(conn, ch2, dp2, OLD, "apply_all", "dedup_parent_removed")
    key = "hard_purge_semantic_soft_deleted"
    assert mod._purge_remaining_counts(conn)["by_step"][key] == 2
    out = _run(mod, conn)
    assert out["semantic_stripped"] == 1 and out["semantic_deleted"] == 1
    assert _row(conn, v1) is not None and len(_row(conn, v1)["embedding"]) == 0
    assert _row(conn, v2) is None
    assert mod._purge_remaining_counts(conn)["by_step"][key] == 0
    # the embed guard's resolved recheck (LIKE) still sees the tombstone
    resolved = conn.execute(
        "SELECT 1 FROM vector_chunks_semantic WHERE chunk_id=? AND model_version=? "
        "AND (deleted_at IS NULL OR deleted_reason LIKE 'near_duplicate%')",
        (ch1, sem.MODEL_VERSION)).fetchone()
    assert resolved is not None
    conn.commit()
    pending = {int(r["chunk_id"]) for r in sem.select_pending(conn, sem.MODEL_VERSION)}
    assert ch1 not in pending, "uppercase tombstone must still block re-embed"
