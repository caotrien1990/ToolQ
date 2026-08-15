"""Regression tests for the model_registry metadata table (ToolQ #8).

Why these tests exist
---------------------
Pre-2026080801 there was no canonical place in librarian.db pinning the
deployment embedding/reranker model id. The benchmark harness
(``bench_second_brain_v1.detect_model_id``) resorted to probing random
key/value tables (``meta``, ``settings``) and always fell through to
``"unknown-not-recorded-in-db"``, so the manifest could not actually
pin which model produced the numbers being compared across runs.

The fix introduces a canonical ``model_registry`` table + seed. These
tests run against *fixture* DB copies only -- never against the production
librarian.db -- so the migration stays "forward-only and provable" before
it is green-lit for live data.

Invariants covered
------------------
1. ensure_schema on a FRESH DB creates model_registry and seeds exactly the
   three canonical roles (embedding / reranker / sparse) with the expected
   BGE-M3 ids.
2. ensure_schema is idempotent: calling it twice inserts zero additional
   rows and preserves any operator-overridden values.
3. Pre-migration DBs (with no model_registry table) can still be OPENED
   and still have their rows readable: a fresh ensure_schema call brings
   them forward without losing data.
4. read_model_set + format_model_set_for_manifest produce a deterministic
   string that the benchmark harness's own probe (``detect_model_id``)
   produces byte-identically. This pins the cross-repo contract.
5. record_model overwrites existing rows (used by operators when the
   deployment model is actually swapped).
"""
from __future__ import annotations

import importlib.util
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.schema import SCHEMA_VERSION, ensure_schema
from clm_lib import model_meta


# FixQ-2620 (ISSUE-05): this pointed at a scratch directory outside the repo
# (D:/BR/ToolQ_distill) that no longer exists, so three tests failed on import
# regardless of product behaviour. The harness lives in the repository.
HARNESS_PATH = ROOT / "benchmark" / "bench_second_brain_v1.py"
EXPECTED_CANONICAL = (
    "embedding=BAAI/bge-m3@bge-m3-q8/dim=1024;"
    "reranker=BAAI/bge-reranker-v2-m3;"
    "sparse=BAAI/bge-m3@bge-m3-q8"
)


def _open(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    return conn


def _load_harness_detect_model_id():
    """Load bench_second_brain_v1.detect_model_id without requiring its parent
    dir on sys.path -- it is deployed inside TOOLQ_DISTILL, not ToolQ."""
    spec = importlib.util.spec_from_file_location(
        "_bench_second_brain_v1_for_test", HARNESS_PATH
    )
    assert spec and spec.loader, f"cannot load harness at {HARNESS_PATH}"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.detect_model_id


def test_ensure_schema_creates_model_registry_table(tmp_path):
    db_path = tmp_path / "fresh.db"
    conn = _open(db_path)
    try:
        ensure_schema(conn)
        assert model_meta.model_registry_present(conn), (
            "ensure_schema must create the model_registry table; "
            "without it, benchmark manifest model_id is always unknown."
        )
    finally:
        conn.close()


def test_ensure_schema_seeds_exact_canonical_model_set(tmp_path):
    db_path = tmp_path / "fresh.db"
    conn = _open(db_path)
    try:
        ensure_schema(conn)
        rows = list(
            conn.execute(
                "SELECT role, model_id, model_version, dim FROM model_registry"
                " ORDER BY role"
            )
        )
        assert len(rows) == 3, (
            f"seed must insert exactly 3 roles (embedding/reranker/sparse); "
            f"got {len(rows)} rows: {rows!r}"
        )
        by_role = {r["role"]: r for r in rows}
        assert by_role["embedding"]["model_id"] == "BAAI/bge-m3"
        assert by_role["embedding"]["dim"] == 1024
        assert by_role["reranker"]["model_id"] == "BAAI/bge-reranker-v2-m3"
        assert by_role["sparse"]["model_id"] == "BAAI/bge-m3"
        # recorded_at seeded; build_time left NULL until operator flips it
        assert all(r["role"] for r in rows)
    finally:
        conn.close()


def test_ensure_schema_is_idempotent_and_preserves_overrides(tmp_path):
    db_path = tmp_path / "warm.db"
    conn = _open(db_path)
    try:
        ensure_schema(conn)
        first = conn.execute(
            "SELECT COUNT(*) FROM model_registry"
        ).fetchone()[0]
        # Operator overrides embedding row -- a REAL swap must survive
        model_meta.record_model(
            conn,
            "embedding",
            "BAAI/bge-m3",
            model_version="bge-m3-q8-v2",
            dim=1024,
            build_time="2026-08-08T00:00:00Z",
            notes="operator-swap",
        )
        # Re-run migration; must not insert or overwrite.
        ensure_schema(conn)
        second = conn.execute(
            "SELECT COUNT(*) FROM model_registry"
        ).fetchone()[0]
        assert first == 3
        assert second == 3, (
            "ensure_schema must not insert duplicate model_registry rows; "
            "idempotency is what makes the migration safe to ship."
        )
        row = conn.execute(
            "SELECT model_version, build_time, notes FROM model_registry"
            " WHERE role='embedding'"
        ).fetchone()
        assert row["model_version"] == "bge-m3-q8-v2"
        assert row["build_time"] == "2026-08-08T00:00:00Z"
        assert row["notes"] == "operator-swap"
    finally:
        conn.close()


def test_pre_migration_db_opens_and_migrates_forward(tmp_path):
    """A DB created WITHOUT the new table must still open under new code and
    be brought forward by ensure_schema without losing user data."""
    db_path = tmp_path / "old.db"
    conn = _open(db_path)
    try:
        # Build a "pre-migration" DB by hand: only the old tables plus data.
        conn.execute(
            "CREATE TABLE schema_versions(version INTEGER PRIMARY KEY,"
            " applied_at TEXT NOT NULL)"
        )
        conn.execute(
            "INSERT INTO schema_versions(version, applied_at)"
            " VALUES(2026072901, '2026-07-29T00:00:00Z')"
        )
        conn.execute(
            "CREATE TABLE raw_turns(id INTEGER PRIMARY KEY AUTOINCREMENT,"
            " writer TEXT NOT NULL, session_id TEXT NOT NULL, project TEXT,"
            " source_path TEXT NOT NULL, source_line_start INTEGER NOT NULL"
            " DEFAULT 0, source_line_end INTEGER NOT NULL DEFAULT 0,"
            " source_user_id TEXT, source_assistant_id TEXT, turn_index"
            " INTEGER NOT NULL DEFAULT 0, user_timestamp TEXT,"
            " assistant_timestamp TEXT, user_prompt TEXT NOT NULL DEFAULT '',"
            " assistant_response TEXT NOT NULL DEFAULT '',"
            " prompt_sha256 TEXT NOT NULL DEFAULT '',"
            " response_sha256 TEXT NOT NULL DEFAULT '',"
            " content_hash TEXT NOT NULL UNIQUE, redacted INTEGER NOT NULL"
            " DEFAULT 0, status TEXT NOT NULL DEFAULT 'captured',"
            " created_at TEXT NOT NULL, zone TEXT DEFAULT 'Z3',"
            " source_type TEXT DEFAULT 'manual', deleted_at TEXT,"
            " deleted_by TEXT, deleted_reason TEXT)"
        )
        conn.execute(
            "INSERT INTO raw_turns(writer, session_id, source_path,"
            " content_hash, created_at) VALUES('codex','s','f','h','now')"
        )
        assert not model_meta.model_registry_present(conn)
        # Forward migration:
        ensure_schema(conn)
        assert model_meta.model_registry_present(conn), (
            "Pre-migration DBs must be brought forward by ensure_schema; "
            "otherwise the migration breaks operator rollouts."
        )
        # Old data must be intact:
        row = conn.execute(
            "SELECT writer, session_id FROM raw_turns"
        ).fetchone()
        assert row["writer"] == "codex" and row["session_id"] == "s"
        # And the version rows record BOTH the original and the new version:
        versions = [
            r[0] for r in conn.execute(
                "SELECT version FROM schema_versions ORDER BY version"
            )
        ]
        assert 2026072901 in versions
        assert SCHEMA_VERSION in versions
    finally:
        conn.close()


def test_read_model_set_format_matches_harness_probe(tmp_path):
    """The string written into the benchmark manifest must be produced the
    same way by the ToolQ helper and by the standalone harness probe -- if
    they diverge, manifests will disagree depending on which tool wrote
    them and the pinning guarantee is lost."""
    db_path = tmp_path / "fixture.db"
    conn = _open(db_path)
    try:
        ensure_schema(conn)
        toolq_render = model_meta.format_model_set_for_manifest(
            model_meta.read_model_set(conn)
        )
        detect_model_id = _load_harness_detect_model_id()
        harness_render = detect_model_id(conn)
        assert toolq_render == EXPECTED_CANONICAL, (
            f"ToolQ-side render drifted: {toolq_render!r}"
        )
        assert harness_render == toolq_render, (
            f"Harness render {harness_render!r} disagrees with ToolQ-side "
            f"render {toolq_render!r}; the cross-repo contract is broken."
        )
    finally:
        conn.close()


def test_pre_migration_harness_probe_falls_back(tmp_path):
    """On a DB with no model_registry table, fresh probes must still return
    the sentinel, not crash -- benchmarks on stale DBs must not break."""
    db_path = tmp_path / "stale.db"
    conn = _open(db_path)
    try:
        conn.execute("CREATE TABLE dummy(x INTEGER)")
        detect_model_id = _load_harness_detect_model_id()
        assert detect_model_id(conn) == "unknown-not-recorded-in-db"
    finally:
        conn.close()


def test_record_model_overrides_seed_and_shows_in_manifest(tmp_path):
    """record_model() is the operator lever for a real deployment swap; the
    next benchmark manifest must reflect the new id."""
    db_path = tmp_path / "swap.db"
    conn = _open(db_path)
    try:
        ensure_schema(conn)
        model_meta.record_model(
            conn,
            "reranker",
            "BAAI/bge-reranker-v2-m3-plus",
            build_time="2026-08-08T01:00:00Z",
        )
        rendered = model_meta.format_model_set_for_manifest(
            model_meta.read_model_set(conn)
        )
        assert "reranker=BAAI/bge-reranker-v2-m3-plus" in rendered, (
            f"operator override missing from manifest render: {rendered}"
        )
        # Harness sees the same:
        detect_model_id = _load_harness_detect_model_id()
        assert detect_model_id(conn) == rendered
    finally:
        conn.close()
