"""Sprint 3 (museR campaign muse-r-fix-toolq-ui-20261029) - B3 regression tests.

/zone/watch (handle_zone_watch) must fail fast with a named error when the DB
is locked, instead of blocking on the store default (60 s) behind the QNIGHT
writer and returning an opaque generic mapping. The handler is driven through
the REAL store.connect -> connect_writer (writer_admission) path against a
throwaway fixture DB; only the late-bound api globals and the containment
delegate are stubbed (the established pattern from
tests/test_ingest_path_boundary.py:216-223; containment itself is by-design
and is not what this unit fixture tests - plan Sprint 3 guardrails).

Measured shapes (step-0 repro, sprints/sprint3_log.md; coordinator decision
option (a): timeout stays 5.0):
  - raw-lock shape:  the SQLite busy term is bounded by T for a read-free
                     write attempt (M1: 5.54 s); through the handler, which
                     SELECTs before INSERT, the stale WAL snapshot raises
                     'database is locked' immediately instead (probe:
                     write-first 5.6 s vs read-first 0.007 s) - either way
                     the typed WATCH_DB_BUSY lands far under the 6.5 s bound
  - admission shape: the writer-admission term is bounded by 2T (connect
                     returns at ~T, the first statement raises WriterBusy
                     at ~2T) -> WATCH_DB_BUSY at ~10 s (M2: 10.03 s)
Assertions use < 6.5 s / < 12 s respectively (machine margin over the
measurements). Live Phase R threshold: < 15 s.
"""
from __future__ import annotations

import contextlib
import os
import sqlite3
import time

# DDL verbatim from bin/clm_lib/schema.py:102-103 (located via search_code
# CREATE TABLE, per plan Sprint 3 guardrails).
ZONES_DDL = (
    "CREATE TABLE zones(name TEXT PRIMARY KEY, description TEXT, "
    "subzones_json TEXT NOT NULL DEFAULT '[]', "
    "auto_update INTEGER NOT NULL DEFAULT 0, "
    "rank INTEGER NOT NULL DEFAULT 9, created_at TEXT NOT NULL)"
)
WATCHED_DDL = (
    "CREATE TABLE watched_folders(path TEXT PRIMARY KEY, db_path TEXT NOT NULL, "
    "zone TEXT NOT NULL, subzone TEXT, recursive INTEGER NOT NULL DEFAULT 1, "
    "auto_delete_after_hours INTEGER, added_at TEXT NOT NULL, last_scanned_at TEXT)"
)
ZONE = "ZWATCH"


def _build_fixture(tmp_path, *, with_watched=True):
    db = tmp_path / "fixture.db"
    conn = sqlite3.connect(str(db))
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute(ZONES_DDL)
        if with_watched:
            conn.execute(WATCHED_DDL)
        conn.execute(
            "INSERT INTO zones(name, description, subzones_json, auto_update, rank, created_at)"
            " VALUES(?, NULL, '[]', 0, 9, '2026-01-01T00:00:00')",
            (ZONE,),
        )
        conn.commit()
    finally:
        conn.close()
    return db


def _real_connect(timeout=60.0):
    # Delegate to the REAL store.connect (which is what routes_write.connect
    # binds to via clm_librarian_api); store.DB_PATH is redirected to the
    # fixture by _wire, so the whole writer_admission path is exercised.
    from clm_lib import store

    return store.connect(timeout=timeout)


@contextlib.contextmanager
def _contained_passthrough(path):
    yield path


def _wire(monkeypatch, tmp_path, *, with_watched=True):
    """Bind handle_zone_watch to the fixture DB through the real connect path."""
    import clm_librarian_api as api
    from clm_lib import ingest_paths, routes_write as routes, store

    db = _build_fixture(tmp_path, with_watched=with_watched)
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes, "connect", _real_connect, raising=False)
    monkeypatch.setattr(routes, "DB_PATH", str(db), raising=False)
    monkeypatch.setattr(store, "DB_PATH", db)
    for name in (
        "clean_space",
        "normalize_subzone",
        "InvalidSubzone",
        "utc_now",
        "register_subzone",
        "invalidate_zone_cache",
    ):
        monkeypatch.setattr(routes, name, getattr(api, name), raising=False)
    monkeypatch.setattr(ingest_paths, "open_directory_contained", _contained_passthrough)
    watch_dir = tmp_path / "watchdir"
    watch_dir.mkdir()
    body = {"name": ZONE.lower(), "path": str(watch_dir)}
    return routes, db, watch_dir, body


def test_zone_watch_raw_lock_returns_watch_db_busy(monkeypatch, tmp_path):
    """Case A (raw-lock shape): a separate raw connection holds BEGIN IMMEDIATE
    + a write on the fixture for the whole handler call (plan lock
    precondition; holder mechanics verbatim from step-0). Measured handler
    behavior (probe_snapshot_sprint3.py, same locked fixture, same real
    store.connect(timeout=5.0)): write-first raises after the 5.6 s busy wait
    (== M1), but read-first - the handler's own BEGIN -> verify SELECT ->
    INSERT order - raises 'database is locked' in ~0.007 s: the WAL read
    snapshot can never upgrade while the holder's uncommitted WAL frames
    stand, so SQLite returns the busy error immediately without invoking the
    busy handler. Pre-fix that instant error surfaced as the opaque generic
    mapping (~0.2 s, no error_name). Post-fix: typed WATCH_DB_BUSY, asserted
    < 6.5 s (the plan criterion; the busy-wait bound itself is M1's)."""
    routes, db, watch_dir, body = _wire(monkeypatch, tmp_path)
    # Holder mechanics aligned verbatim with the step-0 M1 holder (the only
    # arrangement measured to produce the busy wait through store.connect):
    # explicit timeouts + BEGIN IMMEDIATE + a real write inside the txn.
    holder = sqlite3.connect(str(db), timeout=30.0)
    try:
        holder.execute("PRAGMA busy_timeout=30000")
        holder.execute("BEGIN IMMEDIATE")
        holder.execute("UPDATE zones SET description='held' WHERE name=?", (ZONE,))
        start = time.perf_counter()
        result = routes.handle_zone_watch(body)
        elapsed = time.perf_counter() - start
    finally:
        holder.rollback()
        holder.close()
    assert result["ok"] is False
    assert result.get("error_name") == "WATCH_DB_BUSY"
    assert elapsed < 6.5


def test_zone_watch_admission_contention_returns_watch_db_busy(monkeypatch, tmp_path):
    """Case B (admission shape): another real-path connection owns the writer
    admission slot with an open write transaction. The handler's connect
    returns at ~T and its first statement raises WriterBusy at ~2T
    (M2 measured 10.03 s at T=5) -> typed WATCH_DB_BUSY in < 12 s."""
    routes, db, watch_dir, body = _wire(monkeypatch, tmp_path)
    from clm_lib import store

    holder = store.connect(timeout=30.0)
    try:
        holder.execute("BEGIN")
        holder.execute("UPDATE zones SET auto_update=1 WHERE name=?", (ZONE,))
        start = time.perf_counter()
        result = routes.handle_zone_watch(body)
        elapsed = time.perf_counter() - start
    finally:
        holder.rollback()
        holder.close()
    assert result["ok"] is False
    assert result.get("error_name") == "WATCH_DB_BUSY"
    assert elapsed < 12.0


def test_zone_watch_unlocked_success_path_unchanged(monkeypatch, tmp_path):
    """Case C: unlocked fixture -> the success path is byte-identical in shape
    to the pre-fix handler (same payload keys/values, same DB effects)."""
    routes, db, watch_dir, body = _wire(monkeypatch, tmp_path)
    result = routes.handle_zone_watch(body)
    assert result == {
        "ok": True,
        "zone": ZONE,
        "path": os.path.abspath(str(watch_dir)),
        "recursive": True,
        "auto_delete_after_hours": None,
        "auto_update": True,
    }
    check = sqlite3.connect(str(db))
    try:
        row = check.execute(
            "SELECT zone, recursive FROM watched_folders WHERE path=?",
            (os.path.abspath(str(watch_dir)),),
        ).fetchone()
        auto = check.execute(
            "SELECT auto_update FROM zones WHERE name=?", (ZONE,)
        ).fetchone()
    finally:
        check.close()
    assert row == (ZONE, 1)
    assert auto == (1,)


def test_zone_watch_non_lock_operational_error_keeps_generic_mapping(monkeypatch, tmp_path):
    """Case D (discriminator): a NON-lock OperationalError (missing table)
    keeps today's generic mapping - returned by the typed branch itself, with
    no error_name; it must NOT be mislabeled WATCH_DB_BUSY."""
    routes, db, watch_dir, body = _wire(monkeypatch, tmp_path, with_watched=False)
    result = routes.handle_zone_watch(body)
    assert result["ok"] is False
    assert "error_name" not in result
    assert result["error"] == "no such table: watched_folders"
