"""SP-3.2 WI-2 tests: reader-parameter parity across the dashboard
publisher's three inline connection sites.

WI-2 ports the codebase reader standard (store.connect_readonly's
parameter set: PRAGMA busy_timeout per _retrieve_busy_timeout_ms() --
env CLM_RETRIEVE_BUSY_MS, default 1500, clamp [200, 8000] -- and
PRAGMA cache_size -8192) into the publisher's three sqlite3.connect
sites: recent (collect), live_counts (collect), and the
_coverage_zones_compute helper (standalone collect + the publisher's
side computation). Before WI-2 the sites ran timeout=.05 with no
busy_timeout/cache_size pragmas at all.

- T-PARITY-ISSUE: every connection a standalone collect issues
  executes busy_timeout=<standard> and cache_size=-8192, in the
  connect_readonly order (busy_timeout -> query_only -> cache_size),
  and busy_timeout is the FIRST statement executed on the connection
  (the D-1 guard: no statement may ever slip into the window between
  connect() and the busy_timeout PRAGMA, where the connect timeout
  of 50 ms would still rule).
- T-PARITY-PUBLISHER: the side-computation connection opened from the
  Publisher's _refresh_coverage_cache() carries the same pragmas.
- T-ENV: CLM_RETRIEVE_BUSY_MS is honored at all sites; junk env falls
  back to 1500; below-floor env clamps to 200; above-ceiling to 8000.
- T-NODRIFT: the publisher imports store's own function/constant
  (D-2 import decision), so the standard has a single source of truth
  and cannot drift between the modules.
- T-LOCK: functional discrimination on a rollback-journal DB -- a
  reader phase blocked by an external EXCLUSIVE write lock now waits
  and completes (busy_timeout 1500 > lock hold ~0.3 s); before WI-2
  the same phase failed fast with 'database is locked' once the
  50 ms connect timeout expired.
"""
import json
import sqlite3
import threading
import time
from pathlib import Path

import pytest

from clm_lib import dashboard_publisher as dp
from clm_lib import store


def build_scratch(tmp_path, rows=300):
    db = tmp_path / "scratch.db"
    conn = sqlite3.connect(db)
    conn.executescript(
        """
        CREATE TABLE raw_turns (id INTEGER, writer TEXT, session_id TEXT,
            project TEXT, turn_index INTEGER, user_prompt TEXT,
            assistant_response TEXT, status TEXT, created_at TEXT,
            zone TEXT, deleted_at TEXT, source_path TEXT, source_type TEXT,
            source_line_start INTEGER, source_line_end INTEGER);
        CREATE TABLE distilled_points (id INTEGER, raw_turn_id INTEGER,
            subject TEXT, point TEXT, confidence REAL, verify_status TEXT,
            rag_indexed INTEGER, deleted_at TEXT);
        CREATE TABLE rag_chunks (id INTEGER);
        CREATE TABLE vector_chunks (id INTEGER);
        CREATE TABLE zones (name TEXT);
        CREATE TABLE zone_index (zone TEXT, subzone TEXT);
        INSERT INTO zones VALUES ('Z1');
        INSERT INTO zone_index VALUES ('Z1', 'sub');
        """
    )
    conn.executemany(
        "INSERT INTO raw_turns VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [(i, "w", "s", "p", 1, "u" * 20, "a" * 20, "ok", "2026-01-01",
          "Z1", "", "f.py", "file", 1, 2) for i in range(1, rows + 1)],
    )
    conn.executemany(
        "INSERT INTO distilled_points VALUES (?,?,?,?,?,?,?,?)",
        [(i, i, "s", "p", 0.9, "ok", 1, "") for i in range(1, 51)],
    )
    conn.commit()
    conn.close()
    home = tmp_path / "home"
    (home / "metrics").mkdir(parents=True)
    (home / "metrics" / "metrics.json").write_text(json.dumps({
        "db": {"raw_turns": {"rowcount": rows},
               "distilled_points": {"rowcount": 50},
               "rag_chunks": {"rowcount": 0},
               "vector_chunks": {"rowcount": 0}},
        "ts_utc": "2026-10-30T00:00:00Z"}), encoding="utf-8")
    return str(db), str(home / "metrics" / "metrics.json")


class CaptureConn:
    """Delegates to a real connection; records every executed SQL
    string into this connection's own list (per-connection parity)."""

    def __init__(self, real, record):
        object.__setattr__(self, "_real", real)
        object.__setattr__(self, "_record", record)

    def __setattr__(self, name, value):
        if name.startswith("_"):
            object.__setattr__(self, name, value)
        else:
            setattr(self._real, name, value)

    def __getattr__(self, name):
        return getattr(self._real, name)

    def execute(self, sql, *args):
        self._record.append(sql)
        return self._real.execute(sql, *args)


@pytest.fixture()
def capture(monkeypatch):
    """Patch dp's sqlite3.connect so every opened connection records
    its statements; returns the list of per-connection SQL lists, in
    open order."""
    conns = []
    real_connect = sqlite3.connect

    def fake_connect(*args, **kwargs):
        record = []
        conns.append(record)
        return CaptureConn(real_connect(*args, **kwargs), record)

    monkeypatch.setattr(dp.sqlite3, "connect", fake_connect)
    return conns


def _pragma_values(record, name):
    prefix = "PRAGMA " + name + "="
    return [sql[len(prefix):] for sql in record if sql.startswith(prefix)]


def _assert_site_parity(record, busy_ms):
    """One connection's statements carry the reader standard exactly
    once each, in the connect_readonly order."""
    assert _pragma_values(record, "busy_timeout") == [str(busy_ms)], record
    assert _pragma_values(record, "cache_size") == ["-8192"], record
    # D-1 guard: busy_timeout is the first executed statement, so the
    # 50 ms connect timeout never governs any lock-touching statement.
    assert record[0].startswith("PRAGMA busy_timeout="), record
    i_busy = next(i for i, s in enumerate(record)
                  if s.startswith("PRAGMA busy_timeout="))
    i_qo = record.index("PRAGMA query_only=ON")
    i_cache = next(i for i, s in enumerate(record)
                   if s.startswith("PRAGMA cache_size="))
    assert i_busy < i_qo < i_cache, record


def test_parity_issue_standalone_collect(tmp_path, capture, monkeypatch):
    monkeypatch.delenv("CLM_RETRIEVE_BUSY_MS", raising=False)
    db, metrics = build_scratch(tmp_path)
    capture.clear()  # the scratch build's own connection is not a site
    out = dp.collect(db, metrics, budget=5.0)
    assert out["errors"] == []
    # Standalone collect opens exactly three connections, in order:
    # recent, live_counts, coverage/zones helper.
    assert len(capture) == 3, capture
    markers = ["FROM raw_turns ORDER BY id DESC", "COUNT(*)",
               "SELECT name FROM zones"]
    for record, marker in zip(capture, markers):
        _assert_site_parity(record, 1500)
        assert any(marker in sql for sql in record), (marker, record)


def test_parity_publisher_side_computation(tmp_path, capture, monkeypatch):
    monkeypatch.delenv("CLM_RETRIEVE_BUSY_MS", raising=False)
    db, metrics = build_scratch(tmp_path)
    pub = dp.Publisher(db, metrics, interval=3600)
    capture.clear()  # ignore any connection the constructor may open
    pub.refresh()
    # Publisher-mode collect: recent + live_counts only (coverage is
    # served from the not-yet-filled cache -- no helper connection).
    assert len(capture) == 2, capture
    pub._refresh_coverage_cache()
    # The side computation opens the third (helper) connection.
    assert len(capture) == 3, capture
    for record in capture:
        _assert_site_parity(record, 1500)


def test_env_override_clamp_and_fallback(tmp_path, capture, monkeypatch):
    db, metrics = build_scratch(tmp_path)
    cases = [("2500", 2500), ("junk", 1500), ("50", 200), ("99999", 8000)]
    for raw, expected in cases:
        capture.clear()
        monkeypatch.setenv("CLM_RETRIEVE_BUSY_MS", raw)
        out = dp.collect(db, metrics, budget=5.0)
        assert out["errors"] == []
        assert len(capture) == 3
        for record in capture:
            assert _pragma_values(record, "busy_timeout") == [str(expected)], \
                (raw, record)


def test_imported_standard_is_store_original(monkeypatch):
    # D-2 (import): the publisher uses store's own objects -- identity,
    # not a copy -- so env name, default and clamp live in one place.
    assert dp._retrieve_busy_timeout_ms is store._retrieve_busy_timeout_ms
    assert dp._CACHE_SIZE == store._CACHE_SIZE == -8192
    monkeypatch.delenv("CLM_RETRIEVE_BUSY_MS", raising=False)
    assert dp._retrieve_busy_timeout_ms() == 1500
    monkeypatch.setenv("CLM_RETRIEVE_BUSY_MS", "2500")
    assert dp._retrieve_busy_timeout_ms() == 2500


def test_lock_wait_functional(tmp_path):
    db, metrics = build_scratch(tmp_path)
    # Rollback-journal DB (never WAL): an EXCLUSIVE lock blocks even
    # mode=ro readers, which is the contention the busy timeout is for.
    # The holder connection is created and used inside its own thread
    # (sqlite3 connections are thread-affine).
    locked = threading.Event()
    released = threading.Event()

    def hold_and_release():
        holder = sqlite3.connect(db)
        holder.isolation_level = None
        holder.execute("BEGIN EXCLUSIVE")
        locked.set()
        time.sleep(0.3)
        try:
            holder.execute("ROLLBACK")
        finally:
            holder.close()
            released.set()

    holder_thread = threading.Thread(target=hold_and_release)
    holder_thread.start()
    try:
        assert locked.wait(timeout=5)
        # In-test control: while the lock is held, an impatient reader
        # (timeout=0, the pre-WI-2 shape modulo 50 ms) is refused at
        # once -- the lock really bites, so a passing collect below
        # must have waited it out on the busy timeout.
        probe = sqlite3.connect(Path(db).resolve().as_uri() + "?mode=ro",
                                uri=True, timeout=0)
        try:
            with pytest.raises(sqlite3.OperationalError):
                probe.execute("SELECT count(*) FROM raw_turns").fetchone()
        finally:
            probe.close()
        t0 = time.monotonic()
        out = dp.collect(db, metrics, budget=5.0)
        elapsed = time.monotonic() - t0
    finally:
        holder_thread.join(timeout=5)
    assert released.is_set()
    # Post-WI-2: the recent phase waited ~0.3 s for the lock and then
    # completed. Pre-WI-2 it failed fast: 'recent:OperationalError'
    # (database is locked) after ~50 ms.
    assert out["errors"] == [], out["errors"]
    assert len(out["recent_raw_turns"]) > 0
    assert elapsed >= 0.25, elapsed
