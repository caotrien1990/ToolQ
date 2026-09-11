from __future__ import annotations

import importlib
import importlib.util
import sqlite3
import sys
import threading
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))
SPEC = importlib.util.spec_from_file_location("toolq_api_startup_lock_test", BIN / "clm_librarian_api.py")
assert SPEC and SPEC.loader
API = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = API
SPEC.loader.exec_module(API)
GRAPH = importlib.import_module("graph_bridge")


class FakeConnection:
    def __init__(self) -> None:
        self.statements: list[str] = []
        self.rolled_back = False
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        return False

    def execute(self, statement: str):
        self.statements.append(statement)
        return self

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None:
        self.closed = True


def test_startup_defers_locked_refresh_when_schema_is_ready(monkeypatch) -> None:
    conn = FakeConnection()
    events: list[dict] = []
    taxonomy_calls: list[bool] = []
    monkeypatch.setattr(API, "connect", lambda: conn)
    monkeypatch.setattr(API, "_api_schema_ready", lambda _conn: True)
    monkeypatch.setattr(
        API,
        "refresh_rule_bridge",
        lambda _conn: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked")),
    )
    monkeypatch.setattr(API, "subzone_taxonomy", lambda _conn: taxonomy_calls.append(True))
    monkeypatch.setattr(API, "log_event", events.append)

    status = API._prepare_startup_database()

    assert status == "migration_deferred"
    assert conn.rolled_back is True
    assert conn.closed is True
    assert "PRAGMA busy_timeout=30000" in conn.statements
    assert "PRAGMA busy_timeout=3000" not in conn.statements
    assert taxonomy_calls == [True]
    assert events == [{
        "kind": "startup_migration_deferred",
        "error_name": "OperationalError",
        "reason": "database_locked",
    }]


def test_startup_does_not_hide_non_lock_database_error(monkeypatch) -> None:
    conn = FakeConnection()
    monkeypatch.setattr(API, "connect", lambda: conn)
    monkeypatch.setattr(API, "_api_schema_ready", lambda _conn: True)
    monkeypatch.setattr(
        API,
        "refresh_rule_bridge",
        lambda _conn: (_ for _ in ()).throw(sqlite3.OperationalError("disk I/O error")),
    )

    with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
        API._prepare_startup_database()


def test_startup_fails_if_migration_does_not_complete_schema(monkeypatch) -> None:
    conn = FakeConnection()
    checks = iter([False, False])
    monkeypatch.setattr(API, "connect", lambda: conn)
    monkeypatch.setattr(API, "_api_schema_ready", lambda _conn: next(checks))
    monkeypatch.setattr(API, "ensure_api_tables", lambda _conn: None)
    monkeypatch.setattr(API, "ensure_filter_schema", lambda _conn: None)

    with pytest.raises(RuntimeError, match="schema remains incomplete"):
        API._prepare_startup_database()


def test_completed_zone_migration_skips_raw_turn_backfill() -> None:
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE raw_turns (
            id INTEGER PRIMARY KEY,
            writer TEXT,
            zone TEXT,
            source_type TEXT,
            created_at TEXT
        );
        CREATE TABLE zone_index (
            raw_turn_id INTEGER NOT NULL,
            zone TEXT NOT NULL,
            subzone TEXT,
            ingested_at TEXT NOT NULL,
            PRIMARY KEY(raw_turn_id, zone)
        );
        CREATE TABLE schema_versions (
            version INTEGER PRIMARY KEY,
            applied_at TEXT NOT NULL
        );
        INSERT INTO schema_versions(version, applied_at)
        VALUES(2026062801, 'already-applied');
        """
    )
    traced: list[str] = []
    conn.set_trace_callback(traced.append)

    API.ensure_api_tables(conn)

    statements = "\n".join(traced)
    assert "UPDATE raw_turns SET" not in statements
    assert "SELECT id, COALESCE(NULLIF(TRIM(zone)" not in statements
    conn.close()


def test_http_server_backlog_handles_normal_short_bursts() -> None:
    assert API.ToolQHTTPServer.request_queue_size >= 64
    assert API.ToolQHTTPServer.daemon_threads is True
    assert API.ToolQHTTPServer.allow_reuse_address is True


def _reset_graph_circuit() -> None:  # type: ignore[reportAttributeAccessIssue]
    GRAPH._CIRCUIT_OPEN_UNTIL = 0.0  # type: ignore[reportAttributeAccessIssue]
    GRAPH._PROBE_ACTIVE = False  # type: ignore[reportAttributeAccessIssue]


def test_graph_bridge_circuit_blocks_repeated_timeouts(monkeypatch, capsys) -> None:
    _reset_graph_circuit()
    calls: list[bool] = []
    monkeypatch.setattr(GRAPH, "GRAPH_BRIDGE_COOLDOWN_S", 30.0)

    def fail(*_args, **_kwargs):
        calls.append(True)
        raise TimeoutError("timed out")

    monkeypatch.setattr(GRAPH.urllib.request, "urlopen", fail)

    assert GRAPH._post("/api/graph/query", {"query": "one"}, 0.01) is None
    assert GRAPH._post("/api/graph/query", {"query": "two"}, 0.01) is None
    assert calls == [True]
    assert capsys.readouterr().err.count("request failed") == 1


def test_graph_bridge_single_flight_rejects_parallel_probe(monkeypatch) -> None:
    _reset_graph_circuit()
    # Recovery probes are single-flight; healthy requests may overlap.
    monkeypatch.setattr(GRAPH, "_CIRCUIT_OPEN_UNTIL", 1.0)
    started = threading.Event()
    release = threading.Event()
    calls: list[bool] = []
    results: list[object] = []

    def blocked(*_args, **_kwargs):
        calls.append(True)
        started.set()
        assert release.wait(2.0)
        raise TimeoutError("timed out")

    monkeypatch.setattr(GRAPH.urllib.request, "urlopen", blocked)
    worker = threading.Thread(
        target=lambda: results.append(
            GRAPH._post("/api/graph/query", {"query": "one"}, 0.01)
        )
    )
    worker.start()
    assert started.wait(1.0)

    assert GRAPH._post("/api/graph/query", {"query": "parallel"}, 0.01) is None
    assert calls == [True]
    release.set()
    worker.join(2.0)
    assert not worker.is_alive()
    assert results == [None]


def test_graph_bridge_success_closes_circuit(monkeypatch) -> None:
    _reset_graph_circuit()

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self, *_args):
            return b'{"results": []}'

    monkeypatch.setattr(GRAPH.urllib.request, "urlopen", lambda *_a, **_k: Response())

    assert GRAPH._post("/api/graph/query", {"query": "ok"}, 0.01) == {"results": []}
    assert GRAPH._CIRCUIT_OPEN_UNTIL == 0.0
    assert GRAPH._PROBE_ACTIVE is False
