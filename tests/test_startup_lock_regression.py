from __future__ import annotations

import http.client
from http.server import BaseHTTPRequestHandler
import importlib
import importlib.util
import socket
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


@pytest.fixture(autouse=True)
def isolated_startup_reader(monkeypatch, tmp_path):
    # Both factories must be isolated: startup now proves readiness read-only.
    db = tmp_path / "startup.db"
    db.touch()
    monkeypatch.setattr(API, "DB_PATH", db)
    monkeypatch.setattr(API, "connect_readonly", FakeConnection)
    monkeypatch.setattr(API, "subzone_taxonomy", lambda _conn: {})

def test_startup_defers_locked_refresh_when_schema_is_ready(monkeypatch) -> None:
    conn = FakeConnection()
    events: list[dict] = []
    taxonomy_calls: list[bool] = []
    monkeypatch.setattr(API, "connect", lambda **_kwargs: conn)
    monkeypatch.setattr(API, "_api_schema_ready", lambda _conn: True)
    monkeypatch.setattr(
        API,
        "refresh_rule_bridge",
        lambda _conn: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked")),
    )
    monkeypatch.setattr(API, "subzone_taxonomy", lambda _conn: taxonomy_calls.append(True))
    monkeypatch.setattr(API, "log_event", events.append)

    status = API._prepare_startup_database()

    assert status == "rule_bridge_deferred"
    assert conn.rolled_back is True
    assert conn.closed is True
    assert not any("busy_timeout" in sql.lower() for sql in conn.statements)
    assert taxonomy_calls == [True]
    assert events == [{
        "kind": "startup_rule_bridge_deferred",
        "error_name": "OperationalError",
        "reason": "database_locked",
    }]


def test_startup_does_not_hide_non_lock_database_error(monkeypatch) -> None:
    conn = FakeConnection()
    monkeypatch.setattr(API, "connect", lambda **_kwargs: conn)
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
    monkeypatch.setattr(API, "connect", lambda **_kwargs: conn)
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
    assert API.ToolQHTTPServer.allow_reuse_address is False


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


def _assert_duplicate_bind_refused(port):
    duplicate = None
    try:
        try:
            duplicate = API.ToolQHTTPServer(("127.0.0.1", port), API.Handler)
        except OSError as exc:
            assert exc.errno is not None or getattr(exc, "winerror", None) is not None, (
                f"bind refused without error code: errno={exc.errno}, winerror={getattr(exc, 'winerror', None)}"
            )
        else:
            pytest.fail("duplicate listener bound silently: errno=None, winerror=None")
    finally:
        if duplicate is not None:
            duplicate.server_close()


def test_http_server_rejects_another_server_on_its_port():
    server = API.ToolQHTTPServer(("127.0.0.1", 0), API.Handler)
    try:
        _assert_duplicate_bind_refused(server.server_port)
    finally:
        server.server_close()


def test_http_server_rejects_port_owned_by_legacy_reuse_listener():
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        _assert_duplicate_bind_refused(listener.getsockname()[1])
    finally:
        listener.close()


def test_http_server_socket_does_not_enable_reuse_address():
    server = API.ToolQHTTPServer(("127.0.0.1", 0), API.Handler)
    try:
        assert server.socket.getsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR) == 0
    finally:
        server.server_close()


def test_http_server_rebinds_immediately_after_serving_and_closing():
    class MinimalHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            body = b"ready"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            if self.headers.get("Connection", "").lower() == "close":
                self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
            self.wfile.flush()

        def log_message(self, format, *args):
            pass

    server = API.ToolQHTTPServer(("127.0.0.1", 0), MinimalHandler)
    port = server.server_port
    worker = threading.Thread(target=lambda: server.serve_forever(poll_interval=0.01), daemon=True)
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    replacement = None
    started = False
    try:
        worker.start()
        started = True
        for index in range(3):
            headers = {"Connection": "close"} if index == 0 else {}
            connection.request("GET", "/", headers=headers)
            response = connection.getresponse()
            assert response.status == 200 and response.read() == b"ready"
            if index == 0:
                assert response.getheader("Connection") == "close"
        connection.close()
        server.shutdown()
        worker.join(timeout=30)
        assert not worker.is_alive()
        server.server_close()
        # The first bind must work even after the server actively closed a connection.
        replacement = API.ToolQHTTPServer(("127.0.0.1", port), MinimalHandler)
        assert replacement.server_port == port
    finally:
        connection.close()
        if started and worker.is_alive():
            server.shutdown()
            worker.join(timeout=30)
        server.server_close()
        if replacement is not None:
            replacement.server_close()
