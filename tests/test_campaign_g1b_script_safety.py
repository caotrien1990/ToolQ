"""G1-B script safety contracts. All database, HTTP, and output paths are isolated."""
from __future__ import annotations

import importlib.util
import json
import sqlite3
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BACKFILL = ROOT / "scripts" / "verify_backfill.py"
HARNESS = ROOT / "bin" / "clm_endpoint_harness_test.py"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_backfill():
    return _load_module("verify_backfill_g1b", BACKFILL)


def _load_harness():
    return _load_module("clm_endpoint_harness_g1b", HARNESS)


def test_verify_backfill_import_is_inert_and_db_is_required(monkeypatch):
    connect_calls = []

    def fail_connect(*args, **kwargs):
        connect_calls.append((args, kwargs))
        raise AssertionError("import must not open SQLite")

    monkeypatch.setattr(sqlite3, "connect", fail_connect)
    backfill = _load_backfill()

    assert connect_calls == []
    with pytest.raises(SystemExit) as error:
        backfill.main([])
    assert error.value.code == 2
    assert connect_calls == []


def test_verify_backfill_uses_readonly_db_and_handles_empty_coverage(tmp_path, monkeypatch, capsys):
    database = tmp_path / "backfill.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE distilled_points (vector_eligible INTEGER, deleted_at TEXT)")
        connection.execute("CREATE TABLE vector_chunks_semantic (deleted_at TEXT)")
        connection.execute("CREATE TABLE rag_chunks (deleted_at TEXT)")

    backfill = _load_backfill()
    original_connect = backfill.sqlite3.connect
    connect_calls = []

    def tracked_connect(*args, **kwargs):
        connect_calls.append((args, kwargs))
        return original_connect(*args, **kwargs)

    monkeypatch.setattr(backfill.sqlite3, "connect", tracked_connect)

    assert backfill.main(["--db", str(database)]) == 0

    output = capsys.readouterr().out
    assert "vector_eligible: 0 total, 0 eligible, 0.0%" in output
    assert "vector_chunks_semantic: 0 / 0 chunks = 0.0%" in output
    assert len(connect_calls) == 1
    uri, = connect_calls[0][0]
    assert uri.startswith("file:")
    assert uri.endswith("?mode=ro")
    assert connect_calls[0][1]["uri"] is True


def test_verify_backfill_missing_db_is_not_created(tmp_path):
    backfill = _load_backfill()
    missing = tmp_path / "missing.sqlite"

    with pytest.raises(sqlite3.OperationalError):
        backfill.main(["--db", str(missing)])

    assert not missing.exists()


def test_verify_backfill_closes_connection_after_query_error(tmp_path, monkeypatch):
    backfill = _load_backfill()

    class BrokenConnection:
        closed = False

        def execute(self, *_args, **_kwargs):
            raise RuntimeError("query failed")

        def close(self):
            self.closed = True

    connection = BrokenConnection()
    monkeypatch.setattr(backfill, "_open_readonly", lambda _path: connection)

    with pytest.raises(RuntimeError, match="query failed"):
        backfill.main(["--db", str(tmp_path / "ignored.sqlite")])

    assert connection.closed is True


def test_harness_default_main_skips_without_http_and_resets_config(monkeypatch):
    harness = _load_harness()
    calls = []

    def fail_request(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("default harness must not call HTTP")

    monkeypatch.setattr(harness, "_request", fail_request)

    assert harness.main([]) == 0
    assert calls == []
    assert harness.QEndpointHarness.run_config is None


def test_harness_rejects_invalid_target_and_existing_output_before_http(tmp_path, monkeypatch):
    harness = _load_harness()
    calls = []
    output = tmp_path / "existing.json"
    output.write_text("existing baseline\n", encoding="utf-8")

    def fail_request(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("invalid CLI state must fail before HTTP")

    monkeypatch.setattr(harness, "_request", fail_request)

    with pytest.raises(SystemExit):
        harness.main(["--live", "--target", "invalid-target", "--output", str(tmp_path / "new.json")])
    with pytest.raises(SystemExit):
        harness.main(["--live", "--target", "127.0.0.1:8082", "--output", str(output)])

    assert calls == []
    assert output.read_text(encoding="utf-8") == "existing baseline\n"
    assert harness.QEndpointHarness.run_config is None


def test_harness_race_on_output_fails_before_http_and_restores_config(tmp_path, monkeypatch):
    harness = _load_harness()
    output = tmp_path / "raced.json"
    original_parse = harness._parse_config
    calls = []

    def parse_then_other_writer(argv):
        config = original_parse(argv)
        output.write_text("created after parsing\n", encoding="utf-8")
        return config

    def fail_request(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("output collision must fail before HTTP")

    monkeypatch.setattr(harness, "_parse_config", parse_then_other_writer)
    monkeypatch.setattr(harness, "_request", fail_request)

    with pytest.raises(FileExistsError):
        harness.main(["--live", "--target", "127.0.0.1:8082", "--output", str(output)])

    assert calls == []
    assert output.read_text(encoding="utf-8") == "created after parsing\n"
    assert harness.QEndpointHarness.run_config is None


def test_harness_live_safe_probes_use_fake_http_and_temp_output(tmp_path, monkeypatch):
    harness = _load_harness()
    output = tmp_path / "baseline.json"
    calls = []

    def fake_request(_config, method, path, body):
        calls.append((method, path, body))
        expected = next(item for item in harness.SAFE_READONLY if item[0] == method and item[1] == path)
        _method, _path, _body, status, key, expect_json = expected
        parsed = {key: True} if expect_json and key is not None else None
        raw = json.dumps(parsed).encode("utf-8") if parsed is not None else b""
        return status, raw, parsed, 1.0, None

    monkeypatch.setattr(harness, "_request", fake_request)

    assert harness.main(["--live", "--target", "127.0.0.1:8082", "--output", str(output)]) == 0

    baseline = json.loads(output.read_text(encoding="utf-8"))
    assert len(calls) == len(harness.SAFE_READONLY)
    assert baseline["totals"]["probed"] == len(harness.SAFE_READONLY)
    assert baseline["totals"]["skipped"] == len(harness.MUTATING_PROBE) + len(harness.UNKNOWN_SKIP)
    assert harness.QEndpointHarness.run_config is None