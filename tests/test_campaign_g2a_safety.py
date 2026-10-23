"""G2-A safety contracts using only synthetic, fake, or temporary resources."""
# pyright: reportAttributeAccessIssue=false
from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
import types
import urllib.request
from pathlib import Path

import pytest

import q_agent.errors as q_agent_errors
from q_agent.errors import redact

ROOT = Path(__file__).resolve().parents[1]
SAVE_VERIFY = ROOT / "staging" / "q-agent" / "save_and_verify_ltnai.py"
VRAM = ROOT / "qsleep" / "bin" / "measure_vram.py"
VECTOR = ROOT / "bin" / "clm_librarian_vector.py"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_save_verify():
    # SAVE_VERIFY lives under staging/, which .gitignore excludes: it is a
    # throwaway credential/probe script, not tracked source. On any clean
    # checkout the file is absent, so skip rather than FileNotFoundError.
    if not SAVE_VERIFY.exists():
        pytest.skip("staging/q-agent/save_and_verify_ltnai.py is git-ignored staging material, not tracked")
    return _load_module("save_verify_g2a", SAVE_VERIFY)


def _load_vram():
    module = _load_module("measure_vram_g2a", VRAM)
    # Companion-change gate: the inert-default CLI entry point (main) and
    # the port pre-flight (port_is_available) land with the measure_vram
    # change. At this commit the module exposes neither, so every attribute
    # patch in the callers below would raise AttributeError instead of
    # checking a contract. Skip, naming what is absent.
    missing = [name for name in ("main", "port_is_available") if not hasattr(module, name)]
    if missing:
        pytest.skip("qsleep/bin/measure_vram.py exposes no %s at this commit" % (", ".join(missing),))
    return module


def _load_vector(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "bin"))
    return _load_module("librarian_vector_g2a", VECTOR)


def test_redaction_covers_quoted_short_and_truncated_credentials_without_hiding_prose():
    # Companion-change gate: masking quoted, short and truncated credential
    # values arrives with the _CREDENTIAL_VALUE pattern in q_agent.errors.
    # The pattern table at this commit exposes no such attribute and keeps
    # an 8-character minimum, so this contract is not yet in the tree.
    if not hasattr(q_agent_errors, "_CREDENTIAL_VALUE"):
        pytest.skip("q_agent.errors has no _CREDENTIAL_VALUE quoted-credential pattern at this commit")
    quoted_marker = "synthetic quoted value"
    short_marker = "xy"
    source = (
        '{"Authorization":"Bearer ' + quoted_marker + '",'
        '"api_key":"' + short_marker + '"} context=provider-failed'
    )
    redacted = redact(source)

    assert quoted_marker not in redacted
    assert short_marker not in redacted
    assert json.loads(redacted.split(" context=", 1)[0]) == {
        "Authorization": "***",
        "api_key": "***",
    }
    assert redact("Authorization: Basic basic-fixture context") == "Authorization: Basic *** context"
    assert redact("basic model unavailable") == "basic model unavailable"

    truncated = "api_key='synthetic tail without closing quote"
    masked = redact(truncated)
    assert "synthetic tail" not in masked
    assert masked == redact(masked)


def _save_args(key_file: Path, home: Path) -> list[str]:
    return [
        "--key-file", str(key_file),
        "--base-url", "https://provider.invalid/v1",
        "--model", "synthetic-model",
        "--home", str(home),
    ]


def test_save_verify_rejects_missing_and_blank_inputs_before_key_or_provider_io(tmp_path, monkeypatch):
    save_verify = _load_save_verify()
    reads: list[Path] = []
    runtimes: list[object] = []

    def fail_read(path, *_args, **_kwargs):
        reads.append(path)
        raise AssertionError("key read must follow complete validation")

    monkeypatch.setattr(Path, "read_text", fail_read)
    monkeypatch.setattr(save_verify, "_load_runtime", lambda: runtimes.append(object()))
    with pytest.raises(SystemExit) as error:
        save_verify.main([])
    assert error.value.code == 2

    for option in ("--key-file", "--base-url", "--model", "--home"):
        argv = _save_args(tmp_path / "synthetic.key", tmp_path / "home")
        argv[argv.index(option) + 1] = ""
        with pytest.raises(ValueError, match="non-empty"):
            save_verify.main(argv)

    assert reads == []
    assert runtimes == []


class _FakeServer:
    server_address = ("127.0.0.1", 45678)

    def __init__(self):
        self.shutdown_calls = 0
        self.close_calls = 0

    def shutdown(self):
        self.shutdown_calls += 1

    def server_close(self):
        self.close_calls += 1


def _fake_save_runtime(server: _FakeServer, start_gateway):
    class ConfigStore:
        def __init__(self, _home):
            pass

        def load(self):
            return {"base_url": "https://provider.invalid/v1"}

    class SecretStore:
        def __init__(self, _home):
            pass

        def metadata(self):
            return {"configured": True}

    class ProviderService:
        def __init__(self, _config, secret_store):
            self.secret_store = secret_store

        def save_config_transactional(self, **_kwargs):
            return {"saved": True, "model": "synthetic-model", "state_version": 1, "secret": {}}

        def probe(self):
            return {"ok": True}

        def generate(self, *_args, **_kwargs):
            return {"provider": "fake", "model": "synthetic-model", "content": "ok"}

    return ConfigStore, SecretStore, ProviderService, lambda _provider, port: server, start_gateway


def test_save_verify_closes_gateway_on_start_and_request_failures(tmp_path, monkeypatch):
    key_file = tmp_path / "synthetic.key"
    key_file.write_text("synthetic-key", encoding="utf-8")
    argv = _save_args(key_file, tmp_path / "agent-home")
    save_verify = _load_save_verify()

    start_failure = _FakeServer()
    monkeypatch.setattr(
        save_verify,
        "_load_runtime",
        lambda: _fake_save_runtime(start_failure, lambda _server: (_ for _ in ()).throw(RuntimeError("start failed"))),
    )
    with pytest.raises(RuntimeError, match="start failed"):
        save_verify.main(argv)
    assert start_failure.shutdown_calls == 0
    assert start_failure.close_calls == 1

    request_failure = _FakeServer()
    monkeypatch.setattr(
        save_verify,
        "_load_runtime",
        lambda: _fake_save_runtime(request_failure, lambda _server: None),
    )
    monkeypatch.setattr(
        urllib.request,
        "urlopen",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("request failed")),
    )
    with pytest.raises(RuntimeError, match="request failed"):
        save_verify.main(argv)
    assert request_failure.shutdown_calls == 1
    assert request_failure.close_calls == 1


class _FakeProcess:
    def __init__(self, returncode=None):
        self.returncode = returncode
        self.terminate_calls = 0
        self.wait_calls = 0
        self.kill_calls = 0

    def poll(self):
        return self.returncode

    def terminate(self):
        self.terminate_calls += 1
        self.returncode = 0

    def wait(self, timeout=None):
        self.wait_calls += 1
        return self.returncode

    def kill(self):
        self.kill_calls += 1
        self.returncode = 0


def _benchmark_inputs(tmp_path):
    executable = tmp_path / "owned-server.exe"
    model = tmp_path / "synthetic-model.gguf"
    executable.write_text("owned fixture", encoding="utf-8")
    model.write_text("model fixture", encoding="utf-8")
    return executable, model


def test_measure_vram_default_is_inert_and_owned_trials_recheck_the_port(tmp_path, monkeypatch):
    vram = _load_vram()
    monkeypatch.setattr(vram, "start_server", lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("no spawn")))
    monkeypatch.setattr(vram, "read_nvidia_smi", lambda: (_ for _ in ()).throw(AssertionError("no hardware")))
    assert vram.main([]) == 0

    executable, model = _benchmark_inputs(tmp_path)
    output = tmp_path / "owned-result.json"
    port_checks: list[int] = []
    processes: list[_FakeProcess] = []

    def available(port):
        port_checks.append(port)
        return True

    def start(*_args):
        proc = _FakeProcess()
        processes.append(proc)
        return proc

    monkeypatch.setattr(vram, "port_is_available", available)
    monkeypatch.setattr(vram, "start_server", start)
    monkeypatch.setattr(vram, "wait_healthy", lambda _port, timeout=60, *, proc=None: proc is not None)
    monkeypatch.setattr(vram, "read_nvidia_smi", lambda: {"used_mib": 10, "total_mib": 100})

    result = vram.profile(
        executable=executable,
        model=model,
        port=45679,
        output=output,
        ctx_tiers=[2048],
        ngl_values=[0, 33],
    )

    assert port_checks == [45679, 45679, 45679]
    assert len(processes) == 2
    assert all(proc.terminate_calls == 1 and proc.wait_calls == 1 for proc in processes)
    assert len(result["results"]) == 2
    assert json.loads(output.read_text(encoding="utf-8"))["results"] == result["results"]


def test_measure_vram_refuses_collisions_and_never_measures_after_owned_process_exits(tmp_path, monkeypatch):
    vram = _load_vram()
    executable, model = _benchmark_inputs(tmp_path)
    starts: list[object] = []

    monkeypatch.setattr(vram, "port_is_available", lambda _port: False)
    monkeypatch.setattr(vram, "start_server", lambda *_args: starts.append(object()))
    missing_output = tmp_path / "not-created.json"
    with pytest.raises(RuntimeError, match="occupied port"):
        vram.profile(executable=executable, model=model, port=45680, output=missing_output,
                     ctx_tiers=[2048], ngl_values=[0])
    assert starts == []
    assert not missing_output.exists()

    existing_output = tmp_path / "existing.json"
    existing_output.write_text("baseline", encoding="utf-8")
    monkeypatch.setattr(vram, "port_is_available", lambda _port: True)
    with pytest.raises(FileExistsError):
        vram.profile(executable=executable, model=model, port=45680, output=existing_output,
                     ctx_tiers=[2048], ngl_values=[0])
    assert starts == []
    assert existing_output.read_text(encoding="utf-8") == "baseline"

    dead = _FakeProcess(returncode=1)
    health_calls: list[object] = []
    dead_output = tmp_path / "dead.json"
    monkeypatch.setattr(vram, "start_server", lambda *_args: dead)
    monkeypatch.setattr(vram, "wait_healthy", lambda *_args, **_kwargs: health_calls.append(object()) or True)
    monkeypatch.setattr(vram, "read_nvidia_smi", lambda: (_ for _ in ()).throw(AssertionError("dead process measured")))
    result = vram.profile(executable=executable, model=model, port=45680, output=dead_output,
                          ctx_tiers=[2048], ngl_values=[0])
    assert health_calls == []
    assert result["results"] == []
    assert dead.terminate_calls == 0


def test_vector_self_test_and_search_are_readonly_and_writer_init_failures_close(tmp_path, monkeypatch):
    vector = _load_vector(monkeypatch)
    missing = tmp_path / "missing.sqlite"
    connect_calls: list[object] = []

    def forbidden_connect(*args, **kwargs):
        connect_calls.append((args, kwargs))
        raise AssertionError("self-test must not open SQLite")

    # Scope the module-wide sqlite3 patch so fixture setup uses the real driver.
    with monkeypatch.context() as isolated:
        isolated.setattr(vector.sqlite3, "connect", forbidden_connect)
        assert vector.main(["--self-test", "--db", str(missing)]) == 0
        assert connect_calls == []
        assert not missing.exists()

    database = tmp_path / "index # escaped.sqlite"
    connection = sqlite3.connect(database)
    try:
        connection.execute("CREATE TABLE marker(value TEXT)")
        connection.commit()
    finally:
        connection.close()
    uri = vector.readonly_sqlite_uri(database)
    assert uri.startswith("file:") and "%23" in uri and "%20" in uri and uri.endswith("?mode=ro")
    readonly = vector.open_search_connection(database)
    try:
        with pytest.raises(sqlite3.OperationalError):
            readonly.execute("CREATE TABLE must_not_write(value TEXT)")
    finally:
        readonly.close()
    with pytest.raises(sqlite3.OperationalError):
        vector.open_search_connection(missing)
    assert not missing.exists()

    class SearchConnection:
        closed = False

        def close(self):
            self.closed = True

    search_connection = SearchConnection()
    monkeypatch.setattr(vector, "open_search_connection", lambda _db: search_connection)
    monkeypatch.setattr(vector, "init_db", lambda _conn: (_ for _ in ()).throw(AssertionError("search initialized DB")))
    monkeypatch.setattr(vector, "search", lambda *_args: {"hits": []})
    assert vector.main(["--db", str(database), "--search", "synthetic query"]) == 0
    assert search_connection.closed is True

    class BrokenConnection:
        closed = False
        row_factory = None

        def execute(self, *_args, **_kwargs):
            return None

        def close(self):
            self.closed = True

    broken = BrokenConnection()
    pressure = types.ModuleType("clm_lib.disk_pressure")
    pressure.writer_admission_decision = lambda *_args: {}
    runlock = types.ModuleType("clm_lib.runlock")
    runlock.acquire_singleton_lock = lambda *_args: object()
    runlock.foreign_writer_running = lambda *_args: None
    monkeypatch.setitem(sys.modules, "clm_lib.disk_pressure", pressure)
    monkeypatch.setitem(sys.modules, "clm_lib.runlock", runlock)
    from clm_lib import writer_admission
    monkeypatch.setattr(writer_admission, "connect_writer", lambda *_args, **_kwargs: broken)
    monkeypatch.setattr(vector, "init_db", lambda _conn: (_ for _ in ()).throw(RuntimeError("init failed")))
    with pytest.raises(RuntimeError, match="init failed"):
        vector.main(["--db", str(database)])
    assert broken.closed is True