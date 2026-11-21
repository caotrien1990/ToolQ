"""B21(4): audited orphan transactions; all IO stays under tmp_path or fake seams."""
from __future__ import annotations

import ast
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
import threading
from typing import Any
import time

import pytest

ROOT = Path(__file__).resolve().parents[1]
RW = "bin/clm_lib/routes_write.py"
RR = "bin/clm_lib/routes_read.py"
RUNNER = "qsleep/bin/clm_qnight_runner.py"


def namespace(rel: str, names: list[str], home: Path) -> dict[str, Any]:
    """Compile actual function bodies without importing the API or starting a runner."""
    tree = ast.parse((ROOT / rel).read_text(encoding="utf-8-sig"))
    definitions = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    ns: dict[str, Any] = dict(Path=Path, Any=Any, json=json, os=os, tempfile=tempfile,
                             threading=threading, datetime=datetime, timezone=timezone,
                             HOME=home, LEDGER=home, time=time, PY="fake-python",
                             _bind_api_globals=lambda: None)
    formatter = ROOT / "bin/clm_lib/error_format.py"
    if formatter.exists():
        exec(compile(formatter.read_text(encoding="utf-8"), str(formatter), "exec"), ns)
    # Preserve the actual lock declaration; HEAD intentionally has no lock yet.
    lock = [n for n in tree.body if isinstance(n, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == "_ASK_PREF_LOCK" for t in n.targets)]
    chosen: list[ast.stmt] = []
    chosen.extend(definitions[name] for name in names)
    chosen.extend(lock)
    exec(compile(ast.Module(body=chosen, type_ignores=[]), str(ROOT / rel), "exec",
                 flags=__import__("__future__").annotations.compiler_flag), ns)
    return ns


def assert_tail(value: str, kind: str, budget: int) -> None:
    assert value.startswith(kind + ": ")
    assert value.endswith("ROOT_CAUSE")
    assert len(value) <= budget


@pytest.mark.parametrize("name", ["handle_maintenance_diagnostics", "handle_browse"])
def test_b21_read_exception_preserves_type_tail_and_closes(tmp_path, name):
    tree = ast.parse((ROOT / RR).read_text(encoding="utf-8-sig"))
    existing = {n.name for n in tree.body if isinstance(n, ast.FunctionDef)}
    scan = {"handle_maintenance_diagnostics": "_maintenance_scan", "handle_browse": "_browse_scan"}[name]
    target = scan if scan in existing else name
    ns = namespace(RR, [target], tmp_path)

    class Connection:
        closed = False
        def execute(self, *_args):
            raise OSError("argv=" + "x" * 500 + " ROOT_CAUSE")
        def close(self):
            self.closed = True

    conn = Connection()
    ns.update(connect=lambda *_a, **_k: conn, connect_readonly=lambda: conn, _scan_connect=lambda *_a: conn,
              _scan_budget_exhausted=lambda *_a: None, DB_PATH=tmp_path / "fake.db",
              exception_event=lambda *_a, **_k: {}, log_event=lambda *_a: None)
    result = ns[target]({}, 5.0) if target == scan else ns[target]({})
    assert result["ok"] is False and result["read_only"] is True
    assert result["error_name"] == "OSError"
    assert_tail(result["error"], "OSError", 160)
    assert conn.closed


@pytest.mark.parametrize("existing", [False, True])
def test_b21_pause_publish_preserves_existing_owner(tmp_path, existing):
    ns = namespace(RW, ["_write_qnight_pause"], tmp_path)
    target = tmp_path / "qsleep/ledger/qnight_pause.json"
    before = b""
    if existing:
        target.parent.mkdir(parents=True)
        target.write_text('{"source":"Anh","extra":"immutable"}', encoding="utf-8")
        before = target.read_bytes()
    assert ns["_write_qnight_pause"]("qwake", preserve_existing=True) is True
    if existing:
        assert target.read_bytes() == before
    else:
        value = json.loads(target.read_text())
        assert value["source"] == "qwake" and value["paused_at"]
    assert list(target.parent.glob(".qnight_pause.*.tmp")) == []


def test_b21_pause_replace_and_directory_refusal(tmp_path):
    ns = namespace(RW, ["_write_qnight_pause"], tmp_path)
    assert ns["_write_qnight_pause"]("first")
    assert ns["_write_qnight_pause"]("second")
    target = tmp_path / "qsleep/ledger/qnight_pause.json"
    assert json.loads(target.read_text())["source"] == "second"
    other = tmp_path / "directory_home"
    (other / "qsleep/ledger/qnight_pause.json").mkdir(parents=True)
    ns["HOME"] = other
    assert ns["_write_qnight_pause"]("blocked", preserve_existing=True) is False


@pytest.mark.parametrize("operation", ["fsync", "replace", "link"])
def test_b21_pause_failure_never_clobbers_old_signal(tmp_path, monkeypatch, operation):
    ns = namespace(RW, ["_write_qnight_pause"], tmp_path)
    assert ns["_write_qnight_pause"]("original")
    target = tmp_path / "qsleep/ledger/qnight_pause.json"
    before = target.read_bytes()
    def fail(*_args):
        raise OSError("fake disk denied")
    monkeypatch.setattr(os, operation, fail)
    assert ns["_write_qnight_pause"]("new", preserve_existing=operation == "link") is False
    assert target.read_bytes() == before
    assert list(target.parent.glob(".qnight_pause.*.tmp")) == []


def test_b21_pause_exclusive_concurrent_publish(tmp_path):
    ns = namespace(RW, ["_write_qnight_pause"], tmp_path)
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda n: ns["_write_qnight_pause"](str(n), preserve_existing=True), range(12)))
    assert all(results)
    target = tmp_path / "qsleep/ledger/qnight_pause.json"
    assert json.loads(target.read_text())["source"] in {str(n) for n in range(12)}
    assert list(target.parent.glob(".qnight_pause.*.tmp")) == []


@pytest.mark.parametrize("mode", ["ok", "error", "invalid", "pause_failed"])
def test_b21_qwake_latches_before_launch_and_reports_signal_only(tmp_path, mode):
    ns = namespace(RW, ["_write_qnight_pause", "handle_ops_qwake"], tmp_path)
    target = tmp_path / "qsleep/ledger/qnight_pause.json"
    calls = []
    def launch(name):
        calls.append(name)
        assert target.is_file(), "launch must observe an already durable signal"
        if mode == "error":
            raise OSError("argv=" + "x" * 500 + " ROOT_CAUSE")
        return None if mode == "invalid" else {"ok": True}
    ns["_run_ops_bat"] = launch
    if mode == "pause_failed":
        ns["_write_qnight_pause"] = lambda *_a, **_k: False
    result = ns["handle_ops_qwake"]({})
    if mode == "pause_failed":
        assert calls == [] and result["error_name"] == "QPAUSE_WRITE_FAILED"
        assert result["qnight_pause_requested"] is False
    else:
        assert calls == ["QWake.bat"]
        assert result["qnight_paused"] and result["qnight_pause_requested"]
        assert result["pause_semantics"] == "signal_only"
        if mode == "error":
            assert result["error_name"] == "LAUNCH_FAILED"
            assert_tail(result["error"], "OSError", 160)
        if mode == "invalid":
            assert result["error_name"] == "LAUNCH_RESULT_INVALID"
    assert result["resident_stopped"] is None and result["teardown_complete"] is False


@pytest.mark.parametrize("initial", ["missing", "invalid", "list"])
def test_b21_preferences_defaults_partial_update_and_validation(tmp_path, initial):
    ns = namespace(RW, ["handle_ask_pref"], tmp_path)
    target = tmp_path / "qsleep/ledger/ask_pref.json"
    if initial != "missing":
        target.parent.mkdir(parents=True)
        target.write_text("{" if initial == "invalid" else "[]", encoding="utf-8")
        before = target.read_bytes()
        refusal = ns["handle_ask_pref"]({"api_model": "replacement"})
        assert refusal["error_name"] == "ASK_PREF_INVALID" and target.read_bytes() == before
        return
    assert ns["handle_ask_pref"]({}) == dict(ok=True, result="ask_pref", api_model="", cli_model="", last_backend="auto")
    assert ns["handle_ask_pref"]({"api_model": "  api-v1 ", "last_backend": "bad"})["api_model"] == "api-v1"
    result = ns["handle_ask_pref"]({"cli_model": " cli-v2 ", "last_backend": "cli"})
    assert result["api_model"] == "api-v1" and result["cli_model"] == "cli-v2" and result["last_backend"] == "cli"


@pytest.mark.parametrize("operation", ["fsync", "replace"])
def test_b21_preferences_persistence_failure_is_atomic(tmp_path, monkeypatch, operation):
    ns = namespace(RW, ["handle_ask_pref"], tmp_path)
    assert ns["handle_ask_pref"]({"api_model": "original"})["ok"]
    target = tmp_path / "qsleep/ledger/ask_pref.json"
    before = target.read_bytes()
    def fail(*_args):
        raise OSError("argv=" + "x" * 500 + " ROOT_CAUSE")
    monkeypatch.setattr(os, operation, fail)
    result = ns["handle_ask_pref"]({"api_model": "new"})
    assert result["ok"] is False and result["error_name"] == "OSError"
    assert_tail(result["error"], "OSError", 160)
    assert target.read_bytes() == before
    assert list(target.parent.glob(".ask_pref.*.tmp")) == []


def test_b21_preferences_lock_covers_read_modify_publish(tmp_path, monkeypatch):
    ns = namespace(RW, ["handle_ask_pref"], tmp_path)
    events = []
    real_lock = ns["_ASK_PREF_LOCK"]
    class ObservedLock:
        def __enter__(self):
            real_lock.acquire()
            events.append(("enter", threading.get_ident()))
        def __exit__(self, *_exc):
            events.append(("exit", threading.get_ident()))
            real_lock.release()
    ns["_ASK_PREF_LOCK"] = ObservedLock()
    original = os.replace
    def publish(src, dst):
        assert events[-1] == ("enter", threading.get_ident())
        original(src, dst)
    monkeypatch.setattr(os, "replace", publish)
    with ThreadPoolExecutor(max_workers=2) as pool:
        a = pool.submit(ns["handle_ask_pref"], {"api_model": "A"})
        b = pool.submit(ns["handle_ask_pref"], {"cli_model": "B"})
        assert a.result()["ok"] and b.result()["ok"]
    result = ns["handle_ask_pref"]({})
    assert result["api_model"] == "A" and result["cli_model"] == "B"
    assert [name for name, _ in events] == ["enter", "exit"] * 3


@pytest.mark.parametrize("fault", ["none", "ingest_false", "apply_false", "ingest_raise", "apply_raise", "decode", "pause"])
def test_b21_drain_orders_mutations_and_keeps_tail(tmp_path, fault):
    ns = namespace(RUNNER, ["_drain_published_queues", "_admitted_post", "_wait_inprocess", "_review_ingest_deferred", "_apply_result_deferred"], tmp_path)
    calls = []
    def post(url, body, timeout):
        calls.append((url, json.loads(body), timeout))
        stage = "ingest" if url.endswith("/review_ingest") else "apply"
        if fault == stage + "_raise":
            raise OSError("argv=" + "x" * 500 + " ROOT_CAUSE")
        if fault == stage + "_false":
            return json.dumps({"ok": False, "error": "x" * 500 + " ROOT_CAUSE"}).encode()
        if fault == "decode":
            return b"{"
        return b'{"ok":true}'
    ns.update(_PASS_FRAME=None, _ka_post=post, qpause_requested=lambda: fault == "pause", _live_apply_generation=lambda: "generation-7")
    review, apply, paused, error = ns["_drain_published_queues"](tmp_path)
    # P14 adds a client-known intent key before POST, including lost responses.
    url, payload, timeout = calls[0]
    client_key = payload["client_key"]
    assert isinstance(client_key, str) and client_key.startswith("ck_")
    assert len(client_key) == 35 and all(c in "0123456789abcdef" for c in client_key[3:])
    assert (url, payload, timeout) == (
        "http://127.0.0.1:8082/review_ingest",
        {"queue_dir": str(tmp_path / "queue"), "client_key": client_key}, 120)
    if fault in ("ingest_raise", "decode"):
        assert review["client_key"] == client_key
    if fault in ("ingest_false", "ingest_raise", "decode", "pause"):
        assert len(calls) == 1
    else:
        assert calls[1] == ("http://127.0.0.1:8082/qjobs/apply_all",
                            {"candidate_type": "redistill_candidate", "limit": 5000, "generation": "generation-7"}, 1800)
    if fault == "pause":
        assert paused and error is None and apply == {"ok": True, "skipped": "paused"}
    elif fault == "none":
        assert review["ok"] and apply["ok"] and not paused and error is None
    else:
        assert not paused and error and not apply["ok"]
        if fault != "decode":
            assert_tail(error, "OSError" if fault.endswith("raise") else "RuntimeError", 200)
        if fault in ("ingest_raise", "apply_raise"):
            assert apply["error"] == error


def test_b21_runner_uses_shared_drain_at_closing_boundary(tmp_path):
    ns = namespace(RUNNER, ["run_qsleep_loop", "_review_ingest_deferred", "_apply_result_deferred"], tmp_path)
    selected = {"groups": [], "eligible_groups_total": 0, "deferred_raw_total": 0,
                "eligible_raw_total": 0, "eligible_by_zone": {}, "selected_by_zone": {},
                "zone_quota_default": 0, "zone_quotas": {}, "group_size": 15}
    calls = []
    def drain(qroot):
        calls.append(qroot)
        return {"ok": True}, {"ok": True}, False, None
    ns.update(_PASS_FRAME=None, __file__=str(ROOT / RUNNER), _load_deferred_raw=lambda *_a: set(),
              _load_processed_raw=lambda *_a: set(),
              _select_qsleep_groups=lambda *_a, **_k: dict(selected),
              _resolve_distill_env=lambda: ({}, "fake", "fake"),
              qpause_requested=lambda: False, _drain_published_queues=drain)
    result = ns["run_qsleep_loop"](1)
    assert calls, "the new formatter path must be reachable from the loop"
    assert result["ok"] and result["drained"]
