# pyright: reportArgumentType=false, reportCallIssue=false
"""Behavioral regressions for HTTP framing and atomic ask preferences.

Only source AST definitions execute; HOME is temporary and no application/DB is imported.
"""
from __future__ import annotations

import ast
import json
import os
import tempfile
import threading
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest

ROOT = Path(__file__).resolve().parents[1]


def load_pref(home):
    path = ROOT / "bin/clm_lib/routes_write.py"
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    nodes = [n for n in tree.body if
             isinstance(n, ast.FunctionDef) and n.name == "handle_ask_pref" or
             isinstance(n, ast.Assign) and any(
                 isinstance(t, ast.Name) and t.id == "_ASK_PREF_LOCK" for t in n.targets)]
    ns = {"HOME": home, "_bind_api_globals": lambda: None,
          "threading": threading, "tempfile": tempfile, "os": os, "Path": Path}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), ns)
    return ns


def test_unknown_get_sends_one_404():
    path = ROOT / "bin/clm_librarian_api.py"
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    handler = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    method = next(n for n in handler.body if isinstance(n, ast.FunctionDef) and n.name == "do_GET")
    ns = {"urlparse": urlparse}
    exec(compile(ast.Module(body=[method], type_ignores=[]), str(path), "exec"), ns)
    responses = []
    request = SimpleNamespace(path="/__missing_1909__", _host_ok=lambda: True,
                              _send=lambda *args: responses.append(args))
    ns["do_GET"](request)
    assert responses == [(404, {"ok": False, "error": "not_found"})]


@pytest.fixture
def pref(tmp_path):
    ns = load_pref(tmp_path)
    pf = tmp_path / "qsleep/ledger/ask_pref.json"
    pf.parent.mkdir(parents=True)
    return ns, pf


@pytest.mark.parametrize("initial", [None, "not json", "[]"])
def test_pref_defaults_preserve_existing_contract(pref, initial):
    ns, pf = pref
    if initial is not None:
        pf.write_text(initial, encoding="utf-8")
    if initial is not None:
        result = ns["handle_ask_pref"]({})
        assert result["ok"] is False and "ask_pref.json" in result["error"]
        return
    assert ns["handle_ask_pref"]({}) == {
        "ok": True, "result": "ask_pref", "api_model": "", "cli_model": "", "last_backend": "auto"
    }


def test_pref_partial_merge_and_unknown_fields(pref):
    ns, pf = pref
    pf.write_text(json.dumps({"api_model": "old", "cli_model": "keep", "last_backend": "local"}))
    result = ns["handle_ask_pref"]({"api_model": " new ", "last_backend": "invalid", "extra": "ignored"})
    assert result == {"ok": True, "result": "ask_pref_saved",
                      "api_model": "new", "cli_model": "keep", "last_backend": "local"}
    assert json.loads(pf.read_text()) == {"api_model": "new", "cli_model": "keep", "last_backend": "local"}
    assert set(pf.parent.iterdir()) == {pf, pf.with_suffix(".json.bak")}


def test_concurrent_disjoint_pref_updates_are_not_lost(pref, monkeypatch):
    ns, pf = pref
    pf.write_text(json.dumps({"api_model": "", "cli_model": "", "last_backend": "auto"}))
    first_read, second_reached, first_done = (threading.Event() for _ in range(3))
    original_read = Path.read_bytes
    results, failures = {}, []

    # Observe entry before the real lock acquisition. On old source with no lock,
    # the second read provides the same signal after capturing the stale snapshot.
    if "_ASK_PREF_LOCK" in ns:
        real_lock = ns["_ASK_PREF_LOCK"]

        class ObservedLock:
            def __enter__(self):
                if threading.current_thread().name == "pref-second":
                    second_reached.set()
                real_lock.acquire()
                return self

            def __exit__(self, *args):
                real_lock.release()

        ns["_ASK_PREF_LOCK"] = ObservedLock()

    def controlled_read(path, *args, **kwargs):
        value = original_read(path, *args, **kwargs)
        if path == pf:
            name = threading.current_thread().name
            if name == "pref-first":
                first_read.set()
                assert second_reached.wait(5), "second request never reached persistence"
            elif name == "pref-second":
                second_reached.set()
                assert first_done.wait(5), "first request failed to finish"
        return value

    monkeypatch.setattr(Path, "read_bytes", controlled_read)

    def run(name, payload):
        try:
            results[name] = ns["handle_ask_pref"](payload)
        except BaseException as exc:
            failures.append(exc)
        finally:
            if name == "first":
                first_done.set()

    first = threading.Thread(name="pref-first", target=run, args=("first", {"api_model": "A"}))
    second = threading.Thread(name="pref-second", target=run, args=("second", {"cli_model": "B"}))
    first.start()
    assert first_read.wait(5), "first request did not read preferences"
    second.start()
    first.join(7)
    second.join(7)
    assert not first.is_alive() and not second.is_alive()
    assert not failures
    assert results["first"]["ok"] and results["second"]["ok"], results
    assert json.loads(pf.read_text()) == {"api_model": "A", "cli_model": "B", "last_backend": "auto"}
    assert set(pf.parent.iterdir()) == {pf, pf.with_suffix(".json.bak")}


@pytest.mark.parametrize("failure", ["replace", "fsync"])
def test_pref_write_failure_preserves_original_and_cleans_temp(pref, monkeypatch, failure):
    ns, pf = pref
    original = '{"api_model":"unchanged","cli_model":"","last_backend":"auto"}'
    pf.write_text(original, encoding="utf-8")

    def fail(*args, **kwargs):
        raise OSError("simulated persistence failure")

    if failure == "replace":
        monkeypatch.setattr(os, "replace", fail)
        monkeypatch.setattr(Path, "replace", fail)
    else:
        monkeypatch.setattr(os, "fsync", fail)
    result = ns["handle_ask_pref"]({"api_model": "new"})
    assert result["ok"] is False
    assert result["result"] == "error"
    assert result["error_name"] == "OSError"
    assert pf.read_text(encoding="utf-8") == original
    assert list(pf.parent.iterdir()) == [pf]
