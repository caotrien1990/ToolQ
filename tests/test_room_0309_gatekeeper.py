# pyright: reportArgumentType=false, reportIncompatibleMethodOverride=false
"""Cloud gatekeeper is bounded, recoverable and generation-safe; no network."""
from __future__ import annotations

import ast
import io
import json
import math
import re
import threading
from pathlib import Path
from types import SimpleNamespace
from urllib import error as urlerror, request as urlrequest

import pytest


@pytest.fixture
def gate():
    path = Path(__file__).resolve().parents[1] / "bin" / "clm_librarian_api.py"
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    names = {"openrouter_gatekeeper", "_gatekeeper_circuit_enter", "_gatekeeper_circuit_fail",
             "_gatekeeper_circuit_succeed", "_gatekeeper_timeout_s", "_gatekeeper_breaker_threshold"}
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    env = {"CLM_LIBRARIAN_GATEKEEPER_API_KEY": "test-only"}
    ns = {"Any": object, "json": json, "math": math, "re": re,
          "os": SimpleNamespace(environ=env), "time": SimpleNamespace(monotonic=lambda: 100.0),
          "urlrequest": SimpleNamespace(Request=urlrequest.Request), "urlerror": urlerror,
          "load_settings": lambda: {}, "clean_space": lambda s: " ".join(s.split()),
          "_env_float": lambda key, default: float(env.get(key, default)),
          "log_event": lambda *a: None, "GATEKEEPER_MAX_CHARS": 8000, "MAX_QUERY_CHARS": 2000,
          "GATEKEEPER_TIMEOUT_SEC": 2.0, "GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD": 3,
          "GATEKEEPER_CIRCUIT_OPEN_SEC": 30.0, "_GATEKEEPER_CIRCUIT_FAILURES": 0,
          "_GATEKEEPER_CIRCUIT_OPENED_UNTIL": 0.0, "_GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT": False,
          "_GATEKEEPER_CIRCUIT_GENERATION": 0, "_GATEKEEPER_CIRCUIT_LOCK": threading.Lock(),
          "SEARCH_ACTION_RE": re.compile("search")}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), ns)
    ns["urlrequest"].urlopen = lambda *a, **k: (_ for _ in ()).throw(AssertionError("unmocked network"))
    return ns


def response(payload):
    return io.BytesIO(json.dumps(payload).encode())


def good():
    return {"choices": [{"message": {"content": json.dumps({"decision": "search", "query": "q"})}}]}


@pytest.mark.parametrize("payload", [[], {}, {"choices": []}, {"choices": [None]},
    {"choices": [{"message": []}]}, {"choices": [{"message": {"content": "[]"}}]},
    {"choices": [{"message": {"content": '{"decision":true}'}}]}])
def test_malformed_response_falls_back_without_wedged_probe(gate, payload):
    gate["_GATEKEEPER_CIRCUIT_FAILURES"] = 3
    gate["_GATEKEEPER_CIRCUIT_OPENED_UNTIL"] = 50.0
    gate["urlrequest"].urlopen = lambda *a, **k: response(payload)
    result = gate["openrouter_gatekeeper"]("search old", "q")
    assert result["available"] is False
    assert gate["_GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT"] is False


def test_threshold_reduction_can_admit_half_open_probe(gate):
    gate["_GATEKEEPER_CIRCUIT_FAILURES"] = 2
    gate["os"].environ["CLM_LIBRARIAN_GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD"] = "2"
    gate["urlrequest"].urlopen = lambda *a, **k: response(good())
    assert gate["openrouter_gatekeeper"]("search", "q")["available"] is True


def test_network_oserror_releases_probe(gate):
    gate["_GATEKEEPER_CIRCUIT_FAILURES"] = 3
    gate["_GATEKEEPER_CIRCUIT_OPENED_UNTIL"] = 50.0
    gate["urlrequest"].urlopen = lambda *a, **k: (_ for _ in ()).throw(ConnectionResetError("reset"))
    assert gate["openrouter_gatekeeper"]("search", "q")["available"] is False
    assert not gate["_GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT"]


def test_nonobject_settings_fall_back_to_env(gate):
    gate["load_settings"] = lambda: []
    gate["urlrequest"].urlopen = lambda *a, **k: response(good())
    assert gate["openrouter_gatekeeper"]("search", "q")["available"] is True


def test_response_read_is_bounded(gate):
    class Bounded(io.BytesIO):
        def read(self, size=-1):
            assert 0 < size <= 1048577, size
            return super().read(size)
    resp = Bounded(json.dumps(good()).encode())
    gate["urlrequest"].urlopen = lambda *a, **k: resp
    result = gate["openrouter_gatekeeper"]("search", "q")
    assert result["available"] is True, result
    assert resp.closed


def test_http_error_is_closed(gate):
    body = io.BytesIO(b"unavailable")
    gate["urlrequest"].urlopen = lambda *a, **k: (_ for _ in ()).throw(
        urlerror.HTTPError("https://example.invalid", 503, "test", {}, body))
    assert gate["openrouter_gatekeeper"]("search", "q")["available"] is False
    assert body.closed


@pytest.mark.parametrize("value", ["nan", "inf", "-1", "0"])
def test_timeout_is_finite_positive(gate, value):
    gate["os"].environ["CLM_LIBRARIAN_GATEKEEPER_TIMEOUT_SEC"] = value
    def fetch(*a, **kw):
        assert math.isfinite(kw["timeout"]) and kw["timeout"] > 0
        return response(good())
    gate["urlrequest"].urlopen = fetch
    assert gate["openrouter_gatekeeper"]("search", "q")["available"] is True


def test_late_success_does_not_close_a_newer_open_circuit(gate):
    gate["os"].environ["CLM_LIBRARIAN_GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD"] = "1"
    waiting, finish = threading.Event(), threading.Event()
    def fetch(*a, **kw):
        if threading.current_thread().name == "late":
            waiting.set()
            assert finish.wait(3)
            return response(good())
        raise urlerror.URLError("down")
    gate["urlrequest"].urlopen = fetch
    results = []
    worker = threading.Thread(name="late", target=lambda: results.append(gate["openrouter_gatekeeper"]("search", "q")))
    worker.start()
    try:
        assert waiting.wait(3)
        assert gate["openrouter_gatekeeper"]("search", "q")["available"] is False
    finally:
        finish.set()
        worker.join(3)
    assert not worker.is_alive() and results
    result = gate["openrouter_gatekeeper"]("search", "q")
    assert result["reason"] == "gatekeeper_circuit_open", result
