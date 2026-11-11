"""Sprint 1 (QNIGHT false-alarm campaign): classification at the transport boundary.

These tests stub the module's urlopen seam so the REAL
``_fetch_with_transient_retry`` / ``_post_chat`` run. Every synthetic
transport asserts (i) the original exception type is unchanged, (ii) the
expected ``error_class`` attribute, and (iii) chaining exactly as the plan
specifies. ``time.sleep`` is monkeypatched to a recorder (delays asserted,
never slept); attempts are pinned via the function's parameter; the
timeout/deadline is pinned at the production 120 s.

Urlopen call counts are asserted EQUAL to the Step-0 pre-fix baseline
recorded in the sprint log (classification adds no network call):
socket_timeout=3, connection_refused=3, http_503=3, http_401=1,
garbage_envelope=1 (all at attempts=3).

Fallback route: Sprint 1 changes no breaker behaviour, so the breaker-side
fallback classifier the plan names is the module's ``_classify_error``
itself; the fallback assertions below call it directly on bare exceptions
and assert the two routes agree.
"""
from __future__ import annotations

import importlib.util
import json
import socket
import sys
import time
import types
import urllib.error as ue
from email.message import Message
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
METADATA_PATH = ROOT / "qsleep" / "bin" / "clm_qtask_metadata.py"
_MODULE_NAME = "test_metadata_transport_classify_module"
_MISSING = object()
URL = "http://127.0.0.1:8088/v1/chat/completions"

BASELINE_COUNTS = {
    "socket_timeout": 3,
    "connection_refused": 3,
    "http_503": 3,
    "http_401": 1,
    "garbage_envelope": 1,
}


@pytest.fixture
def metadata(monkeypatch):
    previous = sys.modules.get(_MODULE_NAME, _MISSING)
    spec = importlib.util.spec_from_file_location(_MODULE_NAME, METADATA_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[_MODULE_NAME] = module
    try:
        spec.loader.exec_module(module)
        monkeypatch.setattr(module, "require_local", lambda *args, **kwargs: None)
        yield module
    finally:
        if isinstance(previous, types.ModuleType):
            sys.modules[_MODULE_NAME] = previous
        else:
            sys.modules.pop(_MODULE_NAME, None)


class _Resp:
    def __init__(self, payload):
        self._payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self, size=-1):
        return self._payload


class _Transport:
    """urlopen stub: counts calls and delegates to behaviour(call_number)."""

    def __init__(self, behaviour):
        self.behaviour = behaviour
        self.calls = 0

    def __call__(self, req, timeout=None):
        self.calls += 1
        return self.behaviour(self.calls)


def _raiser(exc):
    def behaviour(_n):
        raise exc
    return behaviour


def _drive(monkeypatch, metadata, behaviour, attempts=3, timeout=120, deadline=None):
    transport = _Transport(behaviour)
    monkeypatch.setattr(metadata._u, "urlopen", transport)
    sleeps = []
    monkeypatch.setattr(metadata.time, "sleep", sleeps.append)
    if deadline is None:
        deadline = time.monotonic() + timeout
    result, exc = None, None
    try:
        result = metadata._fetch_with_transient_retry(
            URL, "body", timeout, attempts, deadline=deadline)
    except BaseException as caught:  # noqa: BLE001 - tests inspect whatever escapes
        exc = caught
    return result, exc, transport, sleeps


def test_socket_timeout_classified_timeout_deadline(monkeypatch, metadata):
    _, exc, transport, sleeps = _drive(
        monkeypatch, metadata, _raiser(socket.timeout("timed out")))
    assert type(exc) is TimeoutError  # socket.timeout is TimeoutError
    assert getattr(exc, "error_class", None) == "timeout_deadline"
    assert transport.calls == BASELINE_COUNTS["socket_timeout"]
    assert sleeps == [3.0, 6.0]


def test_connection_refused_classified_transport_refused(monkeypatch, metadata):
    _, exc, transport, sleeps = _drive(
        monkeypatch, metadata,
        _raiser(ue.URLError(ConnectionRefusedError(111, "Connection refused"))))
    assert type(exc) is ue.URLError
    assert getattr(exc, "error_class", None) == "transport_refused"
    assert transport.calls == BASELINE_COUNTS["connection_refused"]
    assert sleeps == [3.0, 6.0]
    # Bare re-raise: asserted for type + attribute only, no __cause__ assertion.


def test_http_503_classified_http_5xx_unavailable(monkeypatch, metadata):
    _, exc, transport, sleeps = _drive(
        monkeypatch, metadata,
        _raiser(ue.HTTPError(URL, 503, "unavailable", Message(), None)))
    assert type(exc) is ue.HTTPError
    assert exc.code == 503
    assert exc.error_class == "http_5xx_unavailable"
    assert transport.calls == BASELINE_COUNTS["http_503"]
    assert sleeps == [3.0, 6.0]


def test_http_401_classified_http_4xx_without_retry(monkeypatch, metadata):
    _, exc, transport, sleeps = _drive(
        monkeypatch, metadata,
        _raiser(ue.HTTPError(URL, 401, "auth", Message(), None)))
    assert type(exc) is ue.HTTPError
    assert exc.code == 401
    assert exc.error_class == "http_4xx"
    assert transport.calls == BASELINE_COUNTS["http_401"]
    assert sleeps == []


@pytest.mark.parametrize("payload,exc_type", [
    (b"this is not json", json.JSONDecodeError),
    (b'{"unexpected": 1}', KeyError),
])
def test_garbage_envelope_classified_envelope_error(monkeypatch, metadata,
                                                    payload, exc_type):
    _, exc, transport, sleeps = _drive(
        monkeypatch, metadata, lambda _n: _Resp(payload))
    assert type(exc) is exc_type
    assert getattr(exc, "error_class", None) == "envelope_error"
    assert transport.calls == BASELINE_COUNTS["garbage_envelope"]
    assert sleeps == []


def test_require_local_cloud_refusal_classified_config_error(monkeypatch, metadata):
    def refuse(*args, **kwargs):
        raise metadata.CloudNotAllowedForPipeline("metadata", ["test-signal"], URL)

    monkeypatch.setattr(metadata, "require_local", refuse)
    _, exc, transport, sleeps = _drive(
        monkeypatch, metadata, _raiser(AssertionError("urlopen must not run")))
    assert type(exc) is metadata.CloudNotAllowedForPipeline
    assert getattr(exc, "error_class", None) == "config_error"
    assert transport.calls == 0  # not caught by the retry loop: no I/O, no retry
    assert sleeps == []


def test_gaierror_transport_other_via_attribute_and_fallback(monkeypatch, metadata):
    _, exc, transport, sleeps = _drive(
        monkeypatch, metadata,
        _raiser(ue.URLError(socket.gaierror(-2, "Name or service not known"))))
    assert type(exc) is ue.URLError
    assert getattr(exc, "error_class", None) == "transport_other"
    assert transport.calls == 3
    assert sleeps == [3.0, 6.0]
    # Fallback route: the same bare exception shape fed directly to
    # _classify_error (the breaker-side fallback classifier function) must
    # classify identically to the attribute route.
    bare = ue.URLError(socket.gaierror(-2, "Name or service not known"))
    assert not hasattr(bare, "error_class")
    assert metadata._classify_error(bare) == "transport_other" == getattr(exc, "error_class", None)


def test_post_attempt_deadline_raise_chains_last_exc(monkeypatch, metadata):
    clock = {"now": 1000.0}
    monkeypatch.setattr(metadata.time, "monotonic", lambda: clock["now"])
    underlying = ue.URLError(ConnectionRefusedError(111, "Connection refused"))

    def behaviour(_n):
        clock["now"] = 1300.0  # pinned deadline (1120.0) has expired
        raise underlying

    _, exc, transport, sleeps = _drive(
        monkeypatch, metadata, behaviour, attempts=3, deadline=1120.0)
    assert type(exc) is TimeoutError
    assert getattr(exc, "error_class", None) == "timeout_deadline"
    assert exc.__cause__ is underlying
    assert transport.calls == 1
    assert sleeps == []


def test_pre_attempt_deadline_raise_has_no_cause(monkeypatch, metadata):
    _, exc, transport, sleeps = _drive(
        monkeypatch, metadata, _raiser(AssertionError("urlopen must not run")),
        attempts=3, deadline=time.monotonic() - 1)
    assert type(exc) is TimeoutError
    assert getattr(exc, "error_class", None) == "timeout_deadline"
    assert exc.__cause__ is None  # by design: the cause is the expired deadline
    assert transport.calls == 0
    assert sleeps == []


def test_classify_error_taxonomy_table(metadata):
    classify = metadata._classify_error
    assert classify(ue.HTTPError(URL, 429, "rate", Message(), None)) == "http_429"
    assert classify(ue.HTTPError(URL, 502, "x", Message(), None)) == "http_5xx_unavailable"
    assert classify(ue.HTTPError(URL, 504, "x", Message(), None)) == "http_5xx_unavailable"
    assert classify(ue.HTTPError(URL, 500, "x", Message(), None)) == "http_5xx_other"
    assert classify(ue.HTTPError(URL, 403, "x", Message(), None)) == "http_4xx"
    assert classify(ue.URLError(TimeoutError("t"))) == "timeout_deadline"
    assert classify(ue.URLError(ConnectionRefusedError(111, "r"))) == "transport_refused"
    assert classify(ue.URLError("some string reason")) == "transport_other"
    assert classify(ConnectionRefusedError(111, "r")) == "transport_refused"
    assert classify(ConnectionError("reset")) == "transport_other"
    assert classify(TimeoutError("t")) == "timeout_deadline"
    assert classify(metadata.CloudNotAllowedForPipeline(
        "metadata", ["s"], URL)) == "config_error"
    # The fallback NEVER maps an unknown exception to a silence class.
    assert classify(ValueError("?")) == "unclassified_error"
    assert classify(RuntimeError("?")) == "unclassified_error"


def test_make_process_fn_emits_classify_marker(metadata):
    class _Job:
        def __init__(self):
            self.logs = []

        def log(self, message):
            self.logs.append(message)

    job = _Job()
    metadata.make_process_fn(URL, {}, job)
    assert job.logs == ["metadata classify v1 active", "metadata breaker mode=classify"]
