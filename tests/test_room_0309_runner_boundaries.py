# pyright: reportAttributeAccessIssue=false, reportIncompatibleMethodOverride=false
"""Runner must not replay ambiguous writes or reclaim another cluster's ownership."""
import io
import json
from datetime import datetime, timezone
from types import SimpleNamespace
from urllib.error import HTTPError

import pytest

from test_qnight_runner_p5_regressions import runner


class Reply(io.BytesIO):
    status = 200
    reason = "OK"
    headers = {}

    def getheader(self, key, default=""):
        return default


class Conn:
    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error
        self.requests = []
        self.timeouts = []
        self.sock = SimpleNamespace(settimeout=self.timeouts.append)
        self.closed = False

    def request(self, *args, **kwargs):
        self.requests.append(args)

    def getresponse(self):
        if self.error:
            raise self.error
        return self.response

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def no_live_http(monkeypatch):
    def blocked(*args, **kwargs):
        raise AssertionError("Unexpected live HTTP in isolated runner test")
    monkeypatch.setattr(runner.urllib.request, "urlopen", blocked)


def setup_conn(monkeypatch, conn):
    monkeypatch.setattr(runner, "_KEEPALIVE_AVAILABLE", True)
    monkeypatch.setattr(runner, "_KA_CONN", conn)


def test_post_response_loss_is_never_replayed(monkeypatch):
    conn = Conn(error=ConnectionResetError("request accepted, response lost"))
    setup_conn(monkeypatch, conn)
    replay = []
    monkeypatch.setattr(runner.urllib.request, "urlopen", lambda *a, **kw: replay.append(True) or Reply(b"{}"))
    with pytest.raises(ConnectionResetError):
        runner._ka_post("http://127.0.0.1:8082/qjobs/apply_all", b"{}", 3)
    assert len(conn.requests) == 1
    assert not replay
    assert conn.closed


def test_reused_connection_receives_each_calls_timeout(monkeypatch):
    conn = Conn(response=Reply(b"{}"))
    setup_conn(monkeypatch, conn)
    # WHY: connection setup consumes the deadline; test that exact remainder,
    # independently of wall-clock jitter or a stalled test runner.
    ticks = iter([100.0, 100.25])
    monkeypatch.setattr(runner, "time", SimpleNamespace(monotonic=lambda: next(ticks)))
    # The actual HTTP deadline helper must observe the same clock domain.
    for fn in (runner.install_begin_deadline, runner.read_bounded):
        monkeypatch.setitem(fn.__globals__, "time", SimpleNamespace(monotonic=lambda: 100.25))
    assert runner._ka_post("http://127.0.0.1:8082/x", b"{}", 3) == b"{}"
    assert conn.timeouts == [2.75]
    assert conn.timeout == 2.75


def test_http_error_is_not_returned_as_success_bytes(monkeypatch):
    response = Reply(b'{"error":"busy"}')
    response.status, response.reason = 503, "Unavailable"
    conn = Conn(response=response)
    setup_conn(monkeypatch, conn)
    with pytest.raises(HTTPError) as caught:
        runner._ka_post("http://127.0.0.1:8082/x", b"{}", 3)
    assert caught.value.code == 503
    assert response.closed


def test_fallback_closes_response(monkeypatch):
    monkeypatch.setattr(runner, "_KEEPALIVE_AVAILABLE", False)
    response = Reply(b"{}")
    monkeypatch.setattr(runner.urllib.request, "urlopen", lambda *a, **kw: response)
    assert runner._ka_post("http://127.0.0.1:8082/x", b"{}", 3) == b"{}"
    assert response.closed


def test_response_has_bounded_read(monkeypatch):
    class Huge(Reply):
        def read(self, size=-1):
            assert 0 < size <= 8 * 1024 * 1024 + 1
            return b"x" * size
    response = Huge()
    conn = Conn(response=response)
    setup_conn(monkeypatch, conn)
    with pytest.raises(ValueError, match="too large"):
        runner._ka_post("http://127.0.0.1:8082/x", b"{}", 3)
    assert response.closed


def test_watchdog_accepts_iso_heartbeat_and_ignores_wall_clock_jumps(monkeypatch, tmp_path):
    ticks = [0.0]
    def sleep(delay):
        ticks[0] += delay
        stamp = datetime.fromtimestamp(1700000000 + ticks[0], timezone.utc).isoformat()
        (tmp_path / "metadata_progress.json").write_text(json.dumps({"updated_at": stamp}), encoding="utf-8")
    proc = SimpleNamespace(poll=lambda: 0 if ticks[0] >= 5 else None)
    monkeypatch.setattr(runner, "_spawn_bounded", lambda *a, **kw: (proc, None, None, []))
    monkeypatch.setattr(runner, "_finish_bounded", lambda *a: ('{"ok":true}', ""))
    killed = []
    monkeypatch.setattr(runner, "_kill_process_tree", lambda p: killed.append(True))
    monkeypatch.setattr(runner.time, "sleep", sleep)
    monkeypatch.setattr(runner.time, "monotonic", lambda: ticks[0])
    monkeypatch.setattr(runner.time, "time", lambda: 1700000000 + ticks[0] + (50000 if ticks[0] >= 2 else 0))
    result = runner._run_with_watchdog(["fake"], "metadata", str(tmp_path), stale_sec=2, poll_sec=1, hard_cap_sec=10)
    assert runner._normalize_phase_result(result)["ok"] is True
    assert not killed


def test_timeout_cleanup_preserves_live_lock_and_progress(monkeypatch, tmp_path):
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    lock = ledger / "qsleep.lock"
    progress = ledger / "qsleep_progress.json"
    lock.write_text('{"pid":123}', encoding="utf-8")
    progress.write_text('{"pid":123,"running":true,"cluster":"unrelated"}', encoding="utf-8")
    monkeypatch.setattr(runner, "_qc_proc_alive", lambda pid: True)
    before = lock.read_bytes(), progress.read_bytes()
    runner._cleanup_kick_timeout(tmp_path, [1], "kick_timeout")
    assert (lock.read_bytes(), progress.read_bytes()) == before


def test_timeout_cleanup_preserves_other_group_and_unexpired_leases(tmp_path):
    leases = tmp_path / "ledger" / "cluster_leases"
    leases.mkdir(parents=True)
    from lease_manager import LeaseManager
    mgr = LeaseManager(str(tmp_path / "ledger"))
    # raw-1 is a prefix of raw-10 AND raw-1-2; neither is this raw group.
    names = ["raw-10-abcdef1234", "raw-1-2-abcdef1234", "raw-1-abcdef1234"]
    for name in names:
        assert mgr.acquire(name, "owner", ttl=1800)
    runner._cleanup_kick_timeout(tmp_path, [1], "kick_timeout")
    assert all((leases / (name + ".lease")).exists() for name in names)
