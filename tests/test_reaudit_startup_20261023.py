"""WHY: optional refresh contention must recover without another API restart."""
import sqlite3
import pytest
from test_startup_lock_regression import API, FakeConnection


class Stop:
    def __init__(self, attempts):
        self.attempts = attempts
        self.waits = []

    def wait(self, delay):
        self.waits.append(delay)
        return len(self.waits) > self.attempts


def test_deferred_refresh_retries_busy_then_closes_every_connection(monkeypatch):
    events, conns, kwargs = [], [], []
    def connect(**kw):
        kwargs.append(kw)
        conn = FakeConnection()
        conns.append(conn)
        return conn
    def refresh(conn):
        if len(conns) == 1:
            raise sqlite3.OperationalError("database is locked")
        return {"updated": 1}
    monkeypatch.setattr(API, "connect", connect)
    monkeypatch.setattr(API, "refresh_rule_bridge", refresh)
    monkeypatch.setattr(API, "log_event", events.append)
    stop = Stop(3)
    API._retry_startup_rule_bridge(stop)
    assert len(conns) == 2 and all(c.closed for c in conns)
    assert conns[0].rolled_back
    assert kwargs == [{"timeout": 0.0}] * 2
    assert stop.waits == [5., 10.]
    assert events[-1]["kind"] == "startup_rule_bridge_ready"


@pytest.mark.parametrize("exc", [OSError("disk"), sqlite3.OperationalError("disk I/O error")])
def test_refresh_does_not_retry_real_storage_failures(monkeypatch, exc):
    events = []
    conn = FakeConnection()
    monkeypatch.setattr(API, "connect", lambda **kw: conn)
    def fail(conn):
        raise exc
    monkeypatch.setattr(API, "refresh_rule_bridge", fail)
    monkeypatch.setattr(API, "log_event", events.append)
    stop = Stop(4)
    API._retry_startup_rule_bridge(stop)
    assert conn.closed and conn.rolled_back and len(stop.waits) == 1
    assert events[-1]["kind"] == "startup_rule_bridge_failed"


def test_refresh_shutdown_never_opens_writer(monkeypatch):
    monkeypatch.setattr(API, "connect", lambda **kw: pytest.fail("writer after shutdown"))
    API._retry_startup_rule_bridge(Stop(0))
