"""WHY: a live interactive lease must not trap a scheduling tick or exceed a poll budget."""
from types import SimpleNamespace

import pytest
from clm_lib import interactive_hold as hold
from test_qnight_admission_resident import resident  # noqa: F401


def test_resident_returns_to_scheduler_during_interactive(resident, monkeypatch):
    import clm_qnight_common as common
    monkeypatch.setattr(common, "interactive_gate_active", lambda: True)
    monkeypatch.setattr(common, "wait_interactive_hold",
                        lambda *a, **kw: pytest.fail("resident must not wait inside cycle"))
    monkeypatch.setattr(resident, "qsleep_active", lambda: pytest.fail("work after active hold"))
    assert resident.cycle() == "paused(interactive)"


def test_bounded_poll_does_not_oversleep_deadline(monkeypatch):
    monkeypatch.setattr(hold, "active", lambda *a: True)
    monkeypatch.setattr(hold, "_poll", lambda: .5)
    sleeps, elapsed = [], [0.]
    # Sleep and its elapsed clock must share one seam; a no-op sleep otherwise
    # spins against the real OS clock and tests scheduler jitter instead.
    monkeypatch.setattr(hold, "time", SimpleNamespace(monotonic=lambda: elapsed[0]))
    def sleep(seconds):
        sleeps.append(seconds)
        elapsed[0] += seconds
    assert hold.wait_clear(max_wait=.03, sleep_fn=sleep) == pytest.approx(.03)
    assert sleeps == [pytest.approx(.03)]


def test_embed_parking_is_bounded_and_keeps_writer_released(monkeypatch):
    import clm_semantic_embed as embed
    import sqlite3
    sleeps = []
    monkeypatch.setattr(hold, "active", lambda *a: True)
    monkeypatch.setattr(hold, "wait_clear", lambda **kw: sleeps.append(kw) or 1.)
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("CREATE TABLE t(v)")
        conn.execute("INSERT INTO t VALUES(1)")
        stats = {}
        assert embed._park_if_interactive_hold(conn, stats, True)
        assert not conn.in_transaction
        assert sleeps and 0 < sleeps[0].get("max_wait", 0) <= 1.
        assert stats["interactive_wait_seconds"] == 1.
    finally:
        conn.close()
