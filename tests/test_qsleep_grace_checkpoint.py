"""WHY: a query between QSleep model calls must retain its post-release grace."""
import json
from types import SimpleNamespace

import pytest

from clm_lib import interactive_hold as ih
from test_qsleep_audit_clean_lease_ttl import lo


def test_qsleep_observes_a_query_released_before_model_checkpoint(tmp_path, monkeypatch):
    gate = tmp_path / "interactive_gate.json"
    gate.write_text(json.dumps({"until": 0, "released_at": 100}), encoding="utf-8")
    monkeypatch.setattr(ih, "GATE_PATH", gate)
    monkeypatch.setenv("CLM_QNIGHT_INTERACTIVE_GRACE_S", "60")
    # UTC evaluates the persisted lease; monotonic measures time spent parked.
    clock, sleeps, logs = [150., 5000.], [], []
    monkeypatch.setattr(ih, "time", SimpleNamespace(
        time=lambda: clock[0], monotonic=lambda: clock[1]))
    monkeypatch.setattr(lo, "time", ih.time)
    monkeypatch.setattr(ih, "_poll", lambda: 1.)
    monkeypatch.setattr(lo, "_log_event", lambda *a, **kw: logs.append((a, kw)))
    real_wait = ih.wait_clear
    def sleep(seconds):
        sleeps.append(seconds)
        clock[0] += seconds
        clock[1] += seconds
    monkeypatch.setattr(ih, "wait_clear", lambda **kw: real_wait(**kw, sleep_fn=sleep))
    assert lo._yield_to_interactive(tmp_path, "qdreamer2") == 10.
    assert len(sleeps) == 10, "grace must sleep, not spin"
    assert len(logs) == 2
    assert logs[-1][1]['waited_s'] == 10., 'completed yield must report elapsed time'


def test_grace_wait_obeys_max_wait_and_notices_renewed_lease(tmp_path, monkeypatch):
    gate = tmp_path / "interactive_gate.json"
    gate.write_text(json.dumps({"until": 0, "released_at": 100}), encoding="utf-8")
    clock = [100., 5000.]
    monkeypatch.setattr(ih, "time", SimpleNamespace(
        time=lambda: clock[0], monotonic=lambda: clock[1]))
    monkeypatch.setattr(ih, "_poll", lambda: .5)
    def sleep(seconds):
        clock[0] += seconds
        clock[1] += seconds
        gate.write_text(json.dumps({"until": 200, "released_at": 100}), encoding="utf-8")
    assert ih.wait_clear(gate, max_wait=2., sleep_fn=sleep, grace_s=60.) == 2.
    assert ih.active(gate), "bounded wait must not clear another reader's lease"


@pytest.mark.parametrize("value,expected", [
    ("nan", 60.), ("inf", 60.), ("-1", 60.), ("601", 60.), ("bad", 60.),
    ("0", 0.), ("2.5", 2.5),
])
def test_grace_configuration_is_bounded(value, expected, monkeypatch):
    monkeypatch.setenv("CLM_QNIGHT_INTERACTIVE_GRACE_S", value)
    assert ih.background_grace_seconds() == expected


def test_disabled_grace_does_not_delay_qsleep(tmp_path, monkeypatch):
    gate = tmp_path / "interactive_gate.json"
    gate.write_text(json.dumps({"until": 0, "released_at": 100}), encoding="utf-8")
    monkeypatch.setattr(ih, "GATE_PATH", gate)
    monkeypatch.setattr(ih.time, "time", lambda: 101.)
    monkeypatch.setenv("CLM_QNIGHT_INTERACTIVE_GRACE_S", "0")
    monkeypatch.setattr(ih, "wait_clear", lambda **kw: pytest.fail("no live hold or grace"))
    assert lo._yield_to_interactive(tmp_path, "qremer") == 0.
