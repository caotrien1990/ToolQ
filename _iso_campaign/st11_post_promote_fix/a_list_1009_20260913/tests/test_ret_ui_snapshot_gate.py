from contextlib import contextmanager
from dataclasses import replace
from typing import NoReturn

import pytest

from ret_ui_snapshot_gate import WindowProof, run_scheduled_snapshot


def test_missing_live_coordinator_never_opens_database():
    def forbidden(*args) -> NoReturn:
        raise AssertionError("No writer window: no build or publish may run")
    out = run_scheduled_snapshot(None, forbidden, forbidden)
    assert out["status"] == "DEFERRED" and not out["executed"]


@pytest.mark.parametrize("field,value,reason", [
    ("owner", "", "writer_window_identity_unknown"),
    ("lease_id", "", "writer_window_identity_unknown"),
    ("admission_closed", False, "writer_admission_open"),
    ("active_writers", None, "writer_count_unknown"),
    ("active_writers", False, "writer_count_unknown"),
    ("active_writers", 1, "writers_active"),
    ("observed_at", 1.0, "writer_observation_stale"),
    ("observed_at", 101.0, "writer_observation_stale"),
    ("observed_at", float("nan"), "writer_observation_unknown"),
    ("still_owned", lambda: False, "writer_window_not_owned"),
])
def test_unqualified_idle_cannot_open_database(field, value, reason):
    events = []
    proof = replace(WindowProof("owner", "lease", True, 0, 99, lambda: True),
                    **{field: value})
    @contextmanager
    def window():
        events.append("acquire")
        try:
            yield proof
        finally:
            events.append("release")
    def forbidden(*args) -> NoReturn:
        raise AssertionError("An unqualified sample cannot start snapshot I/O")
    out = run_scheduled_snapshot(window, forbidden, forbidden, clock=lambda: 100)
    assert out["reason"] == reason
    assert events == ["acquire", "release"]


def test_build_and_publish_both_hold_exclusive_window():
    events = []
    held = False
    @contextmanager
    def window():
        nonlocal held
        held = True
        try:
            yield WindowProof("owner", "lease", True, 0, 99, lambda: held)
        finally:
            held = False
            events.append("release")
    def build():
        assert held
        events.append("build")
        return {"measurement_contract": "S2.3-R4", "unknown": None}
    def publish(artifact):
        assert held and artifact["unknown"] is None
        events.append("publish")
    out = run_scheduled_snapshot(window, build, publish, clock=lambda: 100)
    assert out["executed"] and events == ["build", "publish", "release"]
    assert not held


@pytest.mark.parametrize("failure", ["build", "contract", "lease", "publish"])
def test_failure_never_reports_success_and_always_releases(failure):
    released = []
    owned = True
    published = []
    @contextmanager
    def window():
        try:
            yield WindowProof("owner", "lease", True, 0, 99, lambda: owned)
        finally:
            released.append(True)
    def build():
        nonlocal owned
        if failure == "build":
            raise OSError("snapshot failed")
        if failure == "lease":
            owned = False
        return {"measurement_contract": "legacy" if failure == "contract" else "S2.3-R4"}
    def publish(artifact):
        if failure == "publish":
            raise OSError("atomic replacement failed")
        published.append(artifact)
    with pytest.raises((OSError, ValueError, RuntimeError)):
        run_scheduled_snapshot(window, build, publish, clock=lambda: 100)
    assert released == [True] and not published
