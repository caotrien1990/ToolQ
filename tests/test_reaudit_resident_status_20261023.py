"""WHY: sysexits TEMPFAIL remains deferred when a bounded stdout tail loses JSON."""
import pytest
from test_qnight_admission_resident import resident  # noqa: F401


@pytest.mark.parametrize("stdout", ["", "truncated-summary..."])
def test_tempfail_without_summary_is_deferred_and_logged(resident, monkeypatch, stdout):
    logs = []
    monkeypatch.setattr(resident, "_log", logs.append)
    monkeypatch.setattr(resident, "_run_capture_tree", lambda *a, **k: (75, stdout, "", None))
    assert resident.run_qnight_low() is None
    assert any("RESULT=deferred_phase" in line and "summary_source=unavailable" in line and "rc=75" in line for line in logs)


def test_capture_failure_still_dominates_tempfail(resident, monkeypatch):
    monkeypatch.setattr(resident, "_run_capture_tree", lambda *a, **k: (75, "", "", "kick_timeout"))
    assert resident.run_qnight_low() is False
