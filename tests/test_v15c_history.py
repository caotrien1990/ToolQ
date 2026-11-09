"""WHY: a new model behind the same endpoint cannot inherit the previous epoch."""
import json

from clm_lib.qnight_history import from_ledger
from qsleep.state_io import atomic_write_json


def mark(ledger, stamps):
    ledger.mkdir(parents=True, exist_ok=True)
    (ledger / "processed_clusters.jsonl").write_text("".join(
        json.dumps(dict(backend="local", model="same-name", completed_at=t)) + "\n" for t in stamps))


def entry(ledger, token, fingerprint, stamp, *, epoch=0., gaps=None):
    atomic_write_json(ledger / "qnight_pass_results" / (token*32 + ".json"),
                      {"timestamp": stamp, "final": True, "summary": {
                          "calibration": {"fingerprint": fingerprint, "backend": "local",
                                          "model": "same-name", "epoch_started_at": epoch},
                          "progress": {"phase_gaps": gaps or []}}})


def config(fingerprint, **extra):
    return dict(backend="local", model="same-name",
                model_fingerprint={"sha256": fingerprint}, **extra)


def test_model_change_excludes_previous_epoch_even_without_updated_field(tmp_path):
    mark(tmp_path, [100., 200., 300., 400.])
    entry(tmp_path, "a", "old", 350.)
    entry(tmp_path, "b", "new", 500., epoch=360., gaps=[25.])
    metrics = from_ledger(tmp_path, config("new"))
    assert metrics["markers"] == 1 and metrics["epoch_started_at"] == 360.
    assert metrics["phase_fresh_seconds"] == 25.


def test_first_new_model_pass_does_not_use_old_same_name_markers(tmp_path):
    mark(tmp_path, [100., 200.])
    metrics = from_ledger(tmp_path, config("new", calibration_since=250.))
    assert metrics["markers"] == 0
    assert metrics["provisional"] and metrics["quiet_seconds"] >= 2593.92


def test_phase_and_wait_samples_obey_same_marker_window(tmp_path):
    mark(tmp_path, range(1, 1002))
    entry(tmp_path, "a", "fp", 1., gaps=[99999.])
    entry(tmp_path, "b", "fp", 1001., gaps=[20., 30.])
    metrics = from_ledger(tmp_path, config("fp"))
    assert metrics["markers"] == 1000 and metrics["phase_samples"] == 2
    assert metrics["phase_fresh_seconds"] == 30.


def test_no_phase_observations_remains_explicitly_unverified(tmp_path):
    metrics = from_ledger(tmp_path, config("fp"))
    assert metrics["phase_fresh_seconds"] is None and metrics["phase_samples"] == 0
