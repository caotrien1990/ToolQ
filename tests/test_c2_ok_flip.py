"""WHY (C2 step 2 flip, R4 2026-11-28, muse confirmed B2): the monolith
run summary's top-level ok/status must reflect INGEST truth, not the
cleanup-defer safety hold. A run that ingested everything but deferred
changed-directory cleanup is a SUCCESS (ok=true, status=complete) while
cleanup_deferred_total stays visible as a separate stats/debt signal.

Conditions muse attached to the flip (report MUSE1 B2):
  (a) cleanup_deferred_total stays top-level in the summary head;
  (b) the fwdefer log probe is untouched (separate debt signal);
  (c) runner.ps1 labels come from details[].processing_complete on stdout,
      not ok/status -- re-verified by test_ingest_watcher_reliability.py;
  (d) R3 (additive fields) committed first (7c8011b).

Reuses the R3 _run_monolith driver (same main() stub pattern); no existing
test is modified.
"""
from __future__ import annotations

from test_c2_ingest_status_and_busy_defer import _run_monolith


def _row(**extra):
    base = {"path": "r", "zone": "Z1", "inserted": 1, "deleted": 0,
            "ttl_purged": 0, "processing_complete": True, "errors": []}
    base.update(extra)
    return base


def test_flip_complete_ingest_with_cleanup_defer_is_ok(monkeypatch, tmp_path):
    # The live C2 case (muse B2): ingest done, cleanup deferred 9 dirs.
    # After the flip this is ok=true/complete, and the defer count survives.
    code, s = _run_monolith(monkeypatch, tmp_path,
                            [_row(cleanup_deferred_dirs=9)])
    assert s["ok"] is True
    assert s["status"] == "complete"
    assert s["ingest_ok"] is True
    assert s["ingest_status"] == "complete"
    assert s["cleanup_deferred_total"] == 9
    assert s["details"][0]["cleanup_deferred_dirs"] == 9
    assert code == 0


def test_flip_incomplete_processing_is_partial(monkeypatch, tmp_path):
    code, s = _run_monolith(monkeypatch, tmp_path,
                            [_row(processing_complete=False)])
    assert s["ok"] is False
    assert s["status"] == "partial"
    assert s["ingest_ok"] is False
    assert s["ingest_status"] == "partial"
    assert code == 0  # exit code keyed on failed only, unchanged


def test_flip_failed_beats_everything(monkeypatch, tmp_path):
    code, s = _run_monolith(monkeypatch, tmp_path,
                            [_row(processing_complete=False, file_errors=2,
                                  cleanup_deferred_dirs=3)])
    assert s["ok"] is False
    assert s["status"] == "failed"
    assert s["ingest_status"] == "failed"
    assert s["cleanup_deferred_total"] == 3
    assert code == 1


def test_flip_overrun_is_partial_not_complete(monkeypatch, tmp_path):
    code, s = _run_monolith(monkeypatch, tmp_path, [_row()],
                            elapsed=400.0, run_max=300.0)
    assert s["ok"] is False
    assert s["status"] == "partial"
    assert s["ingest_status"] == "partial"
    assert code == 0


def test_flip_clean_run_stays_complete(monkeypatch, tmp_path):
    code, s = _run_monolith(monkeypatch, tmp_path, [_row()])
    assert s["ok"] is True
    assert s["status"] == "complete"
    assert s["cleanup_deferred_total"] == 0
    assert code == 0


def test_flip_defer_total_sums_but_never_lowers_status(monkeypatch, tmp_path):
    code, s = _run_monolith(monkeypatch, tmp_path,
                            [_row(cleanup_deferred_dirs=2),
                             _row(cleanup_deferred_dirs=5), _row()])
    assert s["ok"] is True and s["status"] == "complete"
    assert s["cleanup_deferred_total"] == 7
    assert code == 0
