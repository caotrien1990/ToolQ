"""WHY: failed model attempts are not completed work, even when scanning continues."""
import json

import pytest

from test_qnight_common_cluster_failed import job  # noqa: F401


@pytest.mark.parametrize("failed", [{"a", "b", "c"}, {"b"}])
def test_failed_attempts_never_advance_done_or_pct(job, failed):
    _, work = job
    progress = []
    original = work.set_progress
    def observe(value):
        progress.append(dict(value))
        original(value)
    work.set_progress = observe
    def process(conn, cid):
        return [], {"cluster_failed": "model unavailable"} if cid in failed else {}
    result = work.run_clusters(["a", "b", "c"], process, track_processed=False)
    good = 3 - len(failed)
    assert result["clusters"] == 3, "scan attempt count is retained for compatibility"
    assert result["completed"] == good
    assert progress[-1]["done"] == good
    assert progress[-1]["pct"] == round(good / 3 * 100, 1)
    assert not progress[-1]["finished"]
    expected = [int("a" not in failed), int("a" not in failed) + int("b" not in failed), good]
    assert [p["done"] for p in progress[1:-1]] == expected


def test_previously_processed_counts_once_but_new_failure_does_not(job):
    _, work = job
    work.run_clusters(["old"], lambda c, cid: ([], {}), track_processed=True)
    result = work.run_clusters(["old", "bad"],
                               lambda c, cid: ([], {"cluster_failed": "offline"}),
                               track_processed=True)
    assert result["skipped_processed"] == 1
    assert result["completed"] == 1
    state = json.loads(work.progress.read_text(encoding="utf-8"))
    assert state["done"] == 1 and state["pct"] == 50.


def test_exception_after_failed_cluster_does_not_restore_false_progress(job):
    _, work = job
    def process(conn, cid):
        if cid == "crash":
            raise RuntimeError("unexpected")
        return [], {"cluster_failed": "offline"}
    with pytest.raises(RuntimeError, match="unexpected"):
        work.run_clusters(["failed", "crash"], process, track_processed=False)
    state = json.loads(work.progress.read_text(encoding="utf-8"))
    assert state["failed"] and state["done"] == 0 and state["pct"] == 0.


@pytest.mark.parametrize("cluster_failed", [False, True])
def test_lease_cleanup_error_cannot_rewrite_completed_work(job, monkeypatch, cluster_failed):
    _, work = job

    class BrokenLease:
        def acquire(self, *args, **kwargs):
            return True

        def release(self, *args, **kwargs):
            raise OSError("lease cleanup failed")

    monkeypatch.setattr(work, "lease", BrokenLease())
    stats = {"cluster_failed": "offline"} if cluster_failed else {}
    with pytest.raises(OSError, match="lease cleanup failed"):
        work.run_clusters(["only"], lambda c, cid: ([], stats), track_processed=True)
    state = json.loads(work.progress.read_text(encoding="utf-8"))
    expected = int(not cluster_failed)
    assert state["failed"] is True
    assert state["done"] == expected and state["pct"] == expected * 100
    # Release is housekeeping: it cannot undo a persisted processed receipt,
    # nor turn one failed attempt into negative completed progress.
    receipts = (work.processed_path.read_text(encoding="utf-8")
                if work.processed_path.exists() else "")
    assert bool(receipts.strip()) == (not cluster_failed)
