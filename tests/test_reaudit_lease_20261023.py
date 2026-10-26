"""WHY: callback failure must release only its own lease, without publishing success."""
import pytest
from test_tq11_ds07_callers import _load


@pytest.mark.parametrize("exc", [RuntimeError("callback failed"), KeyboardInterrupt()])
def test_callback_failure_releases_lease_and_preserves_original_error(tmp_path, exc):
    lo = _load("reaudit_lease", "qsleep/controller/lease_orchestrator.py")
    def fail(*args):
        raise exc
    with pytest.raises(type(exc)):
        lo.process_cluster("cluster", "run", str(tmp_path), fail)
    manager = lo.LeaseManager(str(tmp_path))
    assert not manager.is_leased("cluster")
    assert "cluster" not in lo._read_processed_set(str(tmp_path))
    assert lo.process_cluster("cluster", "retry", str(tmp_path))["status"] == "done"


def test_callback_failure_never_releases_replacement_owner(tmp_path, monkeypatch):
    lo = _load("reaudit_lease_replacement", "qsleep/controller/lease_orchestrator.py")
    replacement = lo.LeaseManager(str(tmp_path))
    def fail(cid, rid):
        assert replacement.release(cid, status="failed", run_id=rid)
        assert replacement.acquire(cid, "replacement", ttl=600)
        raise RuntimeError("callback failed")
    with pytest.raises(RuntimeError, match="callback failed"):
        lo.process_cluster("cluster", "run", str(tmp_path), fail)
    assert replacement.is_leased("cluster")
    assert replacement.release("cluster", run_id="replacement")

def test_processed_lookup_parses_only_new_receipts(tmp_path, monkeypatch):
    """WHY: cluster cost must depend on new journal bytes, not all history."""
    import json
    from types import SimpleNamespace
    lo = _load("reaudit_lease_tail", "qsleep/controller/lease_orchestrator.py")
    path = tmp_path / lo.PROCESSED_LOG
    path.write_text("".join(json.dumps({"cluster_id": str(i), "status": "done"}) + "\n"
                            for i in range(100)), encoding="utf-8")
    parsed = []
    def loads(value):
        parsed.append(value)
        return json.loads(value)
    monkeypatch.setattr(lo, "json", SimpleNamespace(loads=loads, dumps=json.dumps))
    for i in range(20):
        assert lo.process_cluster("new-" + str(i), "run", str(tmp_path))["status"] == "done"
        assert lo.process_cluster("new-" + str(i), "run", str(tmp_path))["status"] == "skipped"
    assert len(parsed) <= 120, "historical receipts must not be reparsed per cluster"


@pytest.mark.parametrize("change", ["append", "replace", "truncate", "rewrite"])
def test_processed_lookup_tracks_external_journal_changes(tmp_path, change):
    """WHY: the optimization must not hide another process's receipts or rotation."""
    import json
    lo = _load("reaudit_lease_external", "qsleep/controller/lease_orchestrator.py")
    path = tmp_path / lo.PROCESSED_LOG
    record = lambda cid: json.dumps({"cluster_id": cid, "status": "done"}) + "\n"
    path.write_text(record("aaa"), encoding="utf-8")
    assert lo._read_processed_set(str(tmp_path)) == {"aaa"}
    if change == "append":
        with path.open("a", encoding="utf-8") as stream:
            stream.write(record("bbb"))
        expected = {"aaa", "bbb"}
    elif change == "replace":
        replacement = tmp_path / "replacement.jsonl"
        replacement.write_text(record("bbb"), encoding="utf-8")
        replacement.replace(path)
        expected = {"bbb"}
    elif change == "truncate":
        path.write_text("", encoding="utf-8")
        expected = set()
    else:
        import os
        before = path.stat()
        path.write_text(record("bbb"), encoding="utf-8")
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns + 1000000))
        expected = {"bbb"}
    assert lo._read_processed_set(str(tmp_path)) == expected


def test_partial_receipt_waits_for_newline_and_non_objects_are_ignored(tmp_path):
    """WHY: a concurrent append must not turn an unfinished record into success."""
    lo = _load("reaudit_lease_fragment", "qsleep/controller/lease_orchestrator.py")
    path = tmp_path / lo.PROCESSED_LOG
    path.write_text('null\n[]\n42\n{"cluster_id":"half","status":"done"}', encoding="utf-8")
    assert lo._read_processed_set(str(tmp_path)) == set()
    with path.open("a", encoding="utf-8") as stream:
        stream.write("\n")
    assert lo._read_processed_set(str(tmp_path)) == {"half"}


def test_receipt_published_during_acquire_prevents_duplicate_callback(tmp_path, monkeypatch):
    """WHY: another owner can complete between the fast check and lease acquire."""
    import json
    from unittest.mock import Mock
    lo = _load("reaudit_lease_acquire_race", "qsleep/controller/lease_orchestrator.py")
    real = lo.LeaseManager
    class CompletingManager(real):
        def acquire(self, cluster_id, run_id, ttl):
            path = tmp_path / lo.PROCESSED_LOG
            path.write_text(json.dumps({"cluster_id": cluster_id, "status": "done"}) + "\n",
                            encoding="utf-8")
            return super().acquire(cluster_id, run_id, ttl=ttl)
    monkeypatch.setattr(lo, "LeaseManager", CompletingManager)
    callback = Mock()
    assert lo.process_cluster("race", "run", str(tmp_path), callback)["status"] == "skipped"
    callback.assert_not_called()
    assert not real(str(tmp_path)).is_leased("race")


def test_append_idempotency_still_observes_external_receipt(tmp_path):
    """WHY: cached membership may not create duplicate receipts from another writer."""
    import json
    lo = _load("reaudit_lease_idempotency", "qsleep/controller/lease_orchestrator.py")
    assert lo._append_processed(str(tmp_path), "a", "done", "run")
    assert not lo._append_processed(str(tmp_path), "a", "done", "run")
    path = tmp_path / lo.PROCESSED_LOG
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps({"cluster_id": "b", "status": "done",
                                 "idempotency_key": "run:b"}) + "\n")
    assert not lo._append_processed(str(tmp_path), "b", "done", "run")
    assert len(path.read_text(encoding="utf-8").splitlines()) == 2

def test_rollback_receipt_does_not_suppress_later_completion(tmp_path):
    """WHY: rollback is a transition, not proof that this cluster finished."""
    lo = _load("reaudit_lease_rollback_receipt", "qsleep/controller/lease_orchestrator.py")
    assert lo._append_processed(str(tmp_path), "a", "pending_rollback", "run")
    assert lo._append_processed(str(tmp_path), "a", "done", "run")
    assert lo._read_processed_set(str(tmp_path)) == {"a"}
    assert not lo._append_processed(str(tmp_path), "a", "done", "run")


def test_append_refuses_unfinished_external_tail(tmp_path):
    """WHY: merging our JSON into a partial record would silently lose completion."""
    lo = _load("reaudit_lease_incomplete_append", "qsleep/controller/lease_orchestrator.py")
    path = tmp_path / lo.PROCESSED_LOG
    path.write_text('{"cluster_id":"external"', encoding="utf-8")
    before = path.read_bytes()
    with pytest.raises(RuntimeError, match="incomplete"):
        lo._append_processed(str(tmp_path), "a", "done", "run")
    assert path.read_bytes() == before
