# -*- coding: utf-8 -*-
"""TQ11: DS-07 caller tests — lease_orchestrator + QNightJob.run_clusters release fence.

Behavior tests (not AST-only). Verifies:
1. lease_orchestrator.process_cluster releases with its own run_id,
   and a foreign run_id cannot release the lease.
2. QNightJob.run_clusters calls lease.release(run_id=self._lease_rid)
   through the real code path (L784), both done and failed paths.
"""
from __future__ import annotations

import ast
import importlib.util
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
QSLEEP = ROOT / "qsleep"
for _p in (QSLEEP, QSLEEP / "ledger", QSLEEP / "controller", QSLEEP / "bin"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))


# ── helpers ─────────────────────────────────────────────────────────────

def _load(name: str, rel: str):
    spec = importlib.util.spec_from_file_location(name, str(ROOT / rel))
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _make_run_clusters_job(tmp_path, mock_lease, job_name="tq11-run-test"):
    """Build a minimal QNightJob via __new__ with enough fields for run_clusters."""
    from clm_qnight_common import QNightJob

    job = QNightJob.__new__(QNightJob)
    job.job = job_name
    job.db = str(tmp_path / "test.db")
    job.ledger = tmp_path
    job.queue = tmp_path / "queue"
    job.lock_dir = tmp_path / "locks"
    job.flag = tmp_path / ("%s.running" % job_name)
    job.progress = tmp_path / ("%s_progress.json" % job_name)
    job.logf = tmp_path / ("%s.log" % job_name)
    job.processed_path = str(tmp_path / "processed.jsonl")
    job.pause_signal = tmp_path / "qnight_pause.json"
    job.final_items = []
    job.lease = mock_lease
    job._lease_key = None
    job._lease_rid = None
    job._yielded = False
    job._max_sec = 0
    job._cap_started = None
    job.log = lambda msg: None
    job.set_progress = lambda d: None
    job.cap_reached = lambda: False
    job.write_final = lambda: tmp_path / "final.jsonl"
    (tmp_path / "queue").mkdir(exist_ok=True)
    (tmp_path / "locks").mkdir(exist_ok=True)
    return job


# ── 1. lease_orchestrator.process_cluster release-fence ──────────────────

def test_tq11_process_cluster_releases_own_run_id(tmp_path):
    """process_cluster acquires with run_id and releases with same run_id."""
    lo = _load("lease_orch_tq11", "qsleep/controller/lease_orchestrator.py")

    called_with = {}
    real_lease = __import__("lease_manager", fromlist=["LeaseManager"]).LeaseManager

    class SpyRelease:
        """Intercepts LeaseManager to record release args."""
        def __init__(self, ledger_dir):
            self._mgr = real_lease(ledger_dir)
        def __getattr__(self, name):
            return getattr(self._mgr, name)
        def release(self, cluster_id, status="done", run_id=None):
            called_with["release_run_id"] = run_id
            return self._mgr.release(cluster_id, status=status, run_id=run_id)

    ledger = str(tmp_path)
    with patch.object(lo, "LeaseManager", SpyRelease):
        result = lo.process_cluster("c-tq11", "run-tq11-own", ledger)

    assert result["status"] == "done"
    assert called_with.get("release_run_id") == "run-tq11-own", (
        "process_cluster must forward its own run_id to release"
    )


def test_tq11_process_cluster_no_lease_release_skips_foreign(tmp_path):
    """A foreign run_id cannot release a lease owned by process_cluster."""
    lo = _load("lease_orch_tq11b", "qsleep/controller/lease_orchestrator.py")

    ledger = str(tmp_path)
    # First: let process_cluster acquire + release normally.
    result = lo.process_cluster("c-tq11b", "run-own", ledger)
    assert result["status"] == "done"

    # Second: try to release with foreign run_id -> should fail (return False).
    from lease_manager import LeaseManager
    mgr = LeaseManager(ledger)
    # Acquire with a different run_id.
    assert mgr.acquire("c-tq11b", "run-other", ttl=600) is True
    # Foreign run_id should NOT release it.
    assert mgr.release("c-tq11b", status="done", run_id="run-own") is False
    assert mgr.is_leased("c-tq11b") is True
    # Correct owner releases.
    assert mgr.release("c-tq11b", status="done", run_id="run-other") is True
    assert mgr.is_leased("c-tq11b") is False


# ── 2. QNightJob.run_clusters release forwards run_id ─────────────────────

def test_tq11_run_clusters_done_releases_with_rid(tmp_path):
    """run_clusters must call lease.release(run_id=self._lease_rid) on done path.

    This exercises the REAL run_clusters code path (L738-L784):
      rid = job-timestamp  ->  self._lease_rid = rid  ->
      finally: self.lease.release(key, 'done', run_id=self._lease_rid)

    A revert of L784 (dropping run_id=self._lease_rid) MUST fail this test
    because the assertion below checks that release receives the run_id kwarg.
    """
    mock_lease = MagicMock()
    mock_lease.acquire.return_value = True
    mock_lease.renew.return_value = True
    mock_lease.release.return_value = True

    def process_fn_done(conn, cid):
        return ([], {})

    job = _make_run_clusters_job(tmp_path, mock_lease)

    with patch("clm_qnight_common.other_job_running", return_value=None), \
         patch("clm_qnight_common.wait_interactive_hold"), \
         patch("clm_qnight_common.qpause_requested", return_value=False), \
         patch("clm_qnight_common.processed_set", return_value=set()), \
         patch("clm_qnight_common.mark_processed"), \
         patch("sqlite3.connect") as mock_connect:
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn

        job.run_clusters(["c-done"], process_fn_done, track_processed=False)

    # acquire must have been called with lease_key, rid, ttl=...
    assert mock_lease.acquire.called
    acquire_args = mock_lease.acquire.call_args
    lease_key_done = acquire_args[0][0]
    rid_from_acquire = acquire_args[0][1]

    # release must have been called with run_id= matching self._lease_rid
    assert mock_lease.release.called
    release_args = mock_lease.release.call_args
    release_status = release_args[0][1] if len(release_args[0]) > 1 else release_args[1].get("status", "done")
    release_rid = release_args[1].get("run_id")

    assert release_status == "done", "done path should release with status='done'"
    assert release_rid is not None, "release() must receive run_id kwarg (L784)"
    assert job._lease_rid is None and job._lease_key is None
    assert release_rid == rid_from_acquire, (
        "run_id passed to release must match the rid from acquire"
    )
    # Verify the lease_key in release matches what was passed to acquire
    release_key = release_args[0][0]
    assert release_key == lease_key_done, "lease_key in release must match acquire"


def test_tq11_run_clusters_failed_releases_with_rid(tmp_path):
    """run_clusters must call lease.release('failed', run_id=self._lease_rid)
    when process_fn raises an exception.

    This exercises the REAL run_clusters code path:
      except Exception: lease_outcome = 'failed'; raise
      finally: self.lease.release(key, lease_outcome, run_id=self._lease_rid)
    """
    mock_lease = MagicMock()
    mock_lease.acquire.return_value = True
    mock_lease.renew.return_value = True
    mock_lease.release.return_value = True

    def process_fn_fail(conn, cid):
        raise RuntimeError("simulated cluster failure")

    job = _make_run_clusters_job(tmp_path, mock_lease, job_name="tq11-fail-test")

    with patch("clm_qnight_common.other_job_running", return_value=None), \
         patch("clm_qnight_common.wait_interactive_hold"), \
         patch("clm_qnight_common.qpause_requested", return_value=False), \
         patch("clm_qnight_common.processed_set", return_value=set()), \
         patch("clm_qnight_common.mark_processed"), \
         patch("sqlite3.connect") as mock_connect:
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn

        import pytest
        with pytest.raises(RuntimeError, match="simulated cluster failure"):
            job.run_clusters(["c-fail"], process_fn_fail, track_processed=False)

    # release must have been called with status='failed' and run_id
    assert mock_lease.release.called
    release_args = mock_lease.release.call_args
    release_status = release_args[0][1] if len(release_args[0]) > 1 else release_args[1].get("status", "done")
    release_rid = release_args[1].get("run_id")

    assert release_status == "failed", "failed path should release with status='failed'"
    assert release_rid is not None, "release() must receive run_id kwarg (L784)"
    assert release_rid == mock_lease.acquire.call_args[0][1]
    assert job._lease_rid is None and job._lease_key is None


def _release_calls(tree, function_name):
    function = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == function_name
    )
    return [
        node
        for node in ast.walk(function)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "release"
    ]


def test_tq11_source_release_has_run_id_param():
    """Every relevant release call keeps the lease ownership token."""
    targets = (
        (ROOT / "qsleep" / "controller" / "lease_orchestrator.py", "process_cluster"),
        (ROOT / "qsleep" / "bin" / "clm_qnight_common.py", "run_clusters"),
    )
    for path, function_name in targets:
        calls = _release_calls(ast.parse(path.read_text(encoding="utf-8")), function_name)
        assert calls, (path, function_name)
        missing_run_id = [
            call
            for call in calls
            if not any(keyword.arg == "run_id" for keyword in call.keywords)
        ]
        assert not missing_run_id, (path, function_name)
