"""Sprint 3 (MODEL_BACKEND_DOWN campaign): the defer outcome must survive
the metadata process boundary.

Three contracts are pinned here:

1. Exit rule (clm_qtask_metadata.main): a printed defer payload
   (deferred=True, error_name in the runner's defer set) exits 0, so
   _run_with_watchdog returns the stdout JSON instead of flattening it
   into an "err:" string; any other not-ok payload exits 1.
2. Precedence guard (clm_qnight_common.run_clusters): a result that is
   BOTH deferred AND carries failed_clusters keeps
   error_name="MODEL_UNAVAILABLE" -- the failed-clusters block must not
   overwrite the verdict name with "CLUSTER_FAILURES" (the
   failed_clusters list itself stays for accounting).
3. Bookkeeping guard (clm_qtask_metadata.main): the post-run
   count_metadata_remaining overwrite is wrapped in a NESTED try/except
   inside main's outer try; a bookkeeping exception keeps the
   run_clusters outcome and never propagates to the outer except chain
   (so Sprint 4's generic branch can never relabel it
   METADATA_PHASE_ABORT).

State files are isolated via tmp_path harnesses (the cluster_failed /
tmp-ledger patterns); the live ledger is never touched.
"""
from __future__ import annotations

import importlib.util
import inspect
import json
import sys
import types
from pathlib import Path
from typing import Any

import pytest

from test_memory_pipeline_progress import prepare
from test_room_1809_metadata_breaker import _main_harness

ROOT = Path(__file__).resolve().parents[1]
QBIN = ROOT / "qsleep" / "bin"
METADATA_PATH = QBIN / "clm_qtask_metadata.py"
RUNNER_PATH = QBIN / "clm_qnight_runner.py"
_METADATA_NAME = "test_sprint3_metadata_module"
_MISSING = object()


@pytest.fixture
def metadata(monkeypatch):
    previous = sys.modules.get(_METADATA_NAME, _MISSING)
    spec = importlib.util.spec_from_file_location(_METADATA_NAME, METADATA_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[_METADATA_NAME] = module
    try:
        spec.loader.exec_module(module)
        monkeypatch.setattr(module, "require_local", lambda *args, **kwargs: None)
        monkeypatch.setattr(module, "qpause_requested", lambda signal: False)
        yield module
    finally:
        if isinstance(previous, types.ModuleType):
            sys.modules[_METADATA_NAME] = previous
        else:
            sys.modules.pop(_METADATA_NAME, None)


def _load_common():
    if str(QBIN) not in sys.path:
        sys.path.insert(0, str(QBIN))
    spec = importlib.util.spec_from_file_location(
        "_qnight_common_s3", QBIN / "clm_qnight_common.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules["_qnight_common_s3"] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop("_qnight_common_s3", None)
    return module


@pytest.fixture
def job(tmp_path):
    """QNightJob with tmp ledger/queue (the cluster_failed harness)."""
    qc = _load_common()
    ledger = tmp_path / "qsleep" / "ledger"
    queue = tmp_path / "qsleep" / "queue"
    ledger.mkdir(parents=True)
    queue.mkdir(parents=True)
    j = qc.QNightJob("metadata", db=":memory:", ledger=ledger, queue=queue)
    try:
        yield qc, j
    finally:
        try:
            j.cleanup(release_after=False)
        except Exception:
            pass


def _load_runner() -> Any:
    spec = importlib.util.spec_from_file_location(
        "_qnight_runner_s3", RUNNER_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules["_qnight_runner_s3"] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop("_qnight_runner_s3", None)
    return module


DEFERRED_RESULT = {"ok": False, "deferred": True,
                   "error_name": "MODEL_UNAVAILABLE",
                   "reason": "transport_other streak=3",
                   "candidates": 0, "incomplete": True, "drained": False}


# 1. Text-path test: the defer must survive main()'s print + rc and the
# runner's text-path normalizer, exactly the boundary where it dies today.
def test_metadata_defer_survives_text_boundary(monkeypatch, capsys, tmp_path, metadata):
    cleanups = _main_harness(monkeypatch, metadata, tmp_path,
                              lambda: dict(DEFERRED_RESULT))
    monkeypatch.setattr(metadata, "count_metadata_remaining", lambda db: 4)
    rc = metadata.main()
    assert rc == 0
    printed = capsys.readouterr().out
    payload = json.loads(printed)
    assert payload["ok"] is False
    assert payload["deferred"] is True
    assert payload["error_name"] == "MODEL_UNAVAILABLE"
    # remaining/drained/incomplete after main's overwrite (:515-517 shape):
    assert payload["remaining"] == 4
    assert payload["drained"] is False
    assert payload["incomplete"] is True
    assert cleanups == [False]
    runner = _load_runner()
    normalized = runner._normalize_phase_result(printed)
    assert normalized["ok"] is False
    assert normalized["deferred"] is True
    assert normalized["error_name"] == "MODEL_UNAVAILABLE"


# 2. Mixed-defer regression through the REAL run_clusters: earlier
# cluster_failed, later cluster defers -> the defer wins the verdict name.
def test_defer_survives_failed_clusters(monkeypatch, tmp_path, capsys, job):
    _qc, j = job
    seen = []

    def process(conn, cid):
        seen.append(cid)
        if cid == "c1":
            return [], {"candidates": 0, "attempted": 1, "errors": 1,
                        "cluster_failed": "MODEL_REQUEST_FAILURES attempted=1 errors=1 first=TimeoutError"}
        return [], {"candidates": 0, "attempted": 0, "errors": 0,
                    "deferred": True, "error_name": "MODEL_UNAVAILABLE",
                    "reason": "transport_other streak=3"}

    result = j.run_clusters(["c1", "c2"], process, track_processed=False)
    assert seen == ["c1", "c2"]
    assert result["deferred"] is True
    assert result["error_name"] == "MODEL_UNAVAILABLE"
    assert result["failed_clusters"], "the failed_clusters list stays for accounting"
    assert result["failed_clusters"][0]["cluster"] == "c1"

    # Feed the mixed result through the runner's defer-gate classification
    # (the prepare harness runs the real runner main with tmp state files).
    mod, _states, _calls = prepare(monkeypatch, tmp_path)
    original = mod._run_phase_with_retry

    def run(cmd, job_key, name, *args, **kwargs):
        if name == "p1_metadata":
            return dict(result), 0, []
        return original(cmd, job_key, name, *args, **kwargs)

    monkeypatch.setattr(mod, "_run_phase_with_retry", run)
    assert mod.main() == 75
    emitted = json.loads(capsys.readouterr().out.splitlines()[-1])
    deferred_names = [entry["phase"] for entry in emitted["deferred_phases"]]
    assert "p1_metadata" in deferred_names
    assert not emitted.get("failed_phases")
    assert "p1_metadata" not in emitted["done"]


# 3. Bookkeeping guard: a raising count must not destroy a defer outcome.
def test_bookkeeping_guard_keeps_defer_outcome(monkeypatch, capsys, tmp_path, metadata):
    deferred = dict(DEFERRED_RESULT, remaining=9)
    _main_harness(monkeypatch, metadata, tmp_path, lambda: dict(deferred))

    def boom(db):
        raise RuntimeError("db locked")

    monkeypatch.setattr(metadata, "count_metadata_remaining", boom)
    rc = metadata.main()
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["deferred"] is True
    assert payload["error_name"] == "MODEL_UNAVAILABLE"
    # run_clusters' own values are kept -- never fabricated, never None here:
    assert payload["remaining"] == 9
    assert payload["drained"] is False
    assert payload["incomplete"] is True


# 4. Bookkeeping guard with an ok outcome: payload unchanged, exit ok.
def test_bookkeeping_guard_keeps_ok_outcome(monkeypatch, capsys, tmp_path, metadata):
    ok_result = {"ok": True, "candidates": 3, "remaining": 5,
                 "drained": False, "incomplete": True}
    _main_harness(monkeypatch, metadata, tmp_path, lambda: dict(ok_result))

    def boom(db):
        raise RuntimeError("db locked")

    monkeypatch.setattr(metadata, "count_metadata_remaining", boom)
    rc = metadata.main()
    assert rc in (0, None)
    payload = json.loads(capsys.readouterr().out)
    assert payload == ok_result


# 5. Composed guard test (Sprint-3-executable form): Sprint 4's generic
# except-Exception branch does not exist yet, so the discriminating
# behaviour is pinned two ways: (a) behaviourally -- with the count
# raising, main still prints the defer payload and returns 0, and no
# METADATA_PHASE_ABORT appears (without the nested guard the exception
# propagates out of main entirely: no payload, no rc); (b) structurally
# -- the guard's except sits INSIDE main's outer try, before the outer
# except chain, which is the placement that will shield the defer from
# the generic branch the moment Sprint 4 adds it.
def test_bookkeeping_guard_shields_defer_from_generic_branch(monkeypatch, capsys, tmp_path, metadata):
    _main_harness(monkeypatch, metadata, tmp_path,
                  lambda: dict(DEFERRED_RESULT, remaining=9))

    def boom(db):
        raise RuntimeError("db locked")

    monkeypatch.setattr(metadata, "count_metadata_remaining", boom)
    rc = metadata.main()
    out = capsys.readouterr().out
    assert rc == 0
    assert "METADATA_PHASE_ABORT" not in out
    payload = json.loads(out)
    assert payload["deferred"] is True
    assert payload["error_name"] == "MODEL_UNAVAILABLE"
    assert payload["remaining"] == 9

    source = inspect.getsource(metadata.main)
    count_at = source.index("count_metadata_remaining(args.db)")
    run_at = source.index("job.run_clusters")
    outer_except_at = source.index("except QNightYielded")
    nested_try_at = source.rindex("try:", run_at, count_at)
    nested_except_at = source.index("except Exception", count_at)
    assert run_at < nested_try_at < count_at < nested_except_at < outer_except_at


# 6. Boundary negative: a true failure (non-defer, not-ok) returns 1.
def test_true_failure_returns_1(monkeypatch, capsys, tmp_path, metadata):
    failure = {"ok": False, "error_name": "CLUSTER_FAILURES",
               "error": "1/1 cluster loi: synthetic", "candidates": 0,
               "incomplete": True, "drained": False}
    _main_harness(monkeypatch, metadata, tmp_path, lambda: dict(failure))
    monkeypatch.setattr(metadata, "count_metadata_remaining", lambda db: 2)
    assert metadata.main() == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["error_name"] == "CLUSTER_FAILURES"
    assert not payload.get("deferred")
    assert payload["remaining"] == 2


# 7. Boundary negative: a MetadataPhaseError payload returns 1 with its
# error_name in the printed payload (the Sprint 2 branch, unchanged).
def test_metadata_phase_error_returns_1_with_name(monkeypatch, capsys, tmp_path, metadata):
    def raising():
        raise metadata.MetadataPhaseError(
            "METADATA_UNCLASSIFIED", "unclassified_error streak=3")

    _main_harness(monkeypatch, metadata, tmp_path, raising)
    monkeypatch.setattr(metadata, "count_metadata_remaining", lambda db: 7)
    assert metadata.main() == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is False
    assert payload["error_name"] == "METADATA_UNCLASSIFIED"
    assert not payload.get("deferred")


# 8. Runner-level integration (existing prepare-harness style): a fake
# deferred metadata result defers the pass (exit 75), never fails it.
def test_runner_deferred_metadata_result_defers_pass(monkeypatch, tmp_path, capsys):
    mod, _states, _calls = prepare(monkeypatch, tmp_path)
    original = mod._run_phase_with_retry

    def run(cmd, job_key, name, *args, **kwargs):
        if name == "p1_metadata":
            return dict(DEFERRED_RESULT), 0, []
        return original(cmd, job_key, name, *args, **kwargs)

    monkeypatch.setattr(mod, "_run_phase_with_retry", run)
    assert mod.main() == 75
    emitted = json.loads(capsys.readouterr().out.splitlines()[-1])
    deferred_names = [entry["phase"] for entry in emitted["deferred_phases"]]
    assert "p1_metadata" in deferred_names
    assert not emitted.get("failed_phases")
    assert "p1_metadata" not in emitted["done"]


# 9. Runner-level integration: a true-failure metadata result still
# lands in failed_phases.
def test_runner_true_failure_metadata_result_fails_pass(monkeypatch, tmp_path, capsys):
    mod, _states, _calls = prepare(monkeypatch, tmp_path)
    original = mod._run_phase_with_retry
    failure = {"ok": False, "error_name": "METADATA_UNCLASSIFIED",
               "error": "unclassified_error streak=3",
               "incomplete": True, "drained": False}

    def run(cmd, job_key, name, *args, **kwargs):
        if name == "p1_metadata":
            return dict(failure), 0, []
        return original(cmd, job_key, name, *args, **kwargs)

    monkeypatch.setattr(mod, "_run_phase_with_retry", run)
    assert mod.main() == 1
    emitted = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert emitted["failed_phases"] == ["p1_metadata"]
