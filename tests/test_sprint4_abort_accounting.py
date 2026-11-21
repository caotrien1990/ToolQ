"""Sprint 4 (MODEL_BACKEND_DOWN campaign): abort accounting -- a phase
that raises mid-run must still leave a final, and a generic abort in
metadata main must still leave a payload.

Contracts pinned here:

1. Failed final (clm_qnight_common.QNightJob.write_failed_final):
   on the run_clusters BaseException path, after rollback and the
   set_progress block, the job writes the candidates accumulated so
   far as bare JSONL lines (write_final's shape) PLUS exactly one
   terminal marker line carrying _qnight_final_marker == "failed",
   the exception's type+message, the candidate count and
   clusters_completed (run_clusters' own local: already-processed
   plus this run's clean clusters). With zero completed clusters the
   file holds only the marker. The write is guarded inside the
   handler: if it raises, the original exception still propagates
   unchanged. The success path is untouched (byte-identical final).
2. Generic abort payload (clm_qtask_metadata.main): a generic
   except Exception branch AFTER the specific branches prints the
   Sprint 2 guarded payload (_failure_payload) with
   error_name="METADATA_PHASE_ABORT" and returns 1; with the
   remaining-counter raising, remaining is None and the payload is
   still printed.

State files are isolated via tmp_path harnesses (the cluster_failed /
tmp-ledger patterns and the breaker module's _main_harness); the live
ledger is never touched. Every main-level stub job carries
final_items = [] (the plan's test-stub rule, via _main_harness).
"""
from __future__ import annotations

import importlib.util
import json
import sys
import types
from pathlib import Path

import pytest

from test_room_1809_metadata_breaker import _main_harness

ROOT = Path(__file__).resolve().parents[1]
QBIN = ROOT / "qsleep" / "bin"
METADATA_PATH = QBIN / "clm_qtask_metadata.py"
_METADATA_NAME = "test_sprint4_metadata_module"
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
        "_qnight_common_s4", QBIN / "clm_qnight_common.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules["_qnight_common_s4"] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop("_qnight_common_s4", None)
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
        yield qc, j, queue
    finally:
        try:
            j.cleanup(release_after=False)
        except Exception:
            pass


def _finals(queue):
    return sorted(queue.glob("*-final-*.jsonl"))


def _lines(path):
    return path.read_text(encoding="utf-8").splitlines()


# a. Process raising on cluster 2 of 3 -> failed final exists; its last
# line is the marker; candidates == cluster 1's candidate count;
# clusters_completed == 1 (no already-processed clusters).
def test_failed_final_written_when_process_raises_on_second_cluster(job):
    _qc, j, queue = job
    seen = []

    def process(conn, cid):
        seen.append(cid)
        if cid == "c1":
            return [{"dp": 1}, {"dp": 2}], {"candidates": 2}
        raise RuntimeError("boom on c2")

    with pytest.raises(RuntimeError, match="boom on c2"):
        j.run_clusters(["c1", "c2", "c3"], process, track_processed=False)

    assert seen == ["c1", "c2"]
    finals = _finals(queue)
    assert len(finals) == 1, [f.name for f in finals]
    lines = _lines(finals[0])
    assert len(lines) == 3
    assert json.loads(lines[0]) == {"dp": 1}
    assert json.loads(lines[1]) == {"dp": 2}
    marker = json.loads(lines[-1])
    assert marker["_qnight_final_marker"] == "failed"
    assert marker["job"] == "metadata"
    assert marker["error"] == "RuntimeError: boom on c2"
    assert marker["candidates"] == 2
    assert marker["clusters_completed"] == 1


# b. Abort with zero completed clusters -> exactly 1 line (the marker).
def test_failed_final_with_zero_completed_clusters_is_marker_only(job):
    _qc, j, queue = job

    def process(conn, cid):
        raise ValueError("first cluster dies")

    with pytest.raises(ValueError, match="first cluster dies"):
        j.run_clusters(["c1", "c2"], process, track_processed=False)

    finals = _finals(queue)
    assert len(finals) == 1, [f.name for f in finals]
    lines = _lines(finals[0])
    assert len(lines) == 1
    marker = json.loads(lines[0])
    assert marker["_qnight_final_marker"] == "failed"
    assert marker["candidates"] == 0
    assert marker["clusters_completed"] == 0
    assert marker["error"] == "ValueError: first cluster dies"


# c. write_failed_final raising -> the ORIGINAL exception propagates
# unchanged (type AND message); the phase outcome is unaffected.
def test_failed_final_write_failure_never_masks_original_exception(job):
    _qc, j, queue = job

    seen = {}

    def broken_write(exc, completed_count, counts=None,
                     exception_excluded_clusters=0):
        seen["counts"] = counts
        seen["excluded"] = exception_excluded_clusters
        raise OSError("disk full while writing failed final")

    setattr(j, "write_failed_final", broken_write)

    def process(conn, cid):
        raise KeyError("original failure")

    with pytest.raises(KeyError) as caught:
        j.run_clusters(["c1"], process, track_processed=False)
    assert str(caught.value) == "'original failure'"
    # DEC-F6: the double received the extended 4-arg call (first-cluster
    # exception -> zero counts, excluded 1); a 2-arg call would leave
    # counts None and this assertion would fail loudly.
    assert seen["counts"] == {"committed_queue_items": 0,
                              "failed_cluster_committed": 0,
                              "metadata_parked_count": 0}
    assert seen["excluded"] == 1


# d. Success path: a clean run's final is byte-identical to what
# write_final itself produces for the same final_items (no marker).
def test_success_final_byte_identical_to_write_final(job):
    _qc, j, queue = job
    items = [{"dp": 1}, {"dp": 2, "note": "x"}]

    def process(conn, cid):
        return [dict(items[0])] if cid == "c1" else [dict(items[1])], {}

    res = j.run_clusters(["c1", "c2"], process, track_processed=False)
    assert res["ok"] is True
    run_bytes = Path(res["final"]).read_bytes()

    qc2 = _load_common()
    ledger2 = queue.parent / "ledger2"
    queue2 = queue.parent / "queue2"
    ledger2.mkdir(parents=True)
    queue2.mkdir(parents=True)
    j2 = qc2.QNightJob("metadata", db=":memory:", ledger=ledger2, queue=queue2)
    try:
        j2.final_items = [dict(items[0]), dict(items[1])]
        direct_path = j2.write_final()
        direct_bytes = Path(direct_path).read_bytes()
    finally:
        try:
            j2.cleanup(release_after=False)
        except Exception:
            pass

    assert run_bytes == direct_bytes
    assert b"_qnight_final_marker" not in run_bytes


# e. Main generic abort: run_clusters raising ValueError -> main
# returns 1 and the printed payload carries METADATA_PHASE_ABORT with
# candidates and remaining present.
def test_main_generic_abort_prints_abort_payload(monkeypatch, capsys, tmp_path, metadata):
    def raising():
        raise ValueError("kaboom")

    cleanups = _main_harness(monkeypatch, metadata, tmp_path, raising)
    monkeypatch.setattr(metadata, "count_metadata_remaining", lambda db: 5)
    rc = metadata.main()
    assert rc == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is False
    assert payload["error_name"] == "METADATA_PHASE_ABORT"
    assert "ValueError" in payload["error"]
    assert "kaboom" in payload["error"]
    assert payload["candidates"] == 0
    assert payload["remaining"] == 5
    assert payload["drained"] is False
    assert payload["incomplete"] is True
    assert cleanups == [False]


# e (guarded remaining): count_metadata_remaining raising -> remaining
# is None and the payload is still printed.
def test_main_generic_abort_payload_survives_remaining_failure(monkeypatch, capsys, tmp_path, metadata):
    def raising():
        raise ValueError("kaboom again")

    _main_harness(monkeypatch, metadata, tmp_path, raising)

    def boom(db):
        raise RuntimeError("db locked")

    monkeypatch.setattr(metadata, "count_metadata_remaining", boom)
    rc = metadata.main()
    assert rc == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["error_name"] == "METADATA_PHASE_ABORT"
    assert payload["candidates"] == 0
    assert payload["remaining"] is None
