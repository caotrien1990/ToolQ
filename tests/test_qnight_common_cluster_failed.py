"""Hop dong cluster_failed: 1 cluster loi model KHONG duoc sap ca phase.

Fix-B 2026-08-20 doi hop dong process_fn: khi CA cluster loi goi model, no khong
raise nua ma tra stats['cluster_failed']. Truoc do raise di thang ra ngoai vong
lap cluster cua run_clusters -> thoat CA job, nen mot diem chet (dp 45353, bucket
meta-b453: live=0/dead=44) lam sap toan bo phase metadata va lap lai 2330 lan.

Khong test nao phu tang nay: grep cluster_failed / skipped_dead trong tests/ tra
ve rong truoc file nay. Day la nua CON LAI cua hop dong -
tests/test_p1_metadata_drain_regressions.py chi kiem process_fn tra dung stats;
file nay kiem run_clusters THUC SU ton trong no: ghi nhan, DI TIEP cluster sau,
KHONG mark_processed (de lan sau thu lai), va bao ok=False +
error_name=CLUSTER_FAILURES chu khong im lang thanh cong.

Kiem HANH VI: chay run_clusters that voi process_fn gia
(feedback-verify-behavior-not-strings).
"""
import importlib.util
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
QBIN = ROOT / "qsleep" / "bin"


def _load_common():
    if str(QBIN) not in sys.path:
        sys.path.insert(0, str(QBIN))
    spec = importlib.util.spec_from_file_location(
        "_qnight_common_cf", QBIN / "clm_qnight_common.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules["_qnight_common_cf"] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop("_qnight_common_cf", None)
    return module


@pytest.fixture
def job(tmp_path):
    """QNightJob voi ledger/queue tam -> lock_dir cung suy ra vao tmp (Fix-Y2),
    nen khong cham locks/ that cua ToolQ."""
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


def _fn(outcomes, seen):
    """process_fn gia: outcomes[cid] la stats tra ve cho cluster do."""
    def process(conn, cid):
        seen.append(cid)
        return [], dict(outcomes[cid])
    return process


def test_one_failed_cluster_does_not_stop_the_rest(job):
    """Cluster 2/4 loi -> van chay het 4, khong thoat job."""
    _qc, j = job
    seen = []
    fn = _fn({
        "c1": {"candidates": 0, "attempted": 1, "errors": 0, "cluster_failed": None},
        "c2": {"candidates": 0, "attempted": 1, "errors": 1,
               "cluster_failed": "MODEL_REQUEST_FAILURES attempted=1 errors=1 first=TimeoutError"},
        "c3": {"candidates": 0, "attempted": 1, "errors": 0, "cluster_failed": None},
        "c4": {"candidates": 0, "attempted": 1, "errors": 0, "cluster_failed": None},
    }, seen)

    res = j.run_clusters(["c1", "c2", "c3", "c4"], fn, track_processed=False)

    assert seen == ["c1", "c2", "c3", "c4"], seen
    assert res["ok"] is False
    assert res["incomplete"] is True
    assert res["error_name"] == "CLUSTER_FAILURES"
    assert [f["cluster"] for f in res["failed_clusters"]] == ["c2"]
    assert "TimeoutError" in res["failed_clusters"][0]["error"]


def test_failed_cluster_is_not_marked_processed_so_it_retries(job):
    """Cluster loi khong duoc ghi vao processed -> lan sau van chay lai."""
    _qc, j = job
    seen = []
    fn = _fn({
        "ok1": {"candidates": 0, "attempted": 1, "errors": 0, "cluster_failed": None},
        "bad": {"candidates": 0, "attempted": 2, "errors": 2,
                "cluster_failed": "MODEL_REQUEST_FAILURES attempted=2 errors=2"},
    }, seen)

    j.run_clusters(["ok1", "bad"], fn, track_processed=True)

    marked = set()
    p = Path(j.processed_path)
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                marked.add(str(json.loads(line).get("cluster_id")))

    assert "ok1" in marked, marked
    assert "bad" not in marked, "cluster loi bi mark_processed -> mat co hoi thu lai"


def test_all_clean_clusters_report_ok(job):
    """Khong cluster nao loi -> ok=True, khong co khoa failed_clusters."""
    _qc, j = job
    seen = []
    fn = _fn({
        "a": {"candidates": 0, "attempted": 1, "errors": 0, "cluster_failed": None},
        "b": {"candidates": 0, "attempted": 1, "errors": 0, "cluster_failed": None},
    }, seen)

    res = j.run_clusters(["a", "b"], fn, track_processed=False)

    assert seen == ["a", "b"]
    assert res["ok"] is True
    assert res["incomplete"] is False
    assert "failed_clusters" not in res
    assert "error_name" not in res


def test_every_cluster_failing_still_returns_instead_of_raising(job):
    """Ca 3 cluster loi -> van TRA VE ket qua (khong nem exception ra ngoai)."""
    _qc, j = job
    seen = []
    fn = _fn({
        cid: {"candidates": 0, "attempted": 1, "errors": 1,
              "cluster_failed": "MODEL_REQUEST_FAILURES attempted=1 errors=1"}
        for cid in ("x", "y", "z")
    }, seen)

    res = j.run_clusters(["x", "y", "z"], fn, track_processed=False)

    assert seen == ["x", "y", "z"]
    assert res["ok"] is False
    assert len(res["failed_clusters"]) == 3
    assert res["error_name"] == "CLUSTER_FAILURES"


def test_a_real_raise_still_escapes_loudly(job):
    """Loi THAT (khong phai cluster_failed) van phai nem ra - khong bi che."""
    _qc, j = job

    def boom(conn, cid):
        raise RuntimeError("loi that su")

    with pytest.raises(RuntimeError, match="loi that su"):
        j.run_clusters(["c1"], boom, track_processed=False)
