"""TQ-ST05c: crash after unlink/before receipt must retry as already-published."""
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "qsleep" / "controller"))
import queue_builder  # noqa: E402


def _items(tag):
    return [{"queue_id": tag, "cluster_id": "c1", "payload": {"text": tag}}]


def test_crash_after_unlink_retry_is_idempotent(tmp_path):
    """os.link + unlink succeeded, process died before receipt.

    dest is a complete canonical of ours. Retry writes a NEW staging
    (different inode). Must return dest, not FileExistsError, and must
    not clobber dest.
    """
    queue_dir = tmp_path / "q"
    first = queue_builder.write_queue_staging(
        _items("ours"), str(queue_dir), "c1", run_id="runA", generation="g1"
    )
    dest = Path(queue_builder.publish_staged_queue(first, str(queue_dir), "c1"))
    assert dest.exists()
    assert not Path(first).exists()
    before = dest.read_bytes()
    retry = queue_builder.write_queue_staging(
        _items("ours"), str(queue_dir), "c1", run_id="runA", generation="g1"
    )
    assert Path(retry).exists()
    assert dest.stat().st_ino != Path(retry).stat().st_ino
    published = queue_builder.publish_staged_queue(retry, str(queue_dir), "c1")
    assert Path(published) == dest
    assert dest.read_bytes() == before
    assert json.loads(dest.read_text(encoding="utf-8"))["queue_id"] == "ours"
    assert not Path(retry).exists()


def test_foreign_canonical_still_raises_after_our_staging(tmp_path):
    queue_dir = tmp_path / "q"
    dest = queue_dir / "c1.queue.jsonl"
    dest.parent.mkdir(parents=True)
    dest.write_text(json.dumps({"queue_id": "other"}) + "\n", encoding="utf-8")
    staging = queue_builder.write_queue_staging(
        _items("ours"), str(queue_dir), "c1", run_id="runB", generation="g2"
    )
    with pytest.raises(FileExistsError):
        queue_builder.publish_staged_queue(staging, str(queue_dir), "c1")
    assert json.loads(dest.read_text(encoding="utf-8"))["queue_id"] == "other"
    assert Path(staging).exists()
