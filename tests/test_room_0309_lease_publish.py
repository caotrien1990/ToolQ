"""TQ-ST05: crash after os.link before receipt must retry as already-published."""
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "qsleep" / "controller"))
import queue_builder  # noqa: E402


def _items(tag):
    return [{"queue_id": tag, "cluster_id": "c1", "payload": {"text": tag}}]


def test_crash_after_link_retry_is_idempotent(tmp_path):
    """os.link succeeded, process died before unlink/receipt.

    dest and staging share the inode. Retry must return dest, not FileExistsError,
    and must not clobber a foreign canonical.
    """
    queue_dir = tmp_path / "q"
    staging = queue_builder.write_queue_staging(
        _items("ours"), str(queue_dir), "c1", run_id="runA", generation="g1"
    )
    dest = queue_dir / "c1.queue.jsonl"
    # Simulate the first publish's link succeeding, then crash before unlink.
    import os
    os.link(staging, dest)
    assert dest.exists()
    assert Path(staging).exists()
    assert dest.stat().st_ino == Path(staging).stat().st_ino
    published = queue_builder.publish_staged_queue(staging, str(queue_dir), "c1")
    assert Path(published) == dest
    assert json.loads(dest.read_text(encoding="utf-8"))["queue_id"] == "ours"
    assert not Path(staging).exists()


def test_foreign_canonical_still_raises_file_exists(tmp_path):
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
