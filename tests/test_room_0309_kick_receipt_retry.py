"""ST05d: dest published, no receipt — retry writes receipt, keeps dest."""
from __future__ import annotations

from contextlib import ExitStack
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

from test_dra0203_ownership import kick, _kick_happy_patches


def test_retry_after_publish_without_receipt_writes_receipt(tmp_path):
    """Crash after dest exists, before processed_clusters line.

    Retry must keep dest bytes, append receipt, not rollback.
    """
    lm = MagicMock()
    lm.acquire.return_value = lm.renew.return_value = lm.release.return_value = True
    queue_dir = tmp_path / "queue"
    queue_dir.mkdir()
    dest = queue_dir / "X.queue.jsonl"
    dest.write_text(json.dumps({"queue_id": "q1"}, ensure_ascii=False) + "\n", encoding="utf-8")
    before = dest.read_bytes()
    processed = tmp_path / "ledger" / "processed_clusters.jsonl"
    assert not processed.exists()

    with ExitStack() as stack:
        for item in _kick_happy_patches(tmp_path, lm):
            stack.enter_context(item)
        stack.enter_context(
            patch.object(kick.queue_builder, "build_queue_items", return_value=[{"queue_id": "q1"}])
        )
        result = kick.run_one_cluster("test", str(tmp_path), str(tmp_path), str(queue_dir))

    assert dest.exists()
    assert dest.read_bytes() == before
    assert processed.exists()
    rows = [
        json.loads(line)
        for line in processed.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert any(
        row.get("cluster_id") == "X" and row.get("idempotency_key") == "A:X"
        for row in rows
    ), rows
    assert result.get("ok") is True, result
    lm.rollback_pending.assert_not_called()
