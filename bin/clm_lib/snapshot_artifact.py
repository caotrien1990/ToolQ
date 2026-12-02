"""Snapshot envelope and atomic publication for an explicitly owned clone directory."""
from __future__ import annotations

import hashlib
import json
import math
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path


def envelope(metrics, *, task_epoch, source_head, dirty_files, duration_seconds):
    if type(task_epoch) is not int or task_epoch < 1 or not source_head:
        raise ValueError("SNAPSHOT_IDENTITY_INVALID")
    if type(duration_seconds) not in (int, float) or not math.isfinite(duration_seconds) or duration_seconds < 0:
        raise ValueError("SNAPSHOT_DURATION_INVALID")
    if not isinstance(dirty_files, dict) or any(
            not isinstance(name, str) or not name or not isinstance(sha, str) or
            len(sha) != 64 or any(c not in "0123456789abcdef" for c in sha)
            for name, sha in dirty_files.items()):
        raise ValueError("SNAPSHOT_DIRTY_MANIFEST_INVALID")
    canonical = json.dumps(dirty_files, sort_keys=True, separators=(",", ":")).encode()
    body = dict(metrics)
    body.update(measurement_contract="S2.3-R5", task_epoch=task_epoch,
                duration_seconds=duration_seconds, timezone="UTC",
                ts_utc=datetime.now(timezone.utc).isoformat())
    body["source"] = {**body.get("source", {}), "head": source_head,
                      "dirty_files": dict(dirty_files),
                      "dirty_sha256": hashlib.sha256(canonical).hexdigest(),
                      "dirty_hash_scope": "caller-declared source manifest"}
    json.dumps(body, allow_nan=False)
    return body


def publish_clone(artifact, path: Path, *, clone_root: Path, owner: str):
    root = clone_root.resolve(strict=True)
    destination = path.resolve()
    marker = root / ".snapshot-clone-owner.json"
    if (destination.parent != root or destination.name != "metrics.json" or
            not owner or json.loads(marker.read_text(encoding="utf-8")) != {"owner": owner}):
        raise ValueError("SNAPSHOT_CLONE_OWNER_MISMATCH")
    if artifact.get("measurement_contract") != "S2.3-R5" or not artifact.get("task_epoch"):
        raise ValueError("SNAPSHOT_CONTRACT_INVALID")
    raw = json.dumps(artifact, sort_keys=True, allow_nan=False).encode("utf-8")
    staging = root / ("metrics-" + uuid.uuid4().hex + ".pending")
    # Keep staging on failure for diagnosis; never remove another writer's files.
    with staging.open("xb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    if json.loads(marker.read_text(encoding="utf-8")) != {"owner": owner}:
        raise ValueError("SNAPSHOT_CLONE_OWNER_LOST")
    os.replace(staging, destination)
    return {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}