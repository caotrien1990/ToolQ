"""IO24 bounded synthetic random-read harness; never opens or relocates librarian.db."""
from __future__ import annotations

import hashlib
import json
import math
import random
import time
import tempfile
import uuid
from pathlib import Path


def benchmark(directory: Path, *, samples=64, blocks=256, block_bytes=4096,
              budget_seconds=5.0, seed=42):
    if (type(samples) is not int or not 1 <= samples <= 1000 or
            type(blocks) is not int or not 1 <= blocks <= 1024 or
            type(block_bytes) is not int or not 512 <= block_bytes <= 65536 or
            type(seed) is not int or type(budget_seconds) not in (int, float) or
            not math.isfinite(budget_seconds) or not 0 < budget_seconds <= 30):
        raise ValueError("IO24_BUDGET_INVALID")
    root = directory.resolve(strict=True)
    temp_root = Path(tempfile.gettempdir()).resolve(strict=True)
    if root == temp_root or temp_root not in root.parents:
        raise ValueError("IO24_TEMP_CLONE_REQUIRED")
    if directory.is_symlink() or (root / "librarian.db").exists():
        raise ValueError("IO24_CANONICAL_DIRECTORY_FORBIDDEN")
    marker = root / ".io24-owner.json"
    if marker.is_symlink() or marker.stat().st_size > 4096:
        raise ValueError("IO24_OWNER_MARKER_INVALID")
    owner = json.loads(marker.read_text(encoding="utf-8"))
    if owner != {"purpose": "io24-synthetic", "root": str(root)}:
        raise ValueError("IO24_OWNER_MISMATCH")
    target = root / ("io24-" + uuid.uuid4().hex + ".bin")
    rng = random.Random(seed)
    block = rng.randbytes(block_bytes)
    started = time.perf_counter()
    deadline = started + budget_seconds
    written = 0
    with target.open("xb") as handle:
        for _ in range(blocks):
            if time.perf_counter() >= deadline:
                break
            handle.write(block)
            written += 1
    timings = []
    if written:
        with target.open("rb") as handle:
            for _ in range(samples):
                if time.perf_counter() >= deadline:
                    break
                offset = rng.randrange(written) * block_bytes
                tick = time.perf_counter()
                handle.seek(offset)
                data = handle.read(block_bytes)
                timings.append((time.perf_counter() - tick) * 1000)
                if data != block:
                    raise AssertionError("IO24_DATA_MISMATCH")
    ordered = sorted(timings)
    def percentile(q):
        if not ordered:
            return None
        index = (len(ordered) - 1) * q
        lo, hi = math.floor(index), math.ceil(index)
        return ordered[lo] + (ordered[hi] - ordered[lo]) * (index - lo)
    return {"status": "measured" if written == blocks and len(timings) == samples else "partial",
            "purpose": "synthetic_io_only", "path": str(target), "seed": seed,
            "block_sha256": hashlib.sha256(block).hexdigest(), "bytes_written": written * block_bytes,
            "samples_count": len(timings), "requested_samples": samples,
            "p50_ms": percentile(.5), "p95_ms": percentile(.95), "p99_ms": percentile(.99),
            "duration_seconds": time.perf_counter() - started,
            "cache_method": "new file, OS cache not flushed; warm-biased",
            "physical_disk": None, "disk_idle_pct": None, "disk_queue": None,
            "gate_io24": "NOT_VERIFIED", "canonical_db_touched": False,
            "budget_semantics": "checked between I/O calls; one OS call may exceed deadline"}
