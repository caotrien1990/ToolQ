"""P3-BASELINE-MANIFEST immutable caller-specified freeze on an isolated path."""
from __future__ import annotations
import hashlib
import json
from datetime import datetime
from pathlib import Path
from typing import Any

def freeze(path: Path, *, run_id: str, source_sha256: str, policy: str, seed: int,
           timestamp: str, query_ids: list[str]) -> dict[str,Any]:
    if not run_id or not policy or len(source_sha256)!=64 or any(c not in "0123456789abcdef" for c in source_sha256):
        raise ValueError("FREEZE_IDENTITY_INVALID")
    if type(seed) is not int or datetime.fromisoformat(timestamp.replace("Z","+00:00")).tzinfo is None:
        raise ValueError("FREEZE_REPRODUCIBILITY_INVALID")
    if not query_ids or any(not isinstance(q,str) or not q for q in query_ids) or len(set(query_ids))!=len(query_ids):
        raise ValueError("FREEZE_COHORT_INVALID")
    body={"run_id":run_id,"source_sha256":source_sha256,"policy":policy,"seed":seed,
          "timestamp":timestamp,"query_ids":query_ids,"denominator":len(query_ids)}
    raw=json.dumps(body,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
    with path.open("xb") as handle:
        handle.write(raw)
    return {"sha256":hashlib.sha256(raw).hexdigest(),**body}
