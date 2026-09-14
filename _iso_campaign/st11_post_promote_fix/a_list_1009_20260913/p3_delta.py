"""P3-QNIGHT-DELTA checkpoint decision, no writes and no DB access."""
from __future__ import annotations
from dataclasses import dataclass
from typing import Any

@dataclass(frozen=True)
class Identity:
    corpus_epoch: str
    vector_epoch: str
    source_sha256: str
    policy: str

def summarize(before: Identity, after: Identity, *, watermark: int, observed: int,
              remaining: int | None, errors: int, deferred: int, pass_local: bool) -> dict[str, Any]:
    values=(watermark,observed,errors,deferred)
    if any(type(v) is not int or v<0 for v in values) or (remaining is not None and (type(remaining) is not int or remaining<0)):
        raise ValueError("DELTA_INVALID_COUNTER")
    identity_known=all(isinstance(v,str) and bool(v) for v in
        (before.corpus_epoch,before.vector_epoch,before.source_sha256,before.policy,
         after.corpus_epoch,after.vector_epoch,after.source_sha256,after.policy))
    stable=identity_known and before==after and observed>=watermark
    checkpoint_ok=stable and errors==0 and deferred==0 and pass_local is True
    drained=checkpoint_ok and remaining==0
    return {"drained":drained,"incomplete":not drained,"pass_local":pass_local is True,
            "watermark":observed if checkpoint_ok else watermark,
            "reason":"drained" if drained else "identity_changed" if not stable else
                     "remaining_unknown" if remaining is None else "backlog_or_failures"}
