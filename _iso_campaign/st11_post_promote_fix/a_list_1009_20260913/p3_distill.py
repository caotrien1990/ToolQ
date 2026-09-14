"""P3-DISTILL-3TANG: explicit evidence-preserving candidate stages, isolated only."""
from __future__ import annotations
import hashlib
from collections.abc import Callable
from typing import Any
import clm_librarian_distill as legacy

def distill(source: str, judge: Callable[[dict[str, Any]], dict[str, Any]]) -> dict[str, Any]:
    source_hash=hashlib.sha256(source.encode("utf-8")).hexdigest()
    extracted=[]
    # Strip document metadata before per-line extraction. Retain source offsets
    # so provenance refers to the original document, not the shortened body.
    source_lines=source.splitlines()
    body_lines=legacy._strip_frontmatter(source).splitlines()
    first_body_line=len(source_lines)-len(body_lines)
    for index in range(first_body_line,len(source_lines)):
        line_no=index+1
        raw=source_lines[index]
        if legacy.is_structural_noise(raw):
            continue
        # Reuse the real list-marker parser: never strip digits from either end.
        for value in legacy.candidate_lines(raw):
            extracted.append({"text":value,"line":line_no,"evidence":raw,"source_sha256":source_hash})
    normalized=[];seen=set()
    for item in extracted:
        key=item["text"]
        if key not in seen:
            seen.add(key);normalized.append(item)
    decisions=[]
    for item in normalized:
        try:
            verdict=judge(dict(item))
            if not isinstance(verdict,dict) or verdict.get("verdict") not in ("accept","reject","review") or type(verdict.get("grounded")) is not bool:
                raise ValueError("JUDGE_SCHEMA")
            accepted=verdict["verdict"]=="accept" and verdict["grounded"]
            decisions.append(dict(item,status="accepted" if accepted else "review" if verdict["verdict"]!="reject" else "rejected",retryable=False))
        except Exception as exc:
            decisions.append(dict(item,status="judge_failed",retryable=True,reason=type(exc).__name__))
    return {"stages":["extract","normalize","adjudicate"],"source_sha256":source_hash,"decisions":decisions}
