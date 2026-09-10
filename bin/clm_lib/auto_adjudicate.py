"""Closed-loop self-adjudication for QSleep/QNight redistill candidates.

Q self-benchmarks each distilled candidate against its OWN raw evidence with the
local Qwen3 reranker (faithfulness) plus deterministic grounding + confidence, and
auto-approves the ones that pass -- no human review. FAIL-CLOSED: any error, a
missing reranker, or an ungrounded/unfaithful candidate is NOT approved (it stays
pending), so unfaithful content never enters canonical memory.

Empirical calibration (40 prior human-applied redistill candidates, 2026-07-30):
  faithful (content vs its OWN raw): mean 0.941, min 0.344
  control  (content vs a RANDOM raw): mean 0.073, only 3/40 >= 0.30
so FAITHFUL_THRESHOLD=0.30 keeps every faithful candidate while rejecting ~93% of
mismatched ones; grounding + confidence gate the remainder.
"""
from __future__ import annotations

import math
from typing import Any, Callable, Iterable

FAITHFUL_THRESHOLD = 0.30
CONFIDENCE_THRESHOLD = 0.60
MAX_RAW_CHARS = 1200


def _live_raw_texts(conn: Any, source_ids: Iterable[Any]) -> dict[int, str]:
    """Return {raw_turn_id: text} for source_ids that resolve to LIVE raw_turns."""
    from clm_candidate_queue import parse_source_ref
    ids: list[int] = []
    if isinstance(source_ids, (str, int, dict)):
        source_ids = [source_ids]
    for offset, value in enumerate(source_ids or []):
        if offset >= 512:
            raise ValueError("too many source refs for one candidate")
        parsed = parse_source_ref(value)
        if parsed is None:
            continue
        try:
            sid = int(str(parsed.get("id", "")).strip())
        except (ValueError, TypeError, OverflowError):
            continue
        if sid <= 0:
            continue
        kind = parsed.get("kind") or ""
        if kind in ("", "raw"):
            raw_id = sid
        elif kind == "point":
            row = conn.execute(
                "SELECT raw_turn_id FROM distilled_points WHERE id=? AND COALESCE(deleted_at,'')=''",
                (sid,)).fetchone()
            if not row:
                continue
            raw_id = int(row[0])
        elif kind in ("chunk", "vector"):
            row = conn.execute(
                "SELECT rc.raw_turn_id FROM rag_chunks rc JOIN distilled_points dp ON dp.id=rc.point_id "
                "WHERE rc.id=? AND COALESCE(rc.deleted_at,'')='' AND COALESCE(dp.deleted_at,'')=''",
                (sid,)).fetchone()
            if not row:
                continue
            raw_id = int(row[0])
        else:
            continue
        if parsed.get("raw_turn_id") not in (None, raw_id):
            continue
        if raw_id not in ids:
            ids.append(raw_id)
    if not ids:
        return {}
    placeholders = ",".join("?" * len(ids))
    out: dict[int, str] = {}
    for row in conn.execute(
        "SELECT id, COALESCE(user_prompt,'') || ' ' || COALESCE(assistant_response,'') "
        "FROM raw_turns WHERE id IN (" + placeholders + ") AND deleted_at IS NULL",
        ids,
    ).fetchall():
        out[int(row[0])] = row[1] or ""
    return out


def score_redistill_candidate(
    conn: Any,
    content: str,
    source_ids: Iterable[Any],
    confidence: Any,
    rerank_fn: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Self-benchmark one redistill candidate; return an approval decision.

    Approves iff ALL hold:
      * grounded  -- >=1 source_id resolves to a LIVE raw_turn;
      * confident -- confidence >= CONFIDENCE_THRESHOLD;
      * faithful  -- reranker scores the candidate content against its raw
                     evidence >= FAITHFUL_THRESHOLD (content supported by raw).
    Fail-closed: approve=False on any error / missing reranker.
    """
    if rerank_fn is None:
        try:
            from clm_lib.rerank import rerank as rerank_fn  # type: ignore
        except Exception:
            return {"approve": False, "grounded": None, "faithfulness": None,
                    "reason": "no_reranker", "retryable": True}
    text = content.strip() if isinstance(content, str) else ""
    if not text:
        return {"approve": False, "grounded": None, "faithfulness": None,
                "reason": "empty_content"}
    raw = _live_raw_texts(conn, source_ids)
    if not raw:
        return {"approve": False, "grounded": False, "faithfulness": None,
                "reason": "no_live_source"}
    try:
        conf = float(confidence)
    except (TypeError, ValueError, OverflowError):
        return {"approve": False, "grounded": True, "faithfulness": None,
                "confidence": 0.0, "reason": "low_confidence", "retryable": True}
    if isinstance(confidence, bool) or not math.isfinite(conf) or not 0 <= conf <= 1:
        return {"approve": False, "grounded": True, "faithfulness": None,
                "confidence": 0.0, "reason": "low_confidence", "retryable": True}
    if conf < CONFIDENCE_THRESHOLD:
        return {"approve": False, "grounded": True, "faithfulness": None,
                "confidence": conf, "reason": "low_confidence"}
    docs = [t[:MAX_RAW_CHARS] for t in raw.values()]
    try:
        ranked = rerank_fn(text, docs, top_n=len(docs))
    except Exception:
        ranked = None
    if not ranked:
        return {"approve": False, "grounded": True, "faithfulness": None,
                "confidence": conf, "reason": "reranker_unavailable", "retryable": True}
    scores = []
    try:
        seen = set()
        for idx, score in ranked:
            score = float(score)
            if (isinstance(idx, bool) or not isinstance(idx, int) or not 0 <= idx < len(docs)
                    or idx in seen or not math.isfinite(score) or not 0 <= score <= 1):
                raise ValueError("invalid rerank index/score")
            seen.add(idx)
            scores.append(score)
        faithfulness = max(scores)
    except (TypeError, ValueError, OverflowError):
        return {"approve": False, "grounded": True, "faithfulness": None,
                "confidence": conf, "reason": "invalid_reranker_response", "retryable": True}
    approve = faithfulness >= FAITHFUL_THRESHOLD
    return {"approve": bool(approve), "grounded": True,
            "faithfulness": round(faithfulness, 4), "confidence": conf,
            "reason": "approved" if approve else "unfaithful"}
