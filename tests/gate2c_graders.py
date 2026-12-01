"""Production S1-S4 graders for gate 2c (C2/C3/C4/C5, addendum §6).

WHY: the measurement runner needs deterministic, offline graders that turn a raw
/ask or /query response into a PASS/FAIL/recorded verdict per suite. These are pure
functions over the response dict (no network, no DB, no production import except the
S4a external validator which imports p3_seam as a library). Every grader records
not-served / degraded / unjudged cases separately rather than scoring them 0, per the
P0-4 denominator principle converged in C2/C3.

Leg labels (C2): json_seam (qnight, has citation_validation receipt), json_legacy
(qsleep, NO receipt -> external validator), sse (NO receipt -> external validator).
"""
from __future__ import annotations

import re
from typing import Any

# ---- S1: label / refusal, 0 silent empty ------------------------------------

_S1_ANSWER_KINDS = {"final", "truncated", "reasoning_fallback"}
_S1_NO_CONTEXT_RESULTS = {"no_context", "no_answer_in_context", "no"}


def grade_s1(resp: dict[str, Any]) -> dict[str, Any]:
    """S1 PASS iff the response is labeled or an explicit refusal; FAIL on silent empty.

    A response is acceptable when ANY of:
      - answer_kind in {final, truncated, reasoning_fallback} (labeled answer)
      - result in {no_context, no_answer_in_context, no} (explicit no-data refusal)
      - error_name present (named error / labeled refusal incl. ASK_LOCAL_BUSY, degrade)
      - degraded with a reason (labeled degradation)
      - a non-empty note / refusal text
    FAIL only when answer is empty AND none of the above labels is present (silent).
    """
    answer = (resp.get("answer") or "").strip()
    kind = resp.get("answer_kind")
    result = resp.get("result")
    error_name = resp.get("error_name")
    degraded = resp.get("degraded") or resp.get("state") == "degraded"
    reason = resp.get("reason")
    note = (resp.get("note") or "").strip()
    labeled = (kind in _S1_ANSWER_KINDS) or (result in _S1_NO_CONTEXT_RESULTS) \
        or bool(error_name) or (degraded and bool(reason)) or bool(note)
    if answer:
        # an answer exists; it must carry a kind label
        ok = kind in _S1_ANSWER_KINDS or bool(error_name)
        return {"verdict": "PASS" if ok else "FAIL", "reason": "answer_present",
                "answer_kind": kind, "labeled": ok}
    if labeled:
        return {"verdict": "PASS", "reason": "labeled_refusal_or_degrade",
                "result": result, "error_name": error_name, "degraded": degraded}
    return {"verdict": "FAIL", "reason": "silent_empty", "result": result,
            "answer_kind": kind, "error_name": error_name}


# ---- S2: recall@10 macro/micro on served top-10 -----------------------------

def grade_s2_recall(gold_chunks: list[dict[str, Any]], served_ids: list[int],
                    k: int = 10) -> dict[str, Any]:
    """recall@k = |gold ∩ served_top_k| / |gold| on the FINAL served list.

    WHY: S2 measures retrieval serving (RC-1/2), not citation membership. gold is
    (rag_chunks.id, sha256) verified before the round; a drifted gold is excluded
    upstream (gold_drifted), not scored 0 here. served_ids is the ordered top-k.
    """
    gold_ids = {g["id"] for g in gold_chunks}
    if not gold_ids:
        return {"recall": None, "n_gold": 0, "n_hit": 0, "excluded": "empty_gold"}
    top = list(served_ids)[:k]
    hit = gold_ids.intersection(top)
    return {"recall": len(hit) / len(gold_ids), "n_gold": len(gold_ids),
            "n_hit": len(hit), "hit_ids": sorted(hit), "k": k}


def s2_macro_micro(per_query: list[dict[str, Any]]) -> dict[str, Any]:
    """Macro = mean of per-query recall (weight 1 each); micro = total hits / total gold.

    not-served / gold_drifted queries (recall None) are EXCLUDED from both denominators
    and counted separately (C3).
    """
    valid = [r for r in per_query if r.get("recall") is not None]
    excluded = len(per_query) - len(valid)
    macro = sum(r["recall"] for r in valid) / len(valid) if valid else None
    tot_hit = sum(r["n_hit"] for r in valid)
    tot_gold = sum(r["n_gold"] for r in valid)
    micro = tot_hit / tot_gold if tot_gold else None
    return {"macro": macro, "micro": micro, "n_valid": len(valid),
            "n_excluded": excluded, "total_hit": tot_hit, "total_gold": tot_gold}


# ---- S3: order stability N>=5, |delta|<=1e-3, stratified --------------------

def grade_s3_order(repeats: list[dict[str, Any]]) -> dict[str, Any]:
    """S3 over N repeats of one query. Each repeat carries top10_ids, scores_by_id,
    rerank_source, degraded. Criteria (addendum §6, C4): 100% ordered-list identity;
    median max|delta ranking_score| on common hits <= 1e-3 computed ONLY within the
    SAME rerank source group.

    F1 (R1): the runner records scores_by_id={id: None} for latest hits (S11 OFF).
    Common hits whose scores are None on either side are UNSCORED: filtered before
    max(), counted separately, never crash. When NO scored pair exists at all
    (pure latest stratum), delta is UNDEFINED: median=None and delta_le_1e3=None
    (NOT False) -- order-only mode, per spec "latest chi ap tieu chi thu tu".

    F4 (R1): median = average of the two middle values on even count (true median).
    Topology = ALL-PAIRS within each same-source group, not star-vs-first: the spec
    says "trung vi max|Delta| hit chung" over the repeats; all-pairs also catches
    drift between non-adjacent repeats that a star topology anchored on repeat 1
    would miss. Cost O(N^2) with N=5 is 10 pairs/group -- trivial.
    """
    n = len(repeats)
    if n < 2:
        return {"order_stable": None, "n": n, "excluded": "need_ge2"}
    lists = [tuple(r.get("top10_ids") or []) for r in repeats]
    order_stable = all(l == lists[0] for l in lists)
    by_source: dict[str, list[dict[str, Any]]] = {}
    for r in repeats:
        src = r.get("rerank_source") or "none"
        by_source.setdefault(src, []).append(r)
    max_deltas = []
    empty_common = 0
    unscored_common = 0
    for src, group in by_source.items():
        for a in range(len(group)):
            for b in range(a + 1, len(group)):
                sa = group[a].get("scores_by_id") or {}
                sb = group[b].get("scores_by_id") or {}
                common = set(sa) & set(sb)
                if not common:
                    empty_common += 1
                    continue
                scored = [i for i in common if sa[i] is not None and sb[i] is not None]
                if not scored:
                    unscored_common += 1
                    continue
                md = max(abs(float(sa[i]) - float(sb[i])) for i in scored)
                max_deltas.append(md)
    max_deltas.sort()
    if max_deltas:
        mid = len(max_deltas) // 2
        median = (max_deltas[mid] if len(max_deltas) % 2
                  else (max_deltas[mid - 1] + max_deltas[mid]) / 2)
    else:
        median = None
    return {"order_stable": order_stable, "n": n,
            "median_max_abs_delta": median,
            "delta_le_1e3": (None if median is None else median <= 1e-3),
            "n_delta_pairs": len(max_deltas), "empty_common_excluded": empty_common,
            "unscored_common_excluded": unscored_common,
            "any_degraded": any(r.get("degraded") for r in repeats),
            "sources_seen": sorted(by_source), "source_changed": len(by_source) > 1}


# ---- S4a: marker / identity, 0 invalid --------------------------------------

_MARKER_WIDE = re.compile(r"\[(G\d+|\d+)\]")


def _identity(s: dict[str, Any]) -> tuple:
    return (s.get("raw_turn_id"), s.get("chunk_id"), s.get("source_ref"),
            s.get("source_path"), s.get("source_line_start"))


def grade_s4a_external(answer: str, sources: list[dict[str, Any]]) -> dict[str, Any]:
    """External wide-scan marker/identity check for legacy JSON + SSE legs (no receipt).

    WHY: RC-6 validator is wired only on the seam; the other legs are graded with the
    SAME wide-scan algorithm (p3_seam:124-131 family) OUTSIDE the production process.
    Reimplements membership + duplicate-identity + 99-bound deterministically; does
    NOT call the production validator (the seam receipt is compared separately).

    F6 (R1) DESIGN ASYMMETRY, recorded not 'fixed': an answer with NO markers and no
    declared_no_answer gets status=uncited_answer from the production validator, so
    the SEAM receipt FAILs while this external check PASSes (0 unknown markers).
    That is intentional: S4a acceptance = 0 INVALID markers + consistent identity;
    'uncited' is not an invalid marker. The seam leg reads the stricter production
    validator; the external legs are graded to the S4a criterion only. Reports must
    state this cross-leg asymmetry (audit F6), not silently equalize the two.
    """
    entries = [s for s in (sources or []) if isinstance(s, dict)]
    if len(entries) > 99:
        return {"verdict": "FAIL", "reason": "context_over_99", "n_sources": len(entries)}
    label_to_ident: dict[str, tuple] = {}
    for s in entries:
        label = str(s.get("n"))
        ident = _identity(s)
        if label in label_to_ident and label_to_ident[label] != ident:
            return {"verdict": "FAIL", "reason": "duplicate_label_diff_identity", "label": label}
        label_to_ident[label] = ident
    markers = _MARKER_WIDE.findall(answer or "")
    unknown = sorted({m for m in markers if m not in label_to_ident})
    used = sorted({m for m in markers if m in label_to_ident})
    if unknown:
        return {"verdict": "FAIL", "reason": "invalid_markers", "invalid": unknown, "used": used}
    return {"verdict": "PASS", "used": used, "invalid": [], "n_sources": len(entries)}


def grade_s4a_seam_receipt(receipt: dict[str, Any]) -> dict[str, Any]:
    """Read the seam production citation_validation receipt (the real validator).

    PASS iff status ok and 0 invalid. scope marker_membership_only is self-declared
    and recorded; it is NOT treated as semantic faithfulness.
    """
    if not isinstance(receipt, dict):
        return {"verdict": "FAIL", "reason": "no_receipt"}
    status = receipt.get("status")
    invalid = receipt.get("invalid") or []
    ok = status == "ok" and not invalid
    return {"verdict": "PASS" if ok else "FAIL", "status": status,
            "invalid": invalid, "used": receipt.get("used"), "scope": receipt.get("scope")}
