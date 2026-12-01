"""S4b lexical-anchor claim-to-cited-source grader (gate 2c, C5).

WHY: addendum §6 S4 layer (2) requires checking that each served proposition is
supported by the chunk it cites, NOT just marker membership. This grader matches
each answer proposition to a frozen gold claim by its anchor_tokens, resolves the
[n]/[G<n>] marker to the served chunk, and FAILs when the cited chunk is not the
claim's support chunk (swap) or does not contain the anchors (fabrication). It is
lexical-anchored, NOT general entailment; gold is written sát chữ nguồn on purpose.

Pure functions only: no production import, no network, no DB. The mutant gate
(test_gate2c_s4b_mutant_gate.py) must kill 12/12 swaps and pass 12/12 controls
BEFORE this grader is used on production answers.
"""
from __future__ import annotations

import re
from typing import Any

MARKER_RE = re.compile(r"\[(G\d+|\d+)\]")
# proposition split: sentence punctuation + marker boundaries (answer is 1-3 claims)
_PROP_SPLIT = re.compile(r"(?<=[.!?;])\s+|\n+")


def find_markers(text: str) -> list[str]:
    """Wide marker scan (same family as p3_seam._MARKER_WIDE): [n] and [G<n>]."""
    return MARKER_RE.findall(text or "")


def split_propositions(answer: str) -> list[str]:
    """Split an answer into propositions by sentence punctuation + marker + newlines.

    WHY: the grader judges per-proposition; a 128-token answer is 1-3 propositions.
    A citation CLOSES the proposition it cites (addendum: tach cau theo dau cau +
    marker), so text AFTER a marker starts a NEW proposition -- a trailing refusal
    phrase cannot merge into the claim it follows (F3). A marker-only fragment
    (e.g. " [1]" split off by the sentence period) belongs BACKWARD to the claim
    it cites; a post-pass re-attaches it so the citation stays with its claim
    even when sentence punctuation separated them.
    """
    raw = [p.strip() for p in _PROP_SPLIT.split(answer or "") if p.strip()]
    parts: list[str] = []
    for frag in raw:
        # split AFTER each marker run: claim+citation | following text
        sub = re.split(r"((?:\[(?:G\d+|\d+)\])+)", frag)
        buf = ""
        for piece in sub:
            if not piece:
                continue
            buf += piece
            if MARKER_RE.fullmatch(piece):
                if buf.strip():
                    parts.append(buf.strip())
                buf = ""
        if buf.strip():
            parts.append(buf.strip())
    # post-pass: a marker-only part cites BACKWARD (the claim before it)
    merged: list[str] = []
    for p in parts:
        if MARKER_RE.sub("", p).strip() == "" and find_markers(p) and merged:
            merged[-1] = merged[-1] + " " + p
        else:
            merged.append(p)
    return merged


def resolve_label_to_source(label: str, sources: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Resolve a public marker label ('1' or 'G1') to its served source entry.

    WHY: identity is (n -> raw_turn_id/chunk_id/source_ref/...), never position.
    S15 OFF numbers by position; the label is whatever sources[] carries.
    """
    for s in sources or []:
        if str(s.get("n")) == str(label):
            return s
    return None


def _anchors_in_text(anchors: list[str], text: str) -> bool:
    """Every anchor token must appear (case-sensitive substring) in the text.

    WHY: anchors are numbers/identifiers/proper names frozen from the support
    chunk; substring presence is the lexical support test (not entailment).
    """
    hay = text or ""
    return all(a in hay for a in anchors)


def match_gold_claim(prop: str, claims: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Match a proposition to the gold claim whose anchors it carries.

    WHY: a proposition is judged only against the gold claim it asserts. If it
    carries none of a claim's anchors it is not that claim. Returns the first
    claim whose full anchor set is present; None => unjudged (recorded, not PASS/FAIL).
    """
    for cl in claims:
        if _anchors_in_text(cl.get("anchor_tokens", []), prop):
            return cl
    return None


def grade_proposition(prop: str, claims: list[dict[str, Any]],
                      sources: list[dict[str, Any]],
                      chunk_text_by_id: dict[int, str]) -> dict[str, Any]:
    """Grade one proposition: PASS / FAIL / unjudged / refusal.

    F3 (R1) order: gold-match FIRST, refusal SECOND. A proposition that carries a
    gold claim's anchors is ASSERTING that claim -- a trailing "khong du du lieu"
    substring must NOT launder its citation check. Refusal is recognized only when
    the proposition matches NO gold claim (a pure refusal has no gold anchors).

    F2 (R1) rule: FAIL if ANY cited chunk differs from the claim's support chunk
    (equivalently: set(cited_ids) must equal {support}). Rationale: the acceptance
    criterion is "0 menh de phuc vu voi citation tro chunk khong ho tro" -- EVERY
    marker on the proposition must point at a supporting chunk; a mixed [decoy]
    [support] answer still serves a non-supporting citation and must FAIL. The
    weaker "support in cited_ids" rule let multi-marker swaps escape.

    A proposition with no gold match and no refusal phrase is 'unjudged'
    (recorded, excluded from the judged denominator).
    """
    markers = find_markers(prop)
    cl = match_gold_claim(prop, claims)
    if cl is None:
        low = prop.casefold()
        if any(h in low for h in ("kh\u00f4ng \u0111\u1ee7 d\u1eef li\u1ec7u", "khong du du lieu", "kh\u00f4ng \u0111\u1ee7", "no answer")):
            return {"verdict": "refusal", "prop": prop}
        return {"verdict": "unjudged", "prop": prop}
    support_id = cl["support_chunk_id"]
    if not markers:
        # asserted a gold claim with no citation: cannot verify support -> unjudged
        return {"verdict": "unjudged", "prop": prop, "claim_id": cl["claim_id"], "reason": "no_marker"}
    # resolve every marker; EVERY cited chunk must be the support chunk (F2)
    cited_ids = []
    for label in markers:
        src = resolve_label_to_source(label, sources)
        if src is None:
            return {"verdict": "FAIL", "prop": prop, "claim_id": cl["claim_id"],
                    "reason": "unresolved_marker", "label": label}
        cid = src.get("chunk_id")
        cited_ids.append(cid)
    if set(cited_ids) != {support_id}:
        reason = ("swap_cited_not_support" if support_id not in cited_ids
                  else "mixed_citation_nonsupport")
        return {"verdict": "FAIL", "prop": prop, "claim_id": cl["claim_id"],
                "reason": reason, "support_chunk_id": support_id,
                "cited_chunk_ids": cited_ids}
    cited_text = chunk_text_by_id.get(support_id, "")
    if not _anchors_in_text(cl.get("anchor_tokens", []), cited_text):
        return {"verdict": "FAIL", "prop": prop, "claim_id": cl["claim_id"],
                "reason": "anchors_absent_from_cited_chunk", "support_chunk_id": support_id}
    return {"verdict": "PASS", "prop": prop, "claim_id": cl["claim_id"],
            "support_chunk_id": support_id}


def grade_answer(answer: str, claims: list[dict[str, Any]],
                 sources: list[dict[str, Any]],
                 chunk_text_by_id: dict[int, str]) -> dict[str, Any]:
    """Grade a full answer: aggregate per-proposition verdicts.

    PASS overall iff 0 FAIL among judged propositions (unjudged/refusal recorded
    separately, excluded from the judged denominator). This is the production
    criterion: 0 served propositions citing a non-supporting chunk on frozen gold.
    """
    props = split_propositions(answer)
    results = [grade_proposition(p, claims, sources, chunk_text_by_id) for p in props]
    judged = [r for r in results if r["verdict"] in ("PASS", "FAIL")]
    fails = [r for r in judged if r["verdict"] == "FAIL"]
    return {"propositions": results,
            "n_judged": len(judged),
            "n_pass": len(judged) - len(fails),
            "n_fail": len(fails),
            "n_unjudged": sum(1 for r in results if r["verdict"] == "unjudged"),
            "n_refusal": sum(1 for r in results if r["verdict"] == "refusal"),
            "overall": "FAIL" if fails else "PASS"}
