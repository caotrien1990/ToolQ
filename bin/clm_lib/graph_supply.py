"""clm_lib.graph_supply — graph-anchored candidate supply (CD-P3).

Purpose
-------
CD-P2 lets a code-bearing distilled point carry an ``anchor_symbol`` (the graph
``qualified_name`` that owns the point's source line) populated JIT at distill
time. CD-P3 consumes that stored anchor at READ time to surface code-bearing
candidates when the query intent is code/documentation. ToolQ owns semantic
retrieval; ToolA owns the graph. ToolQ reads its OWN ``anchor_symbol`` column —
it does NOT call ToolA at query time and does NOT rebuild AST.

Design contract
---------------
Feature-gated OFF by default behind ``CODE_MEMORY_GRAPH_SUPPLY`` (default 0).
The graph-supply block is additionally AND-ed with the CD-P0-A retrieval-class
filter (``CODE_MEMORY_FILTER_ENABLED``) and with query intent
(``code``/``documentation``). When any of those gates is OFF:

  * ``supply_enabled()`` returns False.
  * The caller never enters the supply block; no DB reads, no scoring change.
  * Retrieval stays byte-identical to P1a (the frozen invariant).

When ON, the caller (``routes_read._hybrid_retrieve``) batch-joins the
surviving post-filter candidate ids to ``distilled_points.anchor_symbol`` and
calls :func:`apply_graph_supply`. The function is PURE: it takes hit dicts +
an anchor map and returns a new list with an additive score boost applied to
anchored hits, plus a stats dict for tracing. It never raises; malformed
input is skipped defensively.

Boost semantics
---------------
The boost is a small additive increment to ``rrf_score`` applied BEFORE
``_finalize_hit_ranking`` runs. We deliberately boost ``rrf_score`` (not
``ranking_score``) because the finalizer rebuilds ``ranking_score`` from
``rrf_score + online_rerank + literal boosts`` and would overwrite a direct
``ranking_score`` edit. Boosting ``rrf_score`` flows the increment into the
final ``ranking_score`` deterministically. The magnitude (0.05) is:

  * smaller than the online reranker contribution (0..1) so a strongly-ranked
    non-anchored candidate still beats a weakly-ranked anchored one;
  * larger than a single identifier match (0.006) so an anchored code candidate
    deterministically passes an otherwise-tied non-anchored one;
  * applied ONLY to hits whose ``anchor_symbol`` is a non-empty string AND
    whose retrieval intent matches — never as a blanket boost.

Stable reason / stat keys
-------------------------
``apply_graph_supply`` returns ``(hits, stats)`` where stats has keys:
  ``applied``   — bool, True when the boost pass ran (gate ON inside caller)
  ``intent``    — the query intent string passed in ("code"|"documentation"|...)
  ``boosted``   — int, count of hits that received the boost
  ``no_anchor`` — int, count of hits with no anchor_symbol in the map
  ``total``     — int, len(hits) on entry

The caller is responsible for gating (env vars + intent check) BEFORE calling
this function. This module contains no I/O and no env reads at call time.
"""
from __future__ import annotations

import os
from typing import Any, Iterable, Mapping

#: Additive ranking_score boost applied to anchored hits under a matching
#: code/documentation intent. See module docstring for magnitude rationale.
GRAPH_SUPPLY_BOOST = 0.05

#: Query intents for which graph supply applies. Anchored points are by
#: construction code-bearing (CD-P2 only anchors points whose source line is
#: inside a graph symbol), so "code" is the primary consumer; "documentation"
#: also admits code-class rows under CD-P0-A's allowlist and benefits from
#: the same surfacing. "conversation" and "mixed" are intentionally absent —
#: they must not trigger the boost.
SUPPLY_INTENTS = frozenset({"code", "documentation"})


def supply_enabled() -> bool:
    """CODE_MEMORY_GRAPH_SUPPLY=0 (default OFF). Lazy-read so tests can toggle.

    Note: this flag alone is NOT sufficient to enable supply — the caller in
    routes_read ANDs it with CODE_MEMORY_FILTER_ENABLED=1 (the CD-P0-A gate)
    and with a code/documentation intent. Reading this flag in isolation is
    only useful for diagnostics/tests."""
    return os.environ.get("CODE_MEMORY_GRAPH_SUPPLY", "0").strip().lower() in (
        "1", "true", "on", "yes",
    )


def _coerce_anchor(value: Any) -> str:
    """Return the anchor as a stripped string, or "" when absent/malformed."""
    if value is None:
        return ""
    try:
        s = str(value).strip()
    except Exception:
        return ""
    return s


def _coerce_intent(intent: Any) -> str:
    """Return the intent as a stripped string, or "" when absent/malformed.

    Defensive: uses ``str(intent)`` inside try/except — never the truthiness
    ``or`` trap — so an adversarial object whose ``__bool__`` raises cannot
    propagate an exception out of the pure function. The "never raises on any
    input" contract in :func:`apply_graph_supply` covers the intent argument
    too."""
    if intent is None:
        return ""
    try:
        s = str(intent)
    except Exception:
        return ""
    return s.strip().lower()


def apply_graph_supply(
    hits: Iterable[Mapping[str, Any]],
    anchor_by_chunk: Mapping[int, Any],
    intent: str,
    *,
    boost: float = GRAPH_SUPPLY_BOOST,
) -> tuple[list[Mapping[str, Any]], dict[str, Any]]:
    """Boost anchored hits under a code/documentation intent. Pure, never raises.

    Parameters
    ----------
    hits:
        Iterable of hit dicts (post retrieval_class filter, pre-finalize).
        Each must expose an integer-coercible ``id`` key (the rag_chunk id).
    anchor_by_chunk:
        Mapping chunk_id -> anchor_symbol (may be None/"" for no anchor).
        Built by the caller via the rag_chunks -> distilled_points join.
    intent:
        Query intent string. The boost applies ONLY when this is in
        ``SUPPLY_INTENTS`` (code/documentation); for any other intent the
        hits are returned unchanged with ``applied=False`` in stats.
    boost:
        Additive increment to ``rrf_score`` for anchored hits (flows into the
        final ranking_score via _finalize_hit_ranking). Defaults to
        :data:`GRAPH_SUPPLY_BOOST`. Exposed for tests; callers should not
        need to override.

    Returns
    -------
    (hits, stats):
        A NEW list of hit dicts (input dicts are copied before mutation so
        the caller's originals are untouched) plus a stats dict with the
        stable keys documented in the module docstring.

    Failure semantics
    -----------------
    Never raises. Malformed hits (missing/un-coercible id, non-dict rows) are
    passed through unchanged and counted in ``no_anchor``. A malformed anchor
    coerces to "" (no boost). Empty input returns ``([], stats_with_zeros)``.
    """
    stats: dict[str, Any] = {
        "applied": False,
        "intent": _coerce_intent(intent),
        "boosted": 0,
        "no_anchor": 0,
        "total": 0,
    }
    try:
        in_list = list(hits or [])
    except Exception:
        in_list = []
    stats["total"] = len(in_list)

    # Gate: only code/documentation intents trigger the boost. For anything
    # else (mixed/conversation/unknown) the supply pass is a strict no-op so
    # non-code queries see zero behaviour change.
    if _coerce_intent(intent) not in SUPPLY_INTENTS:
        out = []
        for h in in_list:
            try:
                out.append(dict(h))
            except Exception:
                out.append(h)
        return out, stats

    stats["applied"] = True
    out: list[Mapping[str, Any]] = []
    for h in in_list:
        try:
            hit = dict(h)
        except Exception:
            out.append(h)
            stats["no_anchor"] += 1
            continue
        try:
            cid = int(hit.get("id") or 0)
        except Exception:
            cid = 0
        anchor = ""
        if cid:
            try:
                anchor = _coerce_anchor(anchor_by_chunk.get(cid))
            except Exception:
                anchor = ""
        if anchor:
            # Boost rrf_score (NOT ranking_score) because _finalize_hit_ranking
            # rebuilds ranking_score from rrf_score + online_rerank + literal
            # boosts and would overwrite a ranking_score edit. rrf_score is
            # read as the base at line ~1042, so adding the boost here flows
            # into the final ranking_score deterministically.
            try:
                base = float(hit.get("rrf_score") or 0.0)
            except Exception:
                base = 0.0
            hit["rrf_score"] = round(base + float(boost), 6)
            # Surface the anchor on the hit so the trace/operator can see
            # WHY this candidate was boosted. Additive key — never replaces
            # an existing field.
            hit["graph_anchor"] = anchor
            stats["boosted"] += 1
        else:
            stats["no_anchor"] += 1
        out.append(hit)
    return out, stats
