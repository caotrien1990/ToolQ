#!/usr/bin/env python3
"""Query term expansion for ToolQ retrieval.

Recall-boosting layer applied BEFORE FTS/vector search. It only APPENDS
synonym/acronym variants (never removes original terms), so precision of the
original query is preserved while paraphrase/acronym recall improves.

Verified in the DEVINE real-query benchmark (V1 0.50 -> V2 0.75 Recall@5,
paraphrase 0.70 -> 0.80) with no C9 golden regression.
"""
from __future__ import annotations

import re

# Bidirectional ToolQ domain synonyms/acronyms. Keys matched case-insensitively
# on word boundaries; every hit appends the mapped expansion terms.
_EXPANSIONS: dict[str, str] = {
    # council workers / agents
    "opec": "ope opencode council worker scanner",
    "ope": "opec opencode council worker",
    "comc": "com commandcode council worker deepseek",
    "clauc": "clau council worker judgement",
    "codo": "codoc codex council worker builder",
    "codoc": "codo codex council worker builder",
    "hermc": "hermes council worker research",
    "hermes": "hermc council worker research fetch",
    # orchestrator
    "orchestrator": "toola [a] project orchestrator",
    "toola": "orchestrator [a] project",
    # subsystems / concepts
    "mcp": "model context protocol tool server",
    "rag": "retrieval augmented generation rag_chunks",
    "qsleep": "qsleep background maintenance nightly cluster",
    "qnight": "qnight pipeline distill verify vector",
    "verify": "semantic_verified qwen verify gate scoring",
    "vector": "embedding vector_chunks vectorize retrieval",
    "embedding": "vector embed semantic",
    "rollback": "restore revert backup tier rollback",
    "feedback": "agent_feedback promote quarantine query_feedback",
    "council": "worker broker dispatch multi-agent",
    "benchmark": "recall ndcg mrr golden evaluation",
    "gate": "release gate criterion threshold",
}

_WORD_RE = re.compile(r"[A-Za-z_]+|\[a\]", re.IGNORECASE)


def expansion_terms(query: str, *, max_extra_terms: int = 12) -> list[str]:
    """Return bounded domain terms without mutating the user's raw query."""
    if not query or not query.strip():
        return []
    seen = {t.lower() for t in _WORD_RE.findall(query)}
    extra: list[str] = []
    for tok in _WORD_RE.findall(query):
        mapped = _EXPANSIONS.get(tok.lower())
        if not mapped:
            continue
        for term in mapped.split():
            tl = term.lower()
            if tl not in seen:
                seen.add(tl)
                extra.append(term)
                if len(extra) >= max_extra_terms:
                    break
        if len(extra) >= max_extra_terms:
            break
    return extra


def expand_query(query: str, *, max_extra_terms: int = 12) -> str:
    """Return the legacy combined query for backward-compatible callers."""
    extra = expansion_terms(query, max_extra_terms=max_extra_terms)
    if not extra:
        return query
    return query.strip() + " " + " ".join(extra)


def build_search_branches(query: str) -> list[tuple[str, str, float]]:
    """Build independent retrieval branches.

    The raw branch always remains authoritative. Domain expansion is an
    additional, deliberately low-weight recall branch; it never overwrites the
    raw text sent to FTS, hash-vector, or semantic search.
    """
    raw = (query or "").strip()
    if not raw:
        return []
    branches: list[tuple[str, str, float]] = [("raw", raw, 1.0)]
    extra = expansion_terms(raw)
    if extra:
        branches.append(("domain_expansion", raw + " " + " ".join(extra), 0.25))
    return branches


def expand_for_search(query: str) -> str:
    """Safe wrapper: never raises; falls back to the original query on error."""
    try:
        return expand_query(query)
    except Exception:
        return query


if __name__ == "__main__":
    import sys
    q = " ".join(sys.argv[1:]) or "opec brainstorm council mcp"
    print("IN :", q)
    print("OUT:", expand_query(q))
