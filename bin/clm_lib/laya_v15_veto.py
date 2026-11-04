"""Pure consumer-graph closure for v15 dry manifests; never grants execution authority.

The collector must supply canonical handle-verified paths and exhaustive, pinned
committed/worktree/adjacent-batch evidence. Lexical normalization here is identity
comparison only, not a filesystem containment or absence proof.
"""
from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Iterable
import ntpath
from typing import Literal, TypedDict


class VetoPlan(TypedDict):
    authority: Literal["dry_run_only"]
    remaining: list[str]
    deferred: dict[str, str]


def _key(path: str) -> str:
    drive, tail = ntpath.splitdrive(path)
    if not drive or not ntpath.isabs(path) or not tail.startswith(("\\", "/")):
        raise ValueError("ABSOLUTE_WINDOWS_PATH")
    if path.startswith(("\\\\?\\", "\\\\.\\")) or "\x00" in path or ":" in tail:
        raise ValueError("CANONICAL_WINDOWS_PATH_REQUIRED")
    return ntpath.normcase(ntpath.normpath(path))


def plan_consumer_veto(
    candidates: Iterable[str],
    references: Iterable[tuple[str, str, str]],
    *,
    coverage_complete: bool,
    uncertain: Iterable[str] = (),
) -> VetoPlan:
    """Compute the fixed point; unresolved coverage vetoes the entire dry batch."""
    if type(coverage_complete) is not bool:
        raise ValueError("COVERAGE_MUST_BE_BOOLEAN")
    proposed = {_key(path) for path in candidates}
    blocked = {path: "UNRESOLVED_CONSUMER" for path in sorted({_key(p) for p in uncertain} & proposed)}
    edges = set()
    for source, target, origin in references:
        if origin not in ("committed", "worktree", "adjacent_batch"):
            raise ValueError("REFERENCE_ORIGIN")
        edges.add((_key(source), _key(target), origin))
    if not coverage_complete:
        blocked = {path: "INCOMPLETE_COVERAGE" for path in sorted(proposed)}
    dependents: dict[str, set[str]] = defaultdict(set)
    for source, target, origin in sorted(edges):
        if target not in proposed:
            continue
        dependents[source].add(target)
        if origin != "worktree" or source not in proposed:
            blocked.setdefault(target, f"{origin}:{source}")
    pending = deque(sorted(blocked))
    while pending:
        retained = pending.popleft()
        for target in sorted(dependents.get(retained, ())):
            if target not in blocked:
                blocked[target] = f"KEPT_CONSUMER:{retained}"
                pending.append(target)
    return {"authority": "dry_run_only", "remaining": sorted(proposed - blocked.keys()),
            "deferred": dict(sorted(blocked.items()))}
