"""clm_lib.anchor_fragment — per-fragment anchor line selection (CD-P2 fix).

WHY (ANCHOR_CLAIM_OPE_20261119, verified read-only 2026-11-19)
--------------------------------------------------------------
D1: both anchor writers resolved ONE turn-level representative line
('source_line_start') for EVERY point of a turn, so a fragment from a
different function inherited the first line's symbol (measured: 52
consecutive fails sharing one anchor across 3 source ranges). The fix
locates EACH point's own 'evidence_snippet' inside the turn's frozen
source window and resolves from that line. Unlocatable or ambiguous
fragments are LEFT ALONE (NULL anchor) and logged — never guessed.

D2: neither writer bound the DTO revision to the turn's frozen source.
A DTO that postdates the turn may carry shifted line numbers; before
stamping from such a DTO the fragment must ALSO resolve to the SAME
symbol in the LIVE full source file (mechanical cross-check, no model).
Unknown revisions (commit-hash provenance, unparseable timestamps) are
treated as postdating — fail-closed: the cross-check is required.

This module is pure text/projection logic. The symbol matcher itself
lives in clm_lib.anchor (verified correct, smallest-enclosing-symbol)
and is NOT modified or duplicated here.

Stable reason strings (contract — callers may pattern-match):
  "ok"                        — fragment located to one contiguous line run
  "no_window"                 — empty window text or non-positive start line
  "no_snippet"                — empty snippet or no usable segment
  "fragment_not_found"        — no window line contains any snippet segment
  "fragment_ambiguous"        — matches form >1 disjoint line run (leave alone)
  "drift_live_unreadable"     — D2 cross-check: live source unreadable
  "drift_fragment_not_found"  — D2 cross-check: fragment absent from live file
  "drift_fragment_ambiguous"  — D2 cross-check: fragment ambiguous in live file
  "drift_anchor_mismatch"     — D2 cross-check: live resolution disagrees
"""
from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Callable

_ELLIPSIS = re.compile(r"\.{3}|…")
_NUMBERING = re.compile(r"^\s*\d+[.)]\s+")
_WS = re.compile(r"\s+")

# A segment shorter than this is too generic to locate a line safely; the
# ambiguity rule below is the real guard, this only filters noise like "e".
MIN_SEGMENT_CHARS = 16


def _norm(text: str) -> str:
    """Collapse whitespace so excerpt formatting never defeats a match."""
    return _WS.sub(" ", text or "").strip()


def _segments(evidence_snippet: str, min_chars: int) -> list[str]:
    """Split an excerpt into locatable segments.

    Evidence snippets are truncated excerpts: they carry ellipses ("..." /
    "…") and list numbering ("1. "). Split on ellipses and newlines, strip
    the numbering, keep segments long enough to be distinctive.
    """
    segs: list[str] = []
    for part in _ELLIPSIS.split(evidence_snippet or ""):
        for raw in part.splitlines():
            seg = _norm(_NUMBERING.sub("", raw))
            if len(seg) >= min_chars:
                segs.append(seg)
    return segs


def locate_fragment_line(
    window_text: str | None,
    window_start_line: int | None,
    evidence_snippet: str | None,
    min_segment_chars: int = MIN_SEGMENT_CHARS,
) -> tuple[int | None, str]:
    """Locate the point's OWN fragment line inside the frozen source window.

    Parameters:
        window_text: the turn's frozen source window (raw_turns.user_prompt
            for file-route turns), whose first line is window_start_line.
        window_start_line: 1-based absolute line of the window's first line.
        evidence_snippet: the point's verbatim excerpt (may carry ellipses).

    Returns (absolute_line | None, reason). The matched lines must form
    ONE contiguous run (a multi-line excerpt); >1 disjoint run means the
    fragment occurs in several places — ambiguous, leave alone. The
    returned line is the run's FIRST line. Never raises.
    """
    try:
        start = int(window_start_line) if window_start_line is not None else 0
    except (TypeError, ValueError, OverflowError):
        start = 0
    if not window_text or start <= 0:
        return None, "no_window"
    if not (evidence_snippet or "").strip():
        return None, "no_snippet"
    segs = _segments(evidence_snippet or "", min_segment_chars)
    if not segs:
        return None, "no_snippet"
    lines = [_norm(l) for l in window_text.splitlines()]
    matched: set[int] = set()
    for seg in segs:
        for i, ln in enumerate(lines):
            if seg in ln:
                matched.add(start + i)
    if not matched:
        return None, "fragment_not_found"
    ordered = sorted(matched)
    runs = 1
    for a, b in zip(ordered, ordered[1:]):
        if b - a > 1:
            runs += 1
    if runs > 1:
        return None, "fragment_ambiguous"
    return ordered[0], "ok"


def _parse_iso_utc(value) -> float | None:
    """Parse an ISO timestamp to epoch seconds; naive values are UTC (the
    store writes utc_now()). Returns None when unparseable."""
    if not value:
        return None
    s = str(value).strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def dto_postdates_turn(dto: dict | None, turn_created_at) -> bool:
    """True when the DTO's revision is NEWER than the turn's frozen source —
    or when either side is unknown (fail-closed: the D2 cross-check is
    then required). Provenance commit_or_mtime is an epoch-milliseconds
    string for mtime-based DTOs; a commit hash is not comparable ->
    unknown."""
    prov = dto.get("provenance") if isinstance(dto, dict) else None
    if not isinstance(prov, dict):
        prov = {}
    raw = str(prov.get("commit_or_mtime", "") or "").strip()
    turn_ts = _parse_iso_utc(turn_created_at)
    if not raw.isdigit() or turn_ts is None:
        return True
    return int(raw) / 1000.0 > turn_ts


def live_source_crosscheck(
    source_path: str | None,
    evidence_snippet: str | None,
    resolve: Callable[[str, int], tuple[str | None, str]],
    window_anchor: str,
    file_cache: dict | None = None,
) -> tuple[bool, str]:
    """D2 mechanical cross-check: locate the fragment in the LIVE full
    source file and resolve it with the SAME DTO; stamp only when the
    live resolution equals the window resolution. file_cache (optional
    dict path->text|None) amortises full-file reads across a backfill
    batch. Never raises."""
    if not source_path:
        return False, "drift_live_unreadable"
    if file_cache is not None and source_path in file_cache:
        text = file_cache[source_path]
    else:
        try:
            with open(source_path, "r", encoding="utf-8", errors="replace") as fh:
                text = fh.read()
        except Exception:
            text = None
        if file_cache is not None:
            file_cache[source_path] = text
    if text is None:
        return False, "drift_live_unreadable"
    if not text:
        return False, "drift_fragment_not_found"
    line, why = locate_fragment_line(text, 1, evidence_snippet)
    if not line:
        return False, "drift_" + why
    anchor2, _reason = resolve(source_path, line)
    if anchor2 and anchor2 == window_anchor:
        return True, "ok"
    return False, "drift_anchor_mismatch"


__all__ = [
    "MIN_SEGMENT_CHARS",
    "locate_fragment_line",
    "dto_postdates_turn",
    "live_source_crosscheck",
]
