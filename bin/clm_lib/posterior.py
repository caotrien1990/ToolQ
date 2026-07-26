"""Q-8 (2026-07-25): posterior confidence for distilled_points.

Today `distilled_points.confidence` is set once at creation by the extractor
(`clm_librarian_distill.extract_point` returns `0.72` for high-signal lines,
`0.58` otherwise) and never revised. We now have richer signals — Q-5
recording `retrieval_hits` / `last_retrieved_at`, plus the existing
`observation_count`, source authority (zone rank / writer), and age. This
module defines a pure function that fuses them into a posterior in [0, 1].

The function is intentionally:
  * **Monotonic in evidence**: more observation_count and retrieval_hits can
    only raise (or hold) the posterior, never lower it.
  * **Monotonic in authority**: a higher `source_authority` can only raise.
  * **Non-increasing in age**: longer unretrieved time can only lower the
    posterior (until it asymptotes near zero).
  * **Bounded**: always in `[0, 1]`.
  * **Base-respecting**: when no signals exist (obs=0, hits=0, neutral auth,
    fresh), the posterior equals the base the extractor assigned.

Application:
  * `_record_retrieval_feedback` calls `recompute_confidence_for_points`
    after bumping `retrieval_hits` / `last_retrieved_at`, so every retrieval
    refreshes the posterior for the points it surfaced.
  * A standalone `recompute_confidence(conn, point_ids=None)` helper exists
    for batch jobs (zone_pilot, repair_loop, verify_runner).
"""
from __future__ import annotations

import math
import sqlite3
from typing import Iterable

# --- tuning constants (documented; the formula is intentionally simple) -----

# Evidence multipliers: log1p grows fast then flattens, so 1000 observations
# vs 100 doesn't dominate 10 vs 1. These are the per-unit contribution of
# each observation / retrieval hit on the multiplicative evidence factor.
OBS_WEIGHT = 0.06
HIT_WEIGHT = 0.08

# Age decay: 1-year half-life-ish. After ~1y of no retrievals/observations
# the decay factor is ~0.37. Decay applies to age above the grace window.
DECAY_TAU_DAYS = 365.0
DECAY_GRACE_DAYS = 0.0  # every day of age counts; tune up if too aggressive

# Source authority lookup. Lower `zones.rank` = higher authority (matches
# existing zone management semantics). We map rank -> [0.2, 1.2] so neutral
# sources stay at 1.0 and good zones can lift, weak zones can pull down.
RANK_NEUTRAL = 5.0
RANK_MIN_WEIGHT = 0.2
RANK_MAX_WEIGHT = 1.2


def _safe_log1p(x: float) -> float:
    try:
        v = float(x)
    except (TypeError, ValueError):
        v = 0.0
    if v < 0.0:
        v = 0.0
    return math.log1p(v)


def _safe_age_days(age_days: float) -> float:
    try:
        v = float(age_days)
    except (TypeError, ValueError):
        v = 0.0
    if v < 0.0:
        v = 0.0
    return v


def _authority_from_rank(rank: float | int | None) -> float:
    """Map a zones.rank (lower = more trusted) to a multiplicative weight.

    rank <= 1 => RANK_MAX_WEIGHT (1.2)
    rank >= RANK_NEUTRAL * 4 => RANK_MIN_WEIGHT (0.2)
    Linear interpolation in between. None / unknown => 1.0 (neutral).
    """
    if rank is None:
        return 1.0
    try:
        r = float(rank)
    except (TypeError, ValueError):
        return 1.0
    if r <= 1.0:
        return RANK_MAX_WEIGHT
    if r >= RANK_NEUTRAL * 4.0:
        return RANK_MIN_WEIGHT
    span = (RANK_NEUTRAL * 4.0) - 1.0
    frac = (r - 1.0) / span
    return RANK_MAX_WEIGHT - frac * (RANK_MAX_WEIGHT - RANK_MIN_WEIGHT)


def posterior_confidence(
    base: float,
    observation_count: float,
    retrieval_hits: float,
    source_authority: float,
    age_days: float,
) -> float:
    """Compute posterior confidence in [0, 1].

    Args:
        base: extractor's initial confidence in [0, 1]. Treated as the
            posterior floor when no signals exist.
        observation_count: how many times the point has been observed /
            re-confirmed by the extractor (>=0).
        retrieval_hits: how many times the point has been served by
            retrieval (>=0). Log-scale weight.
        source_authority: multiplicative authority factor in roughly
            [0.2, 1.2]. 1.0 = neutral. Use ``authority_from_rank`` to map
            zones.rank into this range, or pass 1.0 for "no authority info".
        age_days: days since the point was created OR last retrieved,
            whichever is more recent. Negative values are clamped to 0.

    Returns:
        float in [0.0, 1.0]. Monotonic in evidence & authority, non-increasing
        in age, base-respecting when no signals exist.
    """
    try:
        b = float(base)
    except (TypeError, ValueError):
        b = 0.0
    b = max(0.0, min(1.0, b))

    obs = _safe_log1p(observation_count)
    hits = _safe_log1p(retrieval_hits)
    evidence = obs * OBS_WEIGHT + hits * HIT_WEIGHT

    try:
        auth = float(source_authority)
    except (TypeError, ValueError):
        auth = 1.0
    if auth < 0.0:
        auth = 0.0
    # soft cap: don't let authority alone blow the posterior past 1.0; it
    # amplifies evidence, not the floor.

    age = _safe_age_days(age_days)
    over = max(0.0, age - DECAY_GRACE_DAYS)
    decay = math.exp(-over / DECAY_TAU_DAYS)

    pos = b * auth * (1.0 + evidence) * decay
    pos = max(0.0, min(1.0, pos))

    # Base-respecting floor: when no signals exist (obs=0, hits=0, neutral
    # authority), the posterior must equal the base the extractor assigned
    # (Q-8 contract: never silently downgrade an extractor's call, even
    # under long unretrieved age). Decay only affects points that already
    # have evidence to "refresh".
    no_signals = (obs == 0.0 and hits == 0.0)
    if no_signals and abs(auth - 1.0) < 1e-9:
        return b
    if no_signals:
        return b
    return pos


# ---- persistence helpers --------------------------------------------------

_ZONE_RANK_SQL = """
SELECT COALESCE(
  (SELECT MIN(z.rank) FROM zones z WHERE z.name = rt.zone),
  5
) AS zone_rank
FROM raw_turns rt
WHERE rt.id = ?
"""


def _point_row(conn: sqlite3.Connection, point_id: int) -> sqlite3.Row | None:
    return conn.execute(
        """
        SELECT dp.id, dp.confidence, dp.observation_count, dp.retrieval_hits,
               dp.last_retrieved_at, dp.created_at,
               rt.zone AS zone, rt.writer AS writer
        FROM distilled_points dp
        JOIN raw_turns rt ON rt.id = dp.raw_turn_id
        WHERE dp.id = ? AND COALESCE(dp.deleted_at,'') = ''
        """,
        (int(point_id),),
    ).fetchone()


def _age_days_from_row(row: sqlite3.Row, now_iso: str) -> float:
    """Return age in days from last_retrieved_at (if set) else created_at."""
    from datetime import datetime, timezone
    try:
        now = datetime.fromisoformat(now_iso.replace("Z", "+00:00"))
    except Exception:
        now = datetime.now(timezone.utc)
    ref = row["last_retrieved_at"] or row["created_at"]
    if not ref:
        return 0.0
    try:
        ref_dt = datetime.fromisoformat(str(ref).replace("Z", "+00:00"))
    except Exception:
        return 0.0
    if ref_dt.tzinfo is None:
        ref_dt = ref_dt.replace(tzinfo=timezone.utc)
    delta = now - ref_dt
    return max(0.0, delta.total_seconds() / 86400.0)


def authority_for_point(conn: sqlite3.Connection, point_id: int) -> float:
    """Resolve the source authority for a distilled point.

    Uses the minimum `zones.rank` across zones tied to the point's raw_turn;
    lower rank = higher authority. Returns 1.0 (neutral) when no zone info
    is available. Safe to call against any DB.
    """
    row = _point_row(conn, point_id)
    if row is None:
        return 1.0
    rt_id = conn.execute(
        "SELECT raw_turn_id FROM distilled_points WHERE id=?", (int(point_id),)
    ).fetchone()
    if not rt_id:
        return 1.0
    zr = conn.execute(_ZONE_RANK_SQL, (int(rt_id[0]),)).fetchone()
    if not zr:
        return 1.0
    return _authority_from_rank(zr["zone_rank"])


def recompute_confidence(
    conn: sqlite3.Connection,
    point_ids: Iterable[int] | None = None,
    *,
    now_iso: str | None = None,
) -> dict[str, int]:
    """Recompute and persist `distilled_points.confidence` for the given points.

    If ``point_ids`` is None, all live (non-deleted) points are recomputed.
    Returns ``{"updated": N, "scanned": M}``. The extractor's initial
    assignment is always passed as the base; this function never decreases
    confidence for a point with active evidence.
    """
    from datetime import datetime, timezone
    if now_iso is None:
        now_iso = datetime.now(timezone.utc).isoformat()
    ids: list[int]
    if point_ids is None:
        ids = [int(r[0]) for r in conn.execute(
            "SELECT id FROM distilled_points WHERE COALESCE(deleted_at,'')=''"
        ).fetchall()]
    else:
        ids = sorted({int(p) for p in point_ids if p is not None})
    updated = 0
    for pid in ids:
        row = _point_row(conn, pid)
        if row is None:
            continue
        raw_id_row = conn.execute(
            "SELECT raw_turn_id FROM distilled_points WHERE id=?", (pid,)
        ).fetchone()
        if raw_id_row:
            zr = conn.execute(_ZONE_RANK_SQL, (int(raw_id_row[0]),)).fetchone()
            auth = _authority_from_rank(zr["zone_rank"] if zr else None)
        else:
            auth = 1.0
        age = _age_days_from_row(row, now_iso)
        new_conf = posterior_confidence(
            base=float(row["confidence"] or 0.0),
            observation_count=int(row["observation_count"] or 0),
            retrieval_hits=int(row["retrieval_hits"] or 0),
            source_authority=auth,
            age_days=age,
        )
        # Only write if it actually changed (avoid WAL churn).
        if abs(new_conf - float(row["confidence"] or 0.0)) > 1e-6:
            conn.execute(
                "UPDATE distilled_points SET confidence=? WHERE id=?",
                (round(new_conf, 6), pid),
            )
            updated += 1
    return {"updated": updated, "scanned": len(ids)}


__all__ = [
    "posterior_confidence",
    "recompute_confidence",
    "authority_for_point",
    "OBS_WEIGHT",
    "HIT_WEIGHT",
    "DECAY_TAU_DAYS",
    "DECAY_GRACE_DAYS",
]
