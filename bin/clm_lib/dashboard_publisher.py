"""Bounded off-request dashboard publisher and immutable memory-only request view."""
from __future__ import annotations

import copy
import inspect
import json
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from clm_lib.observability import stamp_age_seconds
from clm_lib.store import _CACHE_SIZE, _retrieve_busy_timeout_ms

MAX_BYTES = 1048576
TABLES = ("raw_turns", "distilled_points", "rag_chunks", "vector_chunks")
COLLECT_PHASES = ("metrics", "live_counts", "recent", "coverage", "zones")
COLLECT_RECORDS_NAME = "dashboard_collect_records.jsonl"
RECENT_BUDGET_S = 0.5  # SP-3.2 WI-1: recent block's own budget ceiling
COVERAGE_CACHE_TTL_S = 60.0  # SP-3.2 WI-1: side-computation cache TTL


def _phase_record(phase, duration_s, outcome, exc=None, message=None, cache_age_s=None):
    """One phase entry of a collect generation record (SP-3.1). cache_age_s is
    the side-computation cache-age field: present in the schema from the
    start; SP-3.2 populates it on the cache-served coverage/zones records."""
    return {"phase": phase, "duration_s": round(float(duration_s), 6),
            "outcome": outcome,
            "error_class": type(exc).__name__ if exc is not None else None,
            "error_message": (str(exc) if exc is not None else message),
            "cache_age_s": (round(float(cache_age_s), 6) if cache_age_s is not None else None)}


def _collect_records_path(metrics_path):
    """Append-only collect record stream in the qsleep ledger directory of
    the publisher's home (the ledger_dir convention: home / "qsleep" /
    "ledger"; the publisher's home is the parent of its metrics/ dir)."""
    metrics = Path(metrics_path).resolve()
    if metrics.parent.name != "metrics":
        return None  # no established home: ad-hoc callers/tests pass a bare
        # metrics filename; there is no ledger home to write to.
    return metrics.parent.parent / "qsleep" / "ledger" / COLLECT_RECORDS_NAME


def _emit_collect_record(metrics_path, record):
    """Best-effort persistence of one generation record. Failure-isolated: a
    failed write never propagates into collect's caller and never alters the
    returned payload."""
    try:
        path = _collect_records_path(metrics_path)
        if path is None:
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record) + "\n")
    except Exception:
        pass


def _finish_collect_record(metrics_path, phase_records, total_s, errors, teardown_s=0.0):
    """Fill phases that never ran, assemble the generation record in
    canonical phase order, and persist it. Called only after collect's
    measured span has closed (duration_s already computed), so the write
    never sits inside the measured budget. teardown_s is the timer-measured
    connection-teardown time (the two close() calls): it sits inside the
    measured span but outside every phase, so the phases alone do not sum
    to the total -- phases + teardown_s do. On the re-raise path it carries
    only the closes completed by then, matching that record's pre-close
    total."""
    seen = {entry["phase"] for entry in phase_records}
    for phase in COLLECT_PHASES:
        if phase not in seen:
            phase_records.append(_phase_record(phase, 0.0, "not_reached"))
    phase_records.sort(key=lambda entry: COLLECT_PHASES.index(entry["phase"]))
    record = {"ts_utc": datetime.now(timezone.utc).isoformat(),
              "duration_s": round(float(total_s), 6),
              "teardown_s": round(float(teardown_s), 6),
              "phases": list(phase_records),
              "errors": list(errors)}
    _emit_collect_record(metrics_path, record)


def _empty_distill_coverage(reason, computed_at=None):
    return {"total_raw": None, "distilled": None, "pct": None, "by_zone": {},
            "computed_at": computed_at, "status": "unknown",
            "reason": reason, "exact_live": False,
            "queue_count": None, "pend": None, "pending_breakdown": None}


def _coverage_exact_live(coverage):
    """K-33: the coverage block's exact_live, HYBRID definition -- true
    only when BOTH conditions hold:
      (1) compute-time stamp: the block is the result of a successful
          direct-on-DB compute (status "ok") and carries the stamp set
          in _coverage_zones_compute; empty/timeout/error blocks keep
          exact_live False and never qualify;
      (2) serve-time age bound: the block's computed_at is at most 120s
          old (the snapshot's own stale bound) -- past that, the flag
          dies with the data it certifies instead of living forever in
          a stale-while-revalidate cache.
    This is the coverage-tier flag only; the collect tier's exact_live
    (live counts, read out as counts_live) is a separate fact and is
    not computed here."""
    if not isinstance(coverage, dict):
        return False
    if coverage.get("status") != "ok" or coverage.get("exact_live") is not True:
        return False
    computed_at = coverage.get("computed_at")
    if not isinstance(computed_at, str) or not computed_at:
        return False
    try:
        parsed = datetime.strptime(
            computed_at, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return False
    age_s = (datetime.now(timezone.utc) - parsed).total_seconds()
    return -5.0 <= age_s <= 120.0


def _normalize_activity_now(value):
    """A12 seam: normalize an injected activity anchor to the SQL form
    'YYYY-MM-DD HH:MM:SS' (UTC). Accepts a datetime or a string in the
    emitted stamp format; anything else raises ValueError, which the
    caller treats as 'no anchor' (activity unknown, never guessed)."""
    if isinstance(value, datetime):
        dt = value
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    text = str(value).strip()
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed.strftime("%Y-%m-%d %H:%M:%S")


def _format_activity_stamp(value):
    """A8: re-emit a SQLite datetime() value ('YYYY-MM-DD HH:MM:SS') in
    the single emitted format %Y-%m-%dT%H:%M:%SZ -- never the raw
    SQLite string. Unparseable values become None (unknown)."""
    if not value:
        return None
    text = str(value).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%dT%H:%M:%SZ")
        except ValueError:
            continue
    return None


def _reset_zones_activity_unknown(result):
    """A9/A11a: force every activity field of a compute result to
    unknown in place (count/computed/stamps + per-zone flags)."""
    result["zones_active_count"] = None
    result["zones_activity_computed"] = False
    result["zones_activity_computed_at"] = None
    result["zones_activity_computed_mono"] = None
    for zone in result.get("zones") or []:
        if isinstance(zone, dict):
            zone["raw_new_in_window"] = None
            zone["points_new_in_window"] = None
            zone["active_in_window"] = None
            zone["last_activity_at"] = None


def _zones_activity_view(data):
    """Serve-time activity view for read() (A1/A8/A11a): applies the
    180s age bound to a snapshot's activity block and returns the
    normalized zones + top-level activity fields. Mono, when present,
    decides ALONE (wall is never consulted); the wall stamp is used
    only when mono is absent, with the -5s tolerance of
    _coverage_exact_live, and a missing/unparseable stamp with no
    mono is unknown. On unknown/stale, per-zone flags and
    last_activity_at are null (never partial values)."""
    zones_in = data.get("zones") or []
    ok = bool(data.get("zones_activity_computed", False))
    if ok:
        mono = data.get("zones_activity_computed_mono")
        if mono is not None:
            try:
                age = time.monotonic() - float(mono)
            except (TypeError, ValueError):
                age = None
            if age is None:
                ok = False
            else:
                if age < 0:
                    age = 0.0
                ok = age <= 180.0
        else:
            stamp = data.get("zones_activity_computed_at")
            parsed = None
            if isinstance(stamp, str) and stamp:
                try:
                    parsed = datetime.strptime(
                        stamp, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
                except ValueError:
                    parsed = None
            if parsed is None:
                ok = False
            else:
                age = (datetime.now(timezone.utc) - parsed).total_seconds()
                if -5.0 <= age < 0:
                    age = 0.0
                ok = 0.0 <= age <= 180.0
    zones_out = []
    for zone in zones_in:
        entry = dict(zone) if isinstance(zone, dict) else zone
        if isinstance(entry, dict) and not ok:
            entry["raw_new_in_window"] = None
            entry["points_new_in_window"] = None
            entry["active_in_window"] = None
            entry["last_activity_at"] = None
        zones_out.append(entry)
    return {"zones": zones_out,
            "zones_active_count": data.get("zones_active_count") if ok else None,
            "zones_activity_computed": bool(ok),
            "zones_activity_window_days": data.get("zones_activity_window_days", 7),
            "zones_activity_computed_at": data.get("zones_activity_computed_at") if ok else None}


def _coverage_zones_compute(database, deadline=None, now_utc=None):
    """Compute the distill-coverage + per-zone counts block on its own
    connection (SP-3.2 WI-1) -- the single source for this block. The
    publisher's side computation calls it with no deadline (off the collect
    clock); a standalone collect() calls it with the collect deadline.
    Returns the payloads plus the per-part outcomes a caller mirrors into
    collect's phase records: coverage / coverage_exc /
    coverage_degraded_timeout, zones / zones_exc / counts_status,
    names_exc / connect_exc, per-part durations, the connection close time
    (close_s: in standalone mode it lands in collect's teardown bucket), and
    computed_mono / duration_s for the cache's TTL + age reads."""
    started = time.monotonic()
    result = {"coverage": _empty_distill_coverage("covered_raw_count_unavailable"),
              "coverage_exc": None, "coverage_degraded_timeout": False,
              "zones": [], "zones_computed": False, "zones_exc": None, "counts_status": "ok",
              "zones_active_count": None, "zones_activity_computed": False,
              "zones_activity_window_days": 7, "zones_activity_computed_at": None,
              "zones_activity_computed_mono": None, "points_exc": None,
              "names_exc": None, "connect_exc": None,
              "durations": {"names": 0.0, "coverage": 0.0, "zones": 0.0},
              "close_s": 0.0, "computed_mono": None, "duration_s": 0.0}
    conn = None
    try:
        conn = sqlite3.connect(Path(database).resolve().as_uri() + "?mode=ro", uri=True, timeout=.05)
        conn.execute("PRAGMA busy_timeout=%d" % _retrieve_busy_timeout_ms())
        conn.execute("PRAGMA query_only=ON")
        conn.execute("PRAGMA cache_size=%d" % _CACHE_SIZE)
        if deadline is not None:
            conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
        _t0 = time.monotonic()
        try:
            rows = conn.execute("SELECT name FROM zones ORDER BY name LIMIT 100").fetchall()
            names = {str(row[0]) for row in rows}
        except sqlite3.Error as exc:
            result["names_exc"] = exc
            result["durations"]["names"] = time.monotonic() - _t0
            return result
        result["durations"]["names"] = time.monotonic() - _t0
        _t0 = time.monotonic()
        if deadline is not None and time.monotonic() >= deadline:
            result["coverage"] = _empty_distill_coverage("coverage_scan_timeout")
            result["coverage_degraded_timeout"] = True
        else:
            try:
                raw_ids = {row[0] for row in conn.execute(
                    "SELECT id FROM raw_turns WHERE COALESCE(deleted_at,'')=''")}
                point_raws = {row[0] for row in conn.execute(
                    "SELECT DISTINCT raw_turn_id FROM distilled_points "
                    "WHERE COALESCE(deleted_at,'')='' AND raw_turn_id IS NOT NULL")}
                live = raw_ids
                covered = live & point_raws
                total = len(live)
                distilled = len(covered)
                # Q-2/K-04: partition pend (live raw turns with no live
                # point) by status/zone in THIS SAME coverage generation.
                # pend is defined over the 4-status universe below; the
                # 5 keys are a true partition of it, and queue_count is
                # the eligible subset (captured anywhere + distilled Z4
                # requeue) -- an eligibility count by status/zone/points,
                # NOT a simulation of the distill selector's writer
                # whitelist, dedup guard or per-cycle LIMIT.
                pending_breakdown = {"captured": 0, "distilled_z4_requeue": 0,
                                     "distilled_other": 0, "skipped": 0,
                                     "unindexable": 0}
                for rid, status, zone in conn.execute(
                        "SELECT id, status, zone FROM raw_turns "
                        "WHERE COALESCE(deleted_at,'')=''"):
                    if rid in covered:
                        continue
                    if status == "captured":
                        pending_breakdown["captured"] += 1
                    elif status == "distilled" and zone == "Z4":
                        pending_breakdown["distilled_z4_requeue"] += 1
                    elif status == "distilled":
                        pending_breakdown["distilled_other"] += 1
                    elif status == "skipped":
                        pending_breakdown["skipped"] += 1
                    elif status == "unindexable":
                        pending_breakdown["unindexable"] += 1
                result["coverage"] = {
                    "total_raw": total, "distilled": distilled,
                    "pct": (round(100.0 * distilled / total, 2) if total else 0.0),
                    "by_zone": {},
                    "computed_at": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "status": "ok",
                    "reason": "distinct_live_raw_lineage" if total else "no_live_raw",
                    # K-33 exact_live -- HYBRID definition, condition 1 of
                    # 2 (the compute-time stamp): True is stamped HERE,
                    # only on this successful direct-on-DB compute path
                    # (status "ok", distinct-live-lineage method); the
                    # empty/timeout/error coverage built by
                    # _empty_distill_coverage keeps False. Condition 2 --
                    # the serve-time age bound on computed_at (<= 120s) --
                    # is enforced by _coverage_exact_live wherever the
                    # flag is read, so a stale-while-revalidate cache
                    # entry cannot keep the flag alive past its data.
                    "exact_live": True,
                    "queue_count": (pending_breakdown["captured"]
                                    + pending_breakdown["distilled_z4_requeue"]),
                    "pend": sum(pending_breakdown.values()),
                    "pending_breakdown": pending_breakdown,
                }
            except sqlite3.Error as exc:
                result["coverage_exc"] = exc
                reason = "coverage_scan_timeout" if "interrupt" in str(exc).lower() else "coverage_scan_error"
                result["coverage"] = _empty_distill_coverage(reason)
        result["durations"]["coverage"] = time.monotonic() - _t0
        # Per-zone raw counts for the Zones page. They run after coverage, so
        # a coverage failure never costs these counts, nor the reverse.
        _t0 = time.monotonic()
        zone_counts, subzones, counts_status = {}, {}, "ok"
        zones_exc = None
        # PkgC-c activity anchor (A12): ONE now for both window
        # predicates -- the injected now_utc when given, else a single
        # SELECT datetime('now') captured here and bound as a parameter
        # to both queries (neither query calls datetime('now') itself).
        act_now_sql = None
        try:
            if now_utc is not None:
                act_now_sql = _normalize_activity_now(now_utc)
            else:
                _act_row = conn.execute("SELECT datetime('now')").fetchone()
                act_now_sql = _act_row[0] if _act_row else None
        except Exception:
            act_now_sql = None
        raw_window = {}
        try:
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError("zone_counts_budget")
            if act_now_sql is not None:
                for zone, total, alive, raw_new, raw_last in conn.execute(
                        "SELECT zone, COUNT(*), SUM(CASE WHEN COALESCE(deleted_at,'')='' THEN 1 ELSE 0 END), "
                        "SUM(CASE WHEN COALESCE(deleted_at,'')='' AND datetime(created_at) BETWEEN datetime(?,'-7 days') AND datetime(?) THEN 1 ELSE 0 END), "
                        "MAX(CASE WHEN COALESCE(deleted_at,'')='' AND datetime(created_at) BETWEEN datetime(?,'-7 days') AND datetime(?) THEN datetime(created_at) END) "
                        "FROM raw_turns GROUP BY zone", (act_now_sql, act_now_sql, act_now_sql, act_now_sql)):
                    zone_counts[str(zone or "unknown")] = (int(total or 0), int(alive or 0))
                    raw_window[str(zone or "unknown")] = (int(raw_new or 0) > 0, raw_last)
            else:
                for zone, total, alive in conn.execute(
                        "SELECT zone, COUNT(*), SUM(CASE WHEN COALESCE(deleted_at,'')='' THEN 1 ELSE 0 END) "
                        "FROM raw_turns GROUP BY zone"):
                    zone_counts[str(zone or "unknown")] = (int(total or 0), int(alive or 0))
        except (sqlite3.Error, TimeoutError) as exc:
            zones_exc = exc
            zone_counts = {}
            raw_window = {}
            counts_status = ("unknown_budget" if isinstance(exc, TimeoutError)
                             or "interrupt" in str(exc).lower() else "unknown_error")
        # PkgC-c points family (A10): its own query in THIS zones phase,
        # beside the raw GROUP BY, with its own try/except and its own
        # points_exc -- Q-1 on BOTH sides (live point, live raw parent;
        # the zone comes from the parent). It never touches zones_exc /
        # counts_status, and coverage_exc never feeds the activity mark.
        points_window = {}
        points_exc = None
        if act_now_sql is not None:
            try:
                for zone, n_points, last_at in conn.execute(
                        "SELECT rt.zone, COUNT(*), MAX(datetime(dp.created_at)) "
                        "FROM distilled_points dp JOIN raw_turns rt ON rt.id = dp.raw_turn_id "
                        "WHERE COALESCE(dp.deleted_at,'')='' AND COALESCE(rt.deleted_at,'')='' "
                        "AND datetime(dp.created_at) BETWEEN datetime(?,'-7 days') AND datetime(?) "
                        "GROUP BY rt.zone", (act_now_sql, act_now_sql)):
                    points_window[str(zone or "unknown")] = (int(n_points or 0) > 0, last_at)
            except sqlite3.Error as exc:
                points_exc = exc
                points_window = {}
        result["points_exc"] = points_exc
        if counts_status == "ok":
            try:
                # SQ-1 (R7): only LIVE zone_index lines may advertise a
                # subzone on the Zones page; the deleted_at predicate is
                # guarded for pre-S1 schemas without that column.
                zi_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(zone_index)")}
                zi_live = " AND COALESCE(deleted_at,'')=''" if "deleted_at" in zi_cols else ""
                for zone, sub in conn.execute(
                        "SELECT zone, subzone FROM zone_index WHERE COALESCE(subzone,'')!=''" + zi_live + " "
                        "GROUP BY zone, subzone LIMIT 1000"):
                    subzones.setdefault(str(zone), []).append(str(sub))
            except sqlite3.Error as exc:
                zones_exc = zones_exc or exc
                subzones = {}  # subzone tags are optional; the counts stand without them
        known = counts_status == "ok"
        # A10 sign formula: names_ok (this line is only reached when the
        # names phase did not return early) AND raw_window_ok
        # (counts_status == "ok" on the extended counts query) AND
        # points_window_ok (the join above ran without exception).
        raw_window_ok = counts_status == "ok" and act_now_sql is not None
        points_window_ok = points_exc is None and act_now_sql is not None
        activity_computed = bool(raw_window_ok and points_window_ok)
        built_zones = []
        active_count = 0
        for name in sorted(names)[:100]:
            entry = {"name": name,
                     "raw_turns_alive": zone_counts.get(name, (0, 0))[1] if known else None,
                     "raw_turns_total": zone_counts.get(name, (0, 0))[0] if known else None,
                     "description": "", "subzones": subzones.get(name, []), "auto_update": False,
                     "counts_status": counts_status}
            if activity_computed:
                raw_new, raw_last = raw_window.get(name, (False, None))
                pts_new, pts_last = points_window.get(name, (False, None))
                lasts = [v for v in (raw_last, pts_last) if v]
                entry["raw_new_in_window"] = bool(raw_new)
                entry["points_new_in_window"] = bool(pts_new)
                entry["active_in_window"] = bool(raw_new or pts_new)
                entry["last_activity_at"] = (_format_activity_stamp(max(lasts)) if lasts else None)
                if raw_new or pts_new:
                    active_count += 1
            else:
                entry["raw_new_in_window"] = None
                entry["points_new_in_window"] = None
                entry["active_in_window"] = None
                entry["last_activity_at"] = None
            built_zones.append(entry)
        result["zones"] = built_zones
        result["zones_active_count"] = active_count if activity_computed else None
        result["zones_activity_computed"] = activity_computed
        result["zones_activity_window_days"] = 7
        if activity_computed:
            result["zones_activity_computed_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            result["zones_activity_computed_mono"] = time.monotonic()
        else:
            result["zones_activity_computed_at"] = None
            result["zones_activity_computed_mono"] = None
        # Q-4/K-12: reaching this line means the zones-list phase (the
        # names query above) actually ran and this list -- even an
        # empty one -- is its result for this generation. The marker
        # is about the LIST phase only; a counts failure
        # (counts_status=unknown_*) does not un-compute the list.
        result["zones_computed"] = True
        result["zones_exc"] = zones_exc
        result["counts_status"] = counts_status
        result["durations"]["zones"] = time.monotonic() - _t0
        return result
    except (sqlite3.Error, OSError) as exc:
        result["connect_exc"] = exc
        return result
    finally:
        if conn is not None:
            _close_t0 = time.monotonic()
            try:
                conn.close()
            except Exception:
                pass
            result["close_s"] = time.monotonic() - _close_t0
        result["computed_mono"] = time.monotonic()
        result["duration_s"] = result["computed_mono"] - started
        if result["duration_s"] > 120.0:
            # A9 (PkgC-c): a whole-function compute slower than 120s
            # forfeits ONLY its activity fields (unknown for this cycle);
            # the zones list / coverage of the same run stay fresh and
            # the cache still installs the dict whole.
            _reset_zones_activity_unknown(result)


def collect(database, metrics_path, budget=1.0, coverage_cache=None):
    """Off-request collect (SP-3.2 WI-1 budget structure). Metrics first;
    then recent FIRST on its OWN budget (RECENT_BUDGET_S, capped by the
    collect budget) behind an entry guard; live counts on the remaining
    collect budget; coverage + zone counts last, read from the publisher's
    TTL side-computation cache when one is supplied (coverage_cache: a
    zero-arg callable returning the cache dict, or None before the first
    fill). A standalone call without a cache computes that block inline, as
    collect did before WI-1. A request only ever reads the result."""
    started = time.monotonic()
    deadline = started + budget
    phase_records = []
    _teardown_s = 0.0
    out = {"counts": {key: None for key in TABLES}, "writers": [], "zones": [],
           "zones_computed": False,  # Q-4/K-12: True only when the zones phase lands below
           "zones_active_count": None, "zones_activity_computed": False,
           "zones_activity_window_days": 7, "zones_activity_computed_at": None,
           "zones_activity_computed_mono": None,
           "recent_raw_turns": [], "recent_distilled": [], "errors": [],
           "counts_source": "unknown", "counts_observed_at": None,
           "database": str(Path(database).resolve()), "published_at": time.time(),
           "distill_coverage": _empty_distill_coverage("covered_raw_count_unavailable")}
    out["counts"]["vector_chunks_semantic"] = None
    out["counts"]["points_today"] = None  # Q-3: unknown until live_counts computes it
    _phase_t0 = time.monotonic()
    try:
        with Path(metrics_path).open("rb") as handle:
            raw = handle.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            raise ValueError("metrics_snapshot_oversized")
        metrics = json.loads(raw)
        for table in TABLES:
            n = metrics.get("db", {}).get(table, {}).get("rowcount")
            out["counts"][table] = n if type(n) is int and n >= 0 else None
        out["counts_observed_at"] = metrics.get("ts_utc")
        out["counts_source"] = "historical_metrics_not_live_count"
        phase_records.append(_phase_record("metrics", time.monotonic() - _phase_t0, "ok"))
    except (OSError, ValueError, TypeError) as exc:
        out["errors"].append("metrics:" + type(exc).__name__)
        phase_records.append(_phase_record("metrics", time.monotonic() - _phase_t0, "error", exc))
    _phase_t0 = time.monotonic()
    if time.monotonic() >= deadline:
        # Entry guard: the collect budget is already spent, so an attempt
        # would be aborted by the progress handler on its first statement.
        # Record exactly that comparable failure (recent error, ~0s,
        # OperationalError "interrupted" -- the shape the records already
        # carry for a starved recent) without opening a connection.
        phase_records.append(_phase_record("recent", 0.0, "error",
                                           sqlite3.OperationalError("interrupted")))
        out["errors"].append("recent:OperationalError")
    else:
        recent_deadline = min(deadline, _phase_t0 + RECENT_BUDGET_S)
        conn = None
        try:
            conn = sqlite3.connect(Path(database).resolve().as_uri() + "?mode=ro", uri=True, timeout=.05)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout=%d" % _retrieve_busy_timeout_ms())
            conn.execute("PRAGMA query_only=ON")
            conn.execute("PRAGMA cache_size=%d" % _CACHE_SIZE)
            conn.set_progress_handler(lambda: int(time.monotonic() >= recent_deadline), 100)
            # LIMIT materialized before tombstone/zone filtering bounds row work.
            rows = conn.execute("SELECT * FROM (SELECT id,writer,session_id,project,turn_index,"
                "substr(user_prompt,1,80) AS up,substr(assistant_response,1,80) AS ar,status,"
                "created_at,zone,deleted_at,source_path,source_type,source_line_start,source_line_end "
                "FROM raw_turns ORDER BY id DESC LIMIT 100) WHERE COALESCE(deleted_at,'')=''").fetchall()
            out["recent_raw_turns"] = [dict(row) for row in rows]
            # A point whose raw turn is tombstoned is dead lineage: the scan route drops it
            # (rt.deleted_at), so the snapshot must not list a point that a scan would not.
            rows = conn.execute("SELECT * FROM (SELECT dp.id,dp.raw_turn_id,dp.subject,"
                "substr(dp.point,1,60) AS point,dp.confidence,dp.verify_status,dp.rag_indexed,"
                "dp.deleted_at,rt.deleted_at AS raw_deleted_at,rt.writer,rt.session_id,rt.project,"
                "rt.zone,rt.source_path,rt.source_type,rt.source_line_start,rt.source_line_end "
                "FROM distilled_points dp LEFT JOIN raw_turns rt ON rt.id=dp.raw_turn_id "
                "ORDER BY dp.id DESC LIMIT 100) WHERE COALESCE(deleted_at,'')='' "
                "AND COALESCE(raw_deleted_at,'')=''").fetchall()
            out["recent_distilled"] = [{k: row[k] for k in row.keys() if k != "raw_deleted_at"} for row in rows]
            phase_records.append(_phase_record("recent", time.monotonic() - _phase_t0, "ok"))
        except (sqlite3.Error, OSError) as exc:
            out["errors"].append("recent:" + type(exc).__name__)
            phase_records.append(_phase_record("recent", time.monotonic() - _phase_t0, "error", exc))
        except Exception as exc:
            phase_records.append(_phase_record("recent", time.monotonic() - _phase_t0, "error", exc))
            _finish_collect_record(metrics_path, phase_records, time.monotonic() - started, out["errors"],
                                   _teardown_s)
            raise
        finally:
            if conn is not None:
                _close_t0 = time.monotonic()
                try:
                    conn.close()
                finally:
                    _teardown_s += time.monotonic() - _close_t0
    live_ok = False
    _phase_t0 = time.monotonic()
    if time.monotonic() < deadline:
        lconn = None
        try:
            lconn = sqlite3.connect(Path(database).resolve().as_uri() + "?mode=ro", uri=True, timeout=.05)
            lconn.execute("PRAGMA busy_timeout=%d" % _retrieve_busy_timeout_ms())
            lconn.execute("PRAGMA query_only=ON")
            lconn.execute("PRAGMA cache_size=%d" % _CACHE_SIZE)
            lconn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
            # Interruptibility (SP-3.2, R7(i) item): WHERE id IS NOT NULL --
            # id is the INTEGER PRIMARY KEY of every TABLES member
            # (clm_lib/schema.py), so the count stays exact -- forces a
            # row-visiting scan. A bare COUNT(*) takes SQLite's OP_Count
            # fast path, which never dispatches the progress handler, so a
            # single large count could overrun the deadline unbounded
            # (records: one COUNT ran 1.6-7.3s past the 1.0s wall).
            # The Q-1 live predicate added below does not change that: a
            # COALESCE(deleted_at,'')='' filter still visits every row, so
            # the progress handler keeps its interrupt points.
            for table in TABLES:
                if time.monotonic() >= deadline:
                    raise TimeoutError("live_count_budget")
                # Q-1: one live-row meaning for every count in this module --
                # COALESCE(deleted_at,'')='' (NULL and '' are live, a timestamp
                # is soft-deleted), matching coverage/zone counts above. The
                # column guard mirrors _browse_scan's count_live: a legacy
                # schema without the column keeps the plain id scan for that
                # table instead of failing the whole phase.
                _tbl_cols = {str(r[1]) for r in lconn.execute("PRAGMA table_info(" + table + ")")}
                _live_pred = " AND COALESCE(deleted_at,'')=''" if "deleted_at" in _tbl_cols else ""
                n = lconn.execute("SELECT COUNT(*) FROM " + table + " WHERE id IS NOT NULL" + _live_pred).fetchone()[0]
                out["counts"][table] = int(n)
            # Q-3: points_today -- live points whose created_at calendar day,
            # converted UTC -> server-local by SQLite 'localtime', is today.
            # One SQL count on this same connection/budget (never a Python
            # row loop). Best-effort by design: a missed deadline or any
            # error leaves the field None (unknown) and must NOT fail or
            # annotate the live_counts phase; the FE renders None as a dash,
            # never as 0.
            if time.monotonic() < deadline:
                try:
                    _today = lconn.execute(
                        "SELECT COUNT(*) FROM distilled_points WHERE id IS NOT NULL "
                        "AND COALESCE(deleted_at,'')='' "
                        "AND date(created_at,'localtime')=date('now','localtime')").fetchone()[0]
                    out["counts"]["points_today"] = int(_today)
                except Exception:
                    out["counts"]["points_today"] = None
            live_ok = True
            out["counts_source"] = "live_count"
            out["counts_observed_at"] = datetime.now(timezone.utc).isoformat()
            phase_records.append(_phase_record("live_counts", time.monotonic() - _phase_t0, "ok"))
        except Exception as exc:
            if isinstance(exc, sqlite3.OperationalError) and "interrupt" in str(exc).lower():
                # A count interrupted mid-scan by the progress handler is
                # the same comparable failure as the between-table budget
                # raise; the records have only ever carried TimeoutError
                # for a live-counts overrun, so keep that exact surface.
                exc = TimeoutError("live_count_budget")
            out["errors"].append("live_count:" + type(exc).__name__)
            phase_records.append(_phase_record("live_counts", time.monotonic() - _phase_t0, "error", exc))
        finally:
            if lconn is not None:
                _close_t0 = time.monotonic()
                try:
                    lconn.close()
                except Exception:
                    pass
                _teardown_s += time.monotonic() - _close_t0
    else:
        phase_records.append(_phase_record("live_counts", 0.0, "skipped",
                                           message="budget_exhausted_before_live_counts"))
    out["exact_live"] = live_ok
    _phase_t0 = time.monotonic()
    if coverage_cache is not None:
        cache = coverage_cache()
        if cache is None:
            phase_records.append(_phase_record("coverage", time.monotonic() - _phase_t0, "degraded",
                                               message="coverage_cache_empty"))
            phase_records.append(_phase_record("zones", 0.0, "degraded",
                                               message="zone_cache_empty"))
        else:
            cache_age_s = time.monotonic() - cache["computed_mono"]
            out["distill_coverage"] = cache["coverage"]
            out["zones"] = cache["zones"]
            out["zones_computed"] = bool(cache.get("zones_computed", False))
            out["zones_active_count"] = cache.get("zones_active_count")
            out["zones_activity_computed"] = bool(cache.get("zones_activity_computed", False))
            out["zones_activity_window_days"] = cache.get("zones_activity_window_days", 7)
            out["zones_activity_computed_at"] = cache.get("zones_activity_computed_at")
            out["zones_activity_computed_mono"] = cache.get("zones_activity_computed_mono")
            # K-32 (Q-7, marker point b): carry the cache layer's
            # served-last-good marker into the snapshot, where read()'s
            # degraded axis reads the union of both markers.
            out["coverage_cache_stale"] = bool(cache.get("coverage_cache_stale", False))
            if cache["coverage_exc"] is not None:
                phase_records.append(_phase_record("coverage", time.monotonic() - _phase_t0, "error",
                                                   cache["coverage_exc"], cache_age_s=cache_age_s))
            elif cache["coverage_degraded_timeout"]:
                phase_records.append(_phase_record("coverage", time.monotonic() - _phase_t0, "degraded",
                                                   message="coverage_scan_timeout", cache_age_s=cache_age_s))
            else:
                phase_records.append(_phase_record("coverage", time.monotonic() - _phase_t0, "ok",
                                                   cache_age_s=cache_age_s))
            if cache["counts_status"] == "ok" and cache["zones_exc"] is None:
                phase_records.append(_phase_record("zones", 0.0, "ok", cache_age_s=cache_age_s))
            else:
                phase_records.append(_phase_record("zones", 0.0, "degraded", cache["zones_exc"],
                                                   message=None if cache["zones_exc"] is not None else cache["counts_status"],
                                                   cache_age_s=cache_age_s))
    elif any(entry["phase"] == "recent" and entry["outcome"] == "ok" for entry in phase_records):
        # Standalone call (no publisher cache): compute the block inline on
        # its own connection, as collect did before WI-1. A failed recent
        # leaves the block unattempted (its records backfill not_reached),
        # exactly as the pre-WI-1 span behaved.
        try:
            res = _coverage_zones_compute(database, deadline)
        except Exception as exc:
            phase_records.append(_phase_record("zones", time.monotonic() - _phase_t0, "error", exc))
            _finish_collect_record(metrics_path, phase_records, time.monotonic() - started, out["errors"],
                                   _teardown_s)
            raise
        _teardown_s += res["close_s"]
        out["distill_coverage"] = res["coverage"]
        out["zones"] = res["zones"]
        out["zones_computed"] = bool(res.get("zones_computed", False))
        out["zones_active_count"] = res.get("zones_active_count")
        out["zones_activity_computed"] = bool(res.get("zones_activity_computed", False))
        out["zones_activity_window_days"] = res.get("zones_activity_window_days", 7)
        out["zones_activity_computed_at"] = res.get("zones_activity_computed_at")
        out["zones_activity_computed_mono"] = res.get("zones_activity_computed_mono")
        if res["connect_exc"] is not None or res["names_exc"] is not None:
            _exc = res["connect_exc"] if res["connect_exc"] is not None else res["names_exc"]
            out["errors"].append("recent:" + type(_exc).__name__)
            phase_records.append(_phase_record("zones", res["durations"]["names"], "error", _exc))
        else:
            if res["coverage_degraded_timeout"]:
                phase_records.append(_phase_record("coverage", res["durations"]["coverage"], "degraded",
                                                   message="coverage_scan_timeout"))
            elif res["coverage_exc"] is not None:
                phase_records.append(_phase_record("coverage", res["durations"]["coverage"], "error",
                                                   res["coverage_exc"]))
            else:
                phase_records.append(_phase_record("coverage", res["durations"]["coverage"], "ok"))
            if res["counts_status"] == "ok" and res["zones_exc"] is None:
                phase_records.append(_phase_record("zones", res["durations"]["names"] + res["durations"]["zones"], "ok"))
            else:
                phase_records.append(_phase_record("zones", res["durations"]["names"] + res["durations"]["zones"],
                                                   "degraded", res["zones_exc"],
                                                   message=None if res["zones_exc"] is not None else res["counts_status"]))
    out["duration_s"] = time.monotonic() - started
    _finish_collect_record(metrics_path, phase_records, out["duration_s"], out["errors"], _teardown_s)
    if len(json.dumps(out).encode()) > MAX_BYTES:
        raise ValueError("dashboard_snapshot_oversized")
    return out


class Publisher:
    def __init__(self, database, metrics_path, interval=60):
        self.database = Path(database)
        self.metrics_path = Path(metrics_path)
        self.interval = interval
        self._snapshot: dict[str, Any] | None = None
        self._started = False
        self._start_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = None
        self._last_good: dict[str, Any] | None = None
        self._refresh_lock = threading.Lock()
        self._refresh_dirty = False
        self._coverage_cache = None
        self._coverage_lock = threading.Lock()
        self._coverage_last_error = None
        # K-32 (Q-7, marker point b): True while the coverage/zones cache
        # is being served past a failed refresh (stale-while-revalidate).
        self._coverage_cache_stale = False

    def refresh(self):
        # Dirty-flag protocol (fix 3): the flag is set BEFORE the lock is
        # attempted, cleared at the top of each holder iteration, and
        # re-checked once after release — no trigger wakeup is lost.
        self._refresh_dirty = True
        if not self._refresh_lock.acquire(blocking=False):
            current = self._snapshot
            if current is None:
                return None
            return {key: val for key, val in current.items() if key != "_published_mono"}
        pending = None
        result = None
        try:
            while True:
                self._refresh_dirty = False
                started_mono = time.monotonic()
                try:
                    # Pass the coverage cache only when the collect in
                    # place accepts it: tests substitute collect with
                    # two-positional stubs, which must keep being called
                    # exactly as before WI-1.
                    try:
                        _cparams = inspect.signature(collect).parameters
                        _pass_cache = ("coverage_cache" in _cparams or any(
                            p.kind == inspect.Parameter.VAR_KEYWORD for p in _cparams.values()))
                    except (TypeError, ValueError):
                        _pass_cache = False
                    if _pass_cache:
                        value = collect(self.database, self.metrics_path, coverage_cache=self._coverage_cache_read)
                    else:
                        value = collect(self.database, self.metrics_path)
                    value = self._merge_last_good(value)
                except Exception as exc:
                    # The iteration ends with the previous snapshot retained;
                    # the failure is re-raised after the release + re-check
                    # routing below, so it is swallowed exactly where it is
                    # swallowed today (_run / the async trigger wrapper).
                    pending = exc
                    break
                # Publish data and its clock together; readers cannot combine generations.
                self._snapshot = dict(value, _published_mono=started_mono)
                self._last_good = value
                result = value
                if not self._refresh_dirty:
                    break
        finally:
            self._refresh_lock.release()
        if self._refresh_dirty:
            refreshed = self.refresh()
            if pending is None:
                result = refreshed
        if pending is not None:
            raise pending
        return result

    def request_refresh_async(self):
        """Best-effort off-request refresh trigger (fixes 3+4): a daemon
        thread runs refresh(); failures keep the last-good snapshot, exactly
        as the periodic _run treats them, so a trigger can never raise into
        a mutation handler."""
        def _trigger():
            try:
                self.refresh()
            except Exception:
                pass

        threading.Thread(target=_trigger, name="dashboard-publisher-trigger",
                         daemon=True).start()

    def _merge_last_good(self, value):
        """Phase-level last-good merge (fix 2), keyed on collect()'s real
        failure signals. The new generation's errors[] is published
        unchanged; only the failed phases are replaced by last-good values."""
        last = self._last_good
        if last is None:
            return value
        errors = value.get("errors") or []
        filled = False
        if any(str(entry).startswith("recent:") for entry in errors):
            # Q-4/K-12: zones_computed moves AS A PAIR with zones -- the
            # merged snapshot's marker is the marker of the generation
            # its zones actually came from (last-good), never the
            # current generation's marker for a list it did not keep.
            for key in ("zones", "zones_computed", "zones_active_count", "zones_activity_computed", "zones_activity_window_days", "zones_activity_computed_at", "zones_activity_computed_mono", "recent_raw_turns", "recent_distilled"):
                if key in last:
                    value[key] = last[key]
                    filled = True
        new_coverage = value.get("distill_coverage") or {}
        last_coverage = last.get("distill_coverage") or {}
        if new_coverage.get("status") == "unknown" and last_coverage.get("status") == "ok":
            value["distill_coverage"] = last_coverage
            filled = True
        counts = value.get("counts") or {}
        last_counts = last.get("counts") or {}
        if counts and all(item is None for item in counts.values()) \
                and any(item is not None for item in last_counts.values()):
            # The counts block moves as one unit; old numbers keep their
            # ORIGINAL observed_at/source — never re-stamped fresh.
            for key in ("counts", "counts_observed_at", "counts_source", "exact_live"):
                if key in last:
                    value[key] = last[key]
                    filled = True
        # K-32 (Q-7, marker point a): when any section above was filled
        # from last-good, this generation serves last-good values because
        # its own refresh failed -- stamp that fact on the dict this
        # function RETURNS, in every branch. The oversized fallback below
        # returns dict(last), a different dict than the one the
        # replacements above mutated, so the fallback is stamped
        # explicitly (it serves last-good wholesale by construction);
        # stamping only the mutated dict would lose the mark exactly in
        # the branch where no other degraded condition can see the fill
        # (the fallback snapshot has a fresh publish age and every
        # section present). read()'s degraded axis reads this stamp.
        if filled:
            value["served_last_good"] = True
        if len(json.dumps(value).encode()) > MAX_BYTES:
            fallback = dict(last)
            fallback["errors"] = list(errors)
            fallback["served_last_good"] = True
            return fallback
        return value

    def start(self):
        with self._start_lock:
            if self._started:
                return
            self._started = True
            self._thread = threading.Thread(target=self._run, name="dashboard-publisher", daemon=True)
            self._thread.start()

    def _coverage_cache_read(self):
        """Zero-arg cache view handed to collect() (SP-3.2 WI-1): the side
        computation's latest result dict, or None before the first fill.
        The dict is replaced wholesale per fill and never mutated in
        place, so readers can hold it without a lock. While the cache is
        being served past a failed refresh (stale-while-revalidate), the
        view is a copy carrying "coverage_cache_stale": True (K-32,
        marker point b) -- the stored cache dict itself stays unmarked,
        so a later successful refresh needs no un-marking."""
        cache = self._coverage_cache
        if cache is None or not self._coverage_cache_stale:
            return cache
        marked = dict(cache)
        marked["coverage_cache_stale"] = True
        return marked

    def _refresh_coverage_cache(self):
        """TTL side computation (SP-3.2 WI-1): recompute the coverage +
        zone-counts block off the collect clock, at most once per
        COVERAGE_CACHE_TTL_S, single-flight. Invoked from _run's body
        after refresh() returns -- never inside refresh()/collect() -- so
        a slow computation delays only the loop's next cycle, never a
        collect. A failed attempt keeps the previous cache
        (stale-while-revalidate) and is remembered on _coverage_last_error."""
        cache = self._coverage_cache
        if cache is not None and time.monotonic() - cache["computed_mono"] < COVERAGE_CACHE_TTL_S:
            return
        if not self._coverage_lock.acquire(blocking=False):
            return
        try:
            cache = self._coverage_cache
            if cache is not None and time.monotonic() - cache["computed_mono"] < COVERAGE_CACHE_TTL_S:
                return
            try:
                res = _coverage_zones_compute(self.database)
                if res["connect_exc"] is not None or res["names_exc"] is not None:
                    # The block never started: a non-result must not pose as
                    # a fresh cache fill -- keep the previous cache.
                    self._coverage_last_error = (res["connect_exc"]
                                                 if res["connect_exc"] is not None else res["names_exc"])
                    if self._coverage_cache is not None:
                        # K-32 (Q-7, marker point b): the previous cache
                        # keeps being SERVED after this failed refresh
                        # (stale-while-revalidate). Mark that fact so it
                        # can travel through collect() into the snapshot
                        # and the degraded axis can see it -- the failure
                        # itself is recorded only here and in the collect
                        # phase records, never in the snapshot's errors[].
                        self._coverage_cache_stale = True
                else:
                    self._coverage_cache = res
                    self._coverage_last_error = None
                    self._coverage_cache_stale = False
            except Exception as exc:
                self._coverage_last_error = exc
                if self._coverage_cache is not None:
                    self._coverage_cache_stale = True
        finally:
            self._coverage_lock.release()

    def _run(self):
        while not self._stop.is_set():
            try:
                self.refresh()
            except Exception:
                pass  # retain last-known timestamp; readers mark it stale
            try:
                self._refresh_coverage_cache()
            except Exception:
                pass  # a failed side computation keeps the previous cache
            self._stop.wait(self.interval)

    def close(self):
        self._stop.set()
        if self._thread:
            self._thread.join(2)

    def read(self, kind, body=None):
        value = self._snapshot
        data = copy.deepcopy(value) if value is not None else {}
        started_mono = data.pop("_published_mono", None)
        age = max(0., time.monotonic() - started_mono) if started_mono is not None else None
        observed = data.get("counts_observed_at")
        counts_age = stamp_age_seconds(observed)
        # K-32 (Q-7): partial/degraded are TWO INDEPENDENT axes computed
        # from real snapshot state -- never constants.
        #   partial: the snapshot is missing a part -- there is no
        #     snapshot yet, or some counts section (the counts block, the
        #     coverage block, the recent lists) has neither a fresh value
        #     nor a last-good fill. Errors alone do NOT make a snapshot
        #     partial: the last-good merge fills the failed sections.
        #   degraded: the snapshot's quality is reduced -- it is stale
        #     (older than 2*interval, the same bound snapshot.stale
        #     reports), or the latest collect recorded errors, or
        #     last-good values are being served because the refresh
        #     failed. That third condition is read from the UNION of the
        #     two explicit markers, never inferred from errors: the
        #     merge stamp _merge_last_good puts on the dict it returns
        #     ("served_last_good"), and the coverage/zones cache's
        #     stale-while-revalidate marker collect() carries into the
        #     snapshot ("coverage_cache_stale").
        counts_now = data.get("counts") or {}
        counts_present = bool(counts_now) and any(
            item is not None for item in counts_now.values())
        coverage_now = data.get("distill_coverage")
        coverage_present = isinstance(coverage_now, dict) \
            and coverage_now.get("status") == "ok"
        recent_present = bool(data.get("recent_raw_turns")) \
            or bool(data.get("recent_distilled"))
        if value is None:
            partial = True
        else:
            partial = not (counts_present and coverage_present
                           and recent_present)
        stale = age is None or age > self.interval * 2
        errors = data.get("errors") or []
        served_last_good = bool(data.get("served_last_good", False)) \
            or bool(data.get("coverage_cache_stale", False))
        degraded = bool(stale or errors or served_last_good)
        result = {"ok": True, "result": kind, "read_only": True, "partial": partial,
                  "degraded": degraded, "counts_live": bool(data.get("exact_live", False)),
                  "snapshot": {"source": data.get("counts_source", "unknown"),
                  "age_s": age, "stale": stale,
                  "counts_age_s": counts_age, "counts_observed_at": observed,
                  "exact_live": bool(data.get("exact_live", False))},
                  "errors": errors}
        counts = data.get("counts", {key: None for key in (*TABLES, "vector_chunks_semantic", "points_today")})
        if kind == "browse":
            try:
                limit = max(1, min(100, int((body or {}).get("limit", 20))))
            except (ValueError, TypeError):
                limit = 20
            zone = str((body or {}).get("zone") or "").upper()
            raws = [r for r in data.get("recent_raw_turns", []) if not zone or str(r.get("zone", "")).upper() == zone]
            # Missing zone lineage cannot truthfully satisfy a filtered point list.
            distilled = [] if zone else data.get("recent_distilled", [])[:limit]
            result.update(counts=counts, writers=data.get("writers", []), recent_raw_turns=raws[:limit],
                          recent_distilled=distilled, recent_window=100, filtered_partial=bool(zone))
        elif kind == "zone_list":
            act = _zones_activity_view(data)
            result["zones"] = act["zones"]
            # Q-4/K-12: the zones marker of THIS snapshot (False/absent
            # = not computed yet -- the FE renders unknown, never 0).
            result["zones_computed"] = bool(data.get("zones_computed", False))
            # PkgC-c: the activity block of THIS snapshot, age-checked at
            # serve time (A1/A8/A11a) -- mono is internal, never emitted.
            result["zones_active_count"] = act["zones_active_count"]
            result["zones_activity_computed"] = act["zones_activity_computed"]
            result["zones_activity_window_days"] = act["zones_activity_window_days"]
            result["zones_activity_computed_at"] = act["zones_activity_computed_at"]
        elif kind == "maintenance_diagnostics":
            status = "snapshot" if value is not None and not data.get("errors") else "degraded"
            result.update(status=status, counts=counts, zones=_zones_activity_view(data)["zones"],
                          zones_computed=bool(data.get("zones_computed", False)), coverage={},
                          query_only=True, integrity_check=["skipped_request_budget"],
                          foreign_key_violations={"count": None, "sample": []},
                          reason="bounded_publisher_snapshot_no_request_scan")
        else:
            raise ValueError("unknown dashboard route")
        return result


_PUBLISHERS = {}
_PUBLISHERS_LOCK = threading.Lock()


def get_publisher(home, database):
    key = str(Path(database).resolve())
    with _PUBLISHERS_LOCK:
        publisher = _PUBLISHERS.get(key)
        if publisher is None:
            publisher = Publisher(database, Path(home) / "metrics/metrics.json")
            _PUBLISHERS[key] = publisher
            publisher.start()
        return publisher