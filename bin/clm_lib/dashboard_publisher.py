"""Bounded off-request dashboard publisher and immutable memory-only request view."""
from __future__ import annotations

import copy
import json
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from clm_lib.observability import stamp_age_seconds

MAX_BYTES = 1048576
TABLES = ("raw_turns", "distilled_points", "rag_chunks", "vector_chunks")


def _empty_distill_coverage(reason, computed_at=None):
    return {"total_raw": None, "distilled": None, "pct": None, "by_zone": {},
            "computed_at": computed_at, "status": "unknown",
            "reason": reason, "exact_live": False}


def collect(database, metrics_path, budget=1.0):
    """Off-request, one budget for every phase: live counts, indexed recent rows,
    lineage coverage, then per-zone counts. A request only ever reads the result."""
    started = time.monotonic()
    deadline = started + budget
    out = {"counts": {key: None for key in TABLES}, "writers": [], "zones": [],
           "recent_raw_turns": [], "recent_distilled": [], "errors": [],
           "counts_source": "unknown", "counts_observed_at": None,
           "database": str(Path(database).resolve()), "published_at": time.time(),
           "distill_coverage": _empty_distill_coverage("covered_raw_count_unavailable")}
    out["counts"]["vector_chunks_semantic"] = None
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
    except (OSError, ValueError, TypeError) as exc:
        out["errors"].append("metrics:" + type(exc).__name__)
    live_ok = False
    if time.monotonic() < deadline:
        lconn = None
        try:
            lconn = sqlite3.connect(Path(database).resolve().as_uri() + "?mode=ro", uri=True, timeout=.05)
            lconn.execute("PRAGMA query_only=ON")
            lconn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
            for table in TABLES:
                if time.monotonic() >= deadline:
                    raise TimeoutError("live_count_budget")
                n = lconn.execute("SELECT COUNT(*) FROM " + table).fetchone()[0]
                out["counts"][table] = int(n)
            live_ok = True
            out["counts_source"] = "live_count"
            out["counts_observed_at"] = datetime.now(timezone.utc).isoformat()
        except Exception as exc:
            out["errors"].append("live_count:" + type(exc).__name__)
        finally:
            if lconn is not None:
                try:
                    lconn.close()
                except Exception:
                    pass
    out["exact_live"] = live_ok
    conn = None
    try:
        conn = sqlite3.connect(Path(database).resolve().as_uri() + "?mode=ro", uri=True, timeout=.05)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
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
        rows = conn.execute("SELECT name FROM zones ORDER BY name LIMIT 100").fetchall()
        names = {str(row[0]) for row in rows}
        try:
            if time.monotonic() >= deadline:
                out["distill_coverage"] = _empty_distill_coverage("coverage_scan_timeout")
            else:
                raw_ids = {row[0] for row in conn.execute(
                    "SELECT id FROM raw_turns WHERE COALESCE(deleted_at,'')=''")}
                point_raws = {row[0] for row in conn.execute(
                    "SELECT DISTINCT raw_turn_id FROM distilled_points "
                    "WHERE COALESCE(deleted_at,'')='' AND raw_turn_id IS NOT NULL")}
                live = raw_ids
                covered = live & point_raws
                total = len(live)
                distilled = len(covered)
                out["distill_coverage"] = {
                    "total_raw": total, "distilled": distilled,
                    "pct": (round(100.0 * distilled / total, 2) if total else 0.0),
                    "by_zone": {},
                    "computed_at": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "status": "ok",
                    "reason": "distinct_live_raw_lineage" if total else "no_live_raw",
                    "exact_live": False,
                }
        except sqlite3.Error as exc:
            msg = str(exc).lower()
            reason = "coverage_scan_timeout" if "interrupt" in msg else "coverage_scan_error"
            out["distill_coverage"] = _empty_distill_coverage(reason)
        # Per-zone raw counts for the Zones page. They run after coverage, so a short
        # budget costs these counts, never the distill metric.
        zone_counts, subzones, counts_status = {}, {}, "ok"
        try:
            if time.monotonic() >= deadline:
                raise TimeoutError("zone_counts_budget")
            for zone, total, alive in conn.execute(
                    "SELECT zone, COUNT(*), SUM(CASE WHEN COALESCE(deleted_at,'')='' THEN 1 ELSE 0 END) "
                    "FROM raw_turns GROUP BY zone"):
                zone_counts[str(zone or "unknown")] = (int(total or 0), int(alive or 0))
        except (sqlite3.Error, TimeoutError) as exc:
            zone_counts = {}
            counts_status = ("unknown_budget" if isinstance(exc, TimeoutError)
                             or "interrupt" in str(exc).lower() else "unknown_error")
        if counts_status == "ok":
            try:
                for zone, sub in conn.execute(
                        "SELECT zone, subzone FROM zone_index WHERE COALESCE(subzone,'')!='' "
                        "GROUP BY zone, subzone LIMIT 1000"):
                    subzones.setdefault(str(zone), []).append(str(sub))
            except sqlite3.Error:
                subzones = {}  # subzone tags are optional; the counts stand without them
        known = counts_status == "ok"
        out["zones"] = [{"name": name,
                         "raw_turns_alive": zone_counts.get(name, (0, 0))[1] if known else None,
                         "raw_turns_total": zone_counts.get(name, (0, 0))[0] if known else None,
                         "description": "", "subzones": subzones.get(name, []), "auto_update": False,
                         "counts_status": counts_status} for name in sorted(names)[:100]]
    except (sqlite3.Error, OSError) as exc:
        out["errors"].append("recent:" + type(exc).__name__)
    finally:
        if conn is not None:
            conn.close()
    out["duration_s"] = time.monotonic() - started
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
        if any(str(entry).startswith("recent:") for entry in errors):
            for key in ("zones", "recent_raw_turns", "recent_distilled"):
                if key in last:
                    value[key] = last[key]
        new_coverage = value.get("distill_coverage") or {}
        last_coverage = last.get("distill_coverage") or {}
        if new_coverage.get("status") == "unknown" and last_coverage.get("status") == "ok":
            value["distill_coverage"] = last_coverage
        counts = value.get("counts") or {}
        last_counts = last.get("counts") or {}
        if counts and all(item is None for item in counts.values()) \
                and any(item is not None for item in last_counts.values()):
            # The counts block moves as one unit; old numbers keep their
            # ORIGINAL observed_at/source — never re-stamped fresh.
            for key in ("counts", "counts_observed_at", "counts_source", "exact_live"):
                if key in last:
                    value[key] = last[key]
        if len(json.dumps(value).encode()) > MAX_BYTES:
            fallback = dict(last)
            fallback["errors"] = list(errors)
            return fallback
        return value

    def start(self):
        with self._start_lock:
            if self._started:
                return
            self._started = True
            self._thread = threading.Thread(target=self._run, name="dashboard-publisher", daemon=True)
            self._thread.start()

    def _run(self):
        while not self._stop.is_set():
            try:
                self.refresh()
            except Exception:
                pass  # retain last-known timestamp; readers mark it stale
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
        result = {"ok": True, "result": kind, "read_only": True, "partial": True,
                  "degraded": True, "counts_live": bool(data.get("exact_live", False)),
                  "snapshot": {"source": data.get("counts_source", "unknown"),
                  "age_s": age, "stale": age is None or age > self.interval * 2,
                  "counts_age_s": counts_age, "counts_observed_at": observed,
                  "exact_live": bool(data.get("exact_live", False))},
                  "errors": data.get("errors", [])}
        counts = data.get("counts", {key: None for key in (*TABLES, "vector_chunks_semantic")})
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
            result["zones"] = data.get("zones", [])
        elif kind == "maintenance_diagnostics":
            status = "snapshot" if value is not None and not data.get("errors") else "degraded"
            result.update(status=status, counts=counts, zones=data.get("zones", []), coverage={},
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