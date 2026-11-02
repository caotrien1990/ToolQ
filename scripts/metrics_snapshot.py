# -*- coding: utf-8 -*-
"""metrics_snapshot.py — Phase 0 Task 0.1

Exports metrics.json conforming to PLAN.md V18 schema (round-12).
Collects: db rowcounts, coverage, quality, latency, lock, orphan,
context, admission, runtime, watchdog, backend_provenance, disk_context,
cleanliness.

Usage:
    python scripts/metrics_snapshot.py [--out metrics.json] [--samples N]
                                       [--latency-timeout S] [--db PATH]
"""

import argparse
import json
import math
import os
import time
import uuid
import sqlite3
import subprocess
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------
TOOLQ_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = Path(os.environ.get("CLAUDE_MEM_HOME") or TOOLQ_ROOT)
DEFAULT_DB = str(DATA_ROOT / "librarian.db")
DEFAULT_OUT = str(DATA_ROOT / "metrics" / "metrics.json")
DEFAULT_LATENCY_TIMEOUT = 240  # seconds per endpoint probe
DEFAULT_SAMPLES = 1  # number of latency samples per endpoint
LEDGER_DIR = DATA_ROOT / "qsleep" / "ledger"
LOCAL_QWEN_URL = "http://127.0.0.1:8088/v1/chat/completions"
LOCAL_BGE_URL = "http://127.0.0.1:8089"
LIBRARIAN_URL = "http://127.0.0.1:8082"

# Tables to snapshot rowcount + watermark
TABLES = [
    "raw_turns",
    "distilled_points",
    "rag_chunks",
    "rag_chunks_fts",
    "rag_chunks_sparse",
    "vector_chunks",
    "vector_chunks_semantic",
    "memory_quality_scores",
    "guardrail_candidates",
    "toolq_settings",
    "d3_meta_ledger",
    "ingest_jobs",
]

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _now_iso():
    return datetime.now(timezone.utc).isoformat()


def _safe_json(path):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return None


def _git_dirty_count(repo_root):
    try:
        out = subprocess.check_output(
            ["git", "status", "--porcelain"],
            cwd=str(repo_root), text=True, timeout=10
        )
        lines = [l for l in out.strip().splitlines() if l.strip()]
        return len(lines)
    except Exception:
        return None


def _count_pattern_files(directory, pattern):
    try:
        return sum(1 for _ in Path(directory).rglob(pattern))
    except Exception:
        return None


def _dir_size_bytes(directory):
    try:
        return sum(f.stat().st_size for f in Path(directory).rglob("*") if f.is_file())
    except Exception:
        return None


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------

def _connect(db_path):
    # Snapshot never creates or writes a database; its lock-wait policy is 60s.
    conn = sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True, timeout=60.0)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=60000")
        conn.execute("PRAGMA query_only=ON")
        return conn
    except Exception:
        conn.close()
        raise


def _table_rowcount(conn, table):
    try:
        if table == "rag_chunks_fts":
            # Internal FTS stores one docsize row per document. Counting the
            # virtual table reads text pages; docsize counts the same documents
            # without scanning their contents. External/contentless/columnsize=0
            # tables must keep their original COUNT semantics.
            shadows = {row[0] for row in conn.execute(
                "SELECT name FROM pragma_table_list WHERE schema='main' "
                "AND type='shadow' AND name IN (?,?)",
                (table + "_content", table + "_docsize"))}
            if shadows == {table + "_content", table + "_docsize"}:
                return conn.execute("SELECT COUNT(*) FROM rag_chunks_fts_docsize").fetchone()[0]
        r = conn.execute(f"SELECT COUNT(*) FROM [{table}]").fetchone()
        return r[0] if r else None
    except Exception:
        return None


def _table_watermark(conn, table):
    """Return max(id) or max(rowid) as the watermark."""
    try:
        r = conn.execute(f"SELECT MAX(id) FROM [{table}]").fetchone()
        if r and r[0] is not None:
            return r[0]
    except Exception:
        pass
    try:
        r = conn.execute(f"SELECT MAX(rowid) FROM [{table}]").fetchone()
        return r[0] if r else None
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Collectors
# ---------------------------------------------------------------------------

def collect_db(conn):
    """Rowcount + watermark per table."""
    db = {}
    for t in TABLES:
        db[t] = {
            "rowcount": _table_rowcount(conn, t),
            "watermark": _table_watermark(conn, t),
        }
    return db


def collect_coverage(conn):
    """Unknown counts remain null; never turn a failed query into zero coverage."""
    def count(sql):
        try:
            return int(conn.execute(sql).fetchone()[0])
        except sqlite3.Error:
            return None
    def pct(n, total):
        return round(n / total * 100, 2) if n is not None and total is not None and total > 0 else None
    total_chunks = count("SELECT COUNT(*) FROM rag_chunks")
    # Materialize only IDs: rowid-ordered joins otherwise scan large text pages
    # despite needing no payload columns. INTERSECT keeps duplicate/orphan semantics.
    vector_count = count("WITH chunks AS MATERIALIZED (SELECT id FROM rag_chunks) "
                         "SELECT COUNT(*) FROM (SELECT chunk_id FROM vector_chunks_semantic "
                         "INTERSECT SELECT id FROM chunks)")
    vector_source = "vector_chunks_semantic"
    degraded = []
    if vector_count is None:
        vector_count = count("WITH chunks AS MATERIALIZED (SELECT id FROM rag_chunks) "
                             "SELECT COUNT(*) FROM (SELECT chunk_id FROM vector_chunks "
                             "INTERSECT SELECT id FROM chunks)")
        vector_source = "vector_chunks" if vector_count is not None else None
        degraded.append("semantic_vector_coverage_unavailable")
    total_points = count("SELECT COUNT(*) FROM distilled_points")
    verified = count("SELECT COUNT(*) FROM distilled_points WHERE verify_status IS NOT NULL AND verify_status NOT IN ('','pending')")
    return {"vector_pct": pct(vector_count, total_chunks), "verify_pct": pct(verified, total_points),
            "_total_chunks": total_chunks, "_vector_chunks": vector_count,
            "_total_points": total_points, "_verified_points": verified,
            "vector_source": vector_source, "degraded": degraded}

def collect_quality(conn):
    """Scheduled-only measurements; metadata coverage is not language/encoding correctness."""
    def measure(table, field, predicate, definition):
        unknown = {"numerator": None, "denominator": None, "ratio": None,
                   "status": "unknown", "population": table, "definition": definition}
        try:
            columns = {row[1] for row in conn.execute("PRAGMA table_info(" + table + ")")}
            if field not in columns:
                return unknown
            live = " WHERE COALESCE(deleted_at,'')=''" if "deleted_at" in columns else ""
            row = conn.execute("SELECT SUM(CASE WHEN " + predicate +
                               " THEN 1 ELSE 0 END), COUNT(*) FROM " + table + live).fetchone()
            n, d = row[0], row[1]
            return dict(unknown, numerator=n, denominator=d, ratio=n / d if d else None,
                        status="measured" if d else "unknown")
        except sqlite3.Error:
            return unknown

    suspect_metric = measure("distilled_points", "verify_status", "verify_status='suspect'",
                             "suspect verify_status among live points; not faithfulness")
    metadata_metrics = {
        key: measure("raw_turns", key,
                     "lower(trim(COALESCE(" + key + ",''))) NOT IN ('','unknown','und','none')",
                     "known " + key + " metadata among live raw turns; not correctness")
        for key in ("encoding", "language")
    }
    try:
        r = conn.execute(
            "SELECT MIN(created_at) FROM distilled_points WHERE verify_status IS NULL "
            "OR verify_status = '' OR verify_status = 'pending'"
        ).fetchone()
        if r and r[0]:
            oldest = datetime.fromisoformat(r[0].replace("Z", "+00:00"))
            backlog_age_days = (datetime.now(timezone.utc) - oldest).total_seconds() / 86400
        else:
            backlog_age_days = 0.0
    except Exception:
        backlog_age_days = None

    return {
        "suspect_ratio": suspect_metric,
        **metadata_metrics,
        "backlog_age_days": round(backlog_age_days, 2) if backlog_age_days is not None else None,
    }


def collect_dimensions(conn):
    """Scheduled snapshot only: bounded output, schema-aware, no UI SQL."""
    result = {"zones": [], "source_breakdown": [], "contamination": {
        "unknown_source": None, "orphan_total": None}, "degraded": []}
    for key, sql in (
        ("zones", "SELECT zone, COUNT(*) FROM zone_index WHERE raw_turn_id IN "
         "(SELECT id FROM raw_turns WHERE COALESCE(deleted_at,'')='') GROUP BY zone ORDER BY zone LIMIT 101"),
        ("source_breakdown", "WITH live AS MATERIALIZED "
         "(SELECT id FROM raw_turns WHERE COALESCE(deleted_at,'')=''), "
         "sources AS MATERIALIZED (SELECT id,writer FROM raw_turns) "
         "SELECT writer, COUNT(*) FROM sources JOIN live USING(id) GROUP BY writer ORDER BY writer LIMIT 101"),
    ):
        try:
            rows = conn.execute(sql).fetchall()
            label = "zone" if key == "zones" else "source"
            result[key] = [{label: row[0], "raw_turns": row[1]} for row in rows[:100]]
            if len(rows) > 100:
                result["degraded"].append(key + "_truncated")
        except sqlite3.Error:
            result["degraded"].append(key + "_schema_unavailable")
    try:
        result["contamination"]["unknown_source"] = conn.execute(
            "SELECT COUNT(*) FROM raw_turns WHERE COALESCE(deleted_at,'')='' "
            "AND trim(COALESCE(source_path,''))='' "
            "AND lower(trim(COALESCE(source_type,''))) IN ('','unknown')").fetchone()[0]
    except sqlite3.Error:
        result["degraded"].append("unknown_source_schema_unavailable")
    # Distinct orphan entities cannot be obtained by adding overlapping join counts.
    result["degraded"].append("orphan_total_not_measured")
    return result


def collect_orphans(conn):
    """Orphan counts: point→raw, chunk→point, chunk→raw, vector→chunk."""
    orphans = {}
    try:
        orphans["point_to_raw"] = conn.execute(
            "WITH parents AS MATERIALIZED (SELECT id FROM raw_turns) "
            "SELECT COUNT(*) FROM distilled_points dp "
            "LEFT JOIN parents rt ON rt.id = dp.raw_turn_id "
            "WHERE dp.raw_turn_id IS NOT NULL AND rt.id IS NULL"
        ).fetchone()[0]
    except Exception:
        orphans["point_to_raw"] = None

    try:
        orphans["chunk_to_point"] = conn.execute(
            "WITH parents AS MATERIALIZED (SELECT id FROM distilled_points) "
            "SELECT COUNT(*) FROM rag_chunks rc "
            "LEFT JOIN parents dp ON dp.id = rc.point_id "
            "WHERE rc.point_id IS NOT NULL AND dp.id IS NULL"
        ).fetchone()[0]
    except Exception:
        orphans["chunk_to_point"] = None

    try:
        orphans["chunk_to_raw"] = conn.execute(
            "WITH parents AS MATERIALIZED (SELECT id FROM raw_turns) "
            "SELECT COUNT(*) FROM rag_chunks rc "
            "LEFT JOIN parents rt ON rt.id = rc.raw_turn_id "
            "WHERE rc.raw_turn_id IS NOT NULL AND rt.id IS NULL"
        ).fetchone()[0]
    except Exception:
        orphans["chunk_to_raw"] = None

    try:
        orphans["vector_to_chunk"] = conn.execute(
            "WITH parents AS MATERIALIZED (SELECT id FROM rag_chunks) "
            "SELECT COUNT(*) FROM vector_chunks_semantic vc "
            "LEFT JOIN parents rc ON rc.id = vc.chunk_id "
            "WHERE vc.chunk_id IS NOT NULL AND rc.id IS NULL"
        ).fetchone()[0]
    except Exception:
        orphans["vector_to_chunk"] = None

    return orphans


def collect_review(conn):
    """Review queue outcomes, in the maintenance_diagnostics shape.

    A missing table or a failed count stays absent ({}), never a fake zero:
    observability maps a missing review block to unknown, not to 0 applied.
    """
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(review_queue)")}
        if "status" not in columns:
            return {}
        counts = {str(row[0]): int(row[1]) for row in conn.execute(
            "SELECT status,COUNT(*) FROM review_queue GROUP BY status")}
    except sqlite3.Error:
        return {}
    return {"counts": counts,
            "accepted_only": {"status": "applied", "count": counts.get("applied", 0)}}


def collect_context(conn=None):
    """Read actual epochs. A MAX(id) watermark cannot represent updates/deletes."""
    state = _safe_json(LEDGER_DIR / "qnight_state.json") or {}
    result = {"corpus_epoch": None, "vector_index_epoch": None,
              "source_weight_snapshot": None, "retrieval_policy_version": None,
              "stage": state.get("phase"), "epoch_source": "meta_kv"}
    if conn is not None:
        for key in ("corpus_epoch", "vector_index_epoch"):
            try:
                row = conn.execute("SELECT v FROM meta_kv WHERE k=?", (key,)).fetchone()
                value = int(row[0]) if row is not None else None
                result[key] = value if value is not None and value >= 0 else None
            except (sqlite3.Error, TypeError, ValueError):
                pass
    return result

def collect_lock(samples=None, instrumented_writers=None):
    """Use explicit lock acquisition samples only; transaction duration is separate."""
    writers = set(instrumented_writers or ())
    waits, transactions = [], []
    rejected = 0
    observed = set()
    for sample in samples or ():
        if not isinstance(sample, dict) or sample.get("writer") not in writers or sample.get("event") != "writer_lock":
            rejected += 1
            continue
        wait = sample.get("lock_wait_ms")
        duration = sample.get("transaction_duration_ms")
        if isinstance(wait, bool) or not isinstance(wait, (int, float)) or not math.isfinite(wait) or wait < 0:
            rejected += 1
            continue
        waits.append(float(wait))
        observed.add(sample["writer"])
        if isinstance(duration, (int, float)) and not isinstance(duration, bool) and math.isfinite(duration) and duration >= 0:
            transactions.append(float(duration))
    def summary(values):
        values = sorted(values)
        def percentile(q):
            if not values:
                return None
            k = (len(values) - 1) * q
            lo, hi = math.floor(k), math.ceil(k)
            return values[lo] + (values[hi] - values[lo]) * (k - lo)
        return {"samples_count": len(values), "p95_ms": percentile(.95),
                "p99_ms": percentile(.99), "max_ms": max(values) if values else None}
    return {"method": "instrumented_writer_lock", **summary(waits),
            "transaction_duration": summary(transactions), "rejected_samples": rejected,
            "coverage": {"instrumented_writers": sorted(writers), "observed_writers": sorted(observed),
                         "scope": "instrumented_writers_only", "status": "measured" if waits else "unknown"}}

def collect_admission():
    """No process instrumentation supplied; missing measurements are unknown."""
    return {"queue_depth": None, "queue_wait_ms": {"p50": None, "p95": None},
            "active_generations": None, "rejected_count": None, "timeout_in_queue_count": None}

def collect_runtime():
    """Per-endpoint HTTP status + readiness."""
    import urllib.request
    import urllib.error

    endpoints = {
        "librarian_8082": f"{LIBRARIAN_URL}/health",
        "qwen_8088": "http://127.0.0.1:8088/health",
        "bge_8089": f"{LOCAL_BGE_URL}/health",
    }
    runtime = {}
    for name, url in endpoints.items():
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=5) as resp:
                body = json.loads(resp.read(65537))
                body_ok = isinstance(body, dict) and body.get("ok") is True
                runtime[name] = {
                    "http_status": resp.status,
                    "body_ok": body_ok,
                    "readiness": "ready" if body_ok else "unknown",
                    "runtime_source_sha256": body.get("runtime_source_sha256") if isinstance(body, dict) else None,
                    "source_sha256_disk": body.get("source_sha256") if isinstance(body, dict) else None,
                    "pid": None,
                    "owner": None,
                    "last_success_ts": _now_iso() if body_ok else None,
                }
        except urllib.error.HTTPError as e:
            runtime[name] = {
                "http_status": e.code,
                "body_ok": False,
                "readiness": "not_ready",
                "pid": None,
                "owner": None,
                "last_success_ts": None,
            }
        except Exception as e:
            runtime[name] = {
                "http_status": None,
                "body_ok": False,
                "readiness": "unreachable",
                "pid": None,
                "owner": None,
                "last_success_ts": None,
                "error": str(e)[:100],
            }
    return runtime


def collect_watchdog():
    return {"attempted_count": None, "transition_count": None,
            "suppressed_count": None, "last_reason": None}

def collect_backend_provenance():
    """Backend provenance from qnight_state.json model_provenance (real, not inferred)."""
    state = _safe_json(LEDGER_DIR / "qnight_state.json") or {}
    prov = state.get("model_provenance", state.get("model_routing", {}))

    result = {}
    for target in ("qnight", "qsleep"):
        src = prov.get(target, {})
        fp = src.get("model_fingerprint", {})
        result[target] = {
            "provider_id": src.get("provider_id", ""),
            "endpoint": src.get("endpoint", ""),
            "model": src.get("model", ""),
            "model_fingerprint": {
                "sha256": fp.get("sha256", ""),
                "n_params": fp.get("n_params"),
            },
        }
        # CONTRACT CHECK: provider_id must start with "local-"
        pid = result[target]["provider_id"]
        if pid and not pid.startswith("local-"):
            result[target]["CONTRACT_VIOLATION"] = f"provider_id={pid} is not local"

    return result


def collect_disk_context(db_path):
    """Do not label the first physical disk or _Total counters as this DB's disk."""
    db = Path(db_path)
    return {"db_path": str(db), "db_size_bytes": db.stat().st_size if db.exists() else None,
            "physical_disk": None, "media_type": None, "pct_idle": None,
            "avg_sec_per_read": None, "queue_length": None, "status": "unmeasured"}

def collect_cleanliness():
    """Git dirty count, .bak files, orphan locks, stale state, cleanup dir bytes."""
    return {
        "git_dirty_count": _git_dirty_count(TOOLQ_ROOT),
        "bak_file_count": _count_pattern_files(TOOLQ_ROOT, "*.bak"),
        "orphan_lock_count": None,  # File presence does not establish orphan ownership.
        "stale_state_file_count": None,  # Requires owner and freshness evidence.
        "cleanup_dir_bytes": _dir_size_bytes(TOOLQ_ROOT / "qsleep" / "queue"),
    }


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def build_metrics(db_path=DEFAULT_DB, *, probe_runtime=False, run_id=None,
                  lock_samples=None, instrumented_writers=None, deadline=None,
                  scan_filesystem=True):
    """Consistent SQL snapshot; no endpoint or process probe unless requested."""
    conn = _connect(db_path)
    snapshot_at = _now_iso()
    try:
        if deadline is not None:
            # Collectors may map missing schema to unknown; the outer deadline
            # check must still reject interruption instead of publishing '+0'.
            remaining_ms = max(1, int((deadline - time.monotonic()) * 1000))
            conn.execute("PRAGMA busy_timeout=%d" % min(60000, remaining_ms))
            conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        # All SQL metrics use one consistent read snapshot, never a writer transaction.
        conn.execute("BEGIN")
        database = collect_db(conn)
        coverage = collect_coverage(conn)
        quality = collect_quality(conn)
        dimensions = collect_dimensions(conn)
        orphan = collect_orphans(conn)
        review = collect_review(conn)
        context = collect_context(conn)
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("METRICS_DEADLINE_EXCEEDED")
    finally:
        conn.close()
    try:
        head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=str(TOOLQ_ROOT),
                                       text=True, timeout=10, stderr=subprocess.DEVNULL).strip()
    except Exception:
        head = None
    dirty = _git_dirty_count(TOOLQ_ROOT)
    runtime = collect_runtime() if probe_runtime else {}
    health = runtime.get("librarian_8082", {})
    return {
        "schema_version": 12, "measurement_contract": "S2.3-R4",
        "ts_utc": snapshot_at, "timezone": "UTC", "run_id": run_id or uuid.uuid4().hex,
        "source": {"head": head, "dirty": dirty != 0 if dirty is not None else None,
                   "dirty_count": dirty, "loaded_sha256": health.get("runtime_source_sha256"),
                   "disk_sha256": health.get("source_sha256_disk"),
                   "loaded_hash_source": "/health.runtime_source_sha256" if probe_runtime else None},
        "db": database, "coverage": coverage, "quality": quality, "orphan": orphan,
        "review": review,
        **dimensions,
        "context": context, "lock": collect_lock(lock_samples, instrumented_writers),
        "latency": {name: {"samples_count": 0, "p50": None, "p95": None, "p99": None}
                    for name in ("pre_search", "query", "ask")},
        "admission": collect_admission(), "runtime": runtime, "watchdog": collect_watchdog(),
        "backend_provenance": collect_backend_provenance(),
        "disk_context": collect_disk_context(db_path),
        "cleanliness": collect_cleanliness() if scan_filesystem else {
            "git_dirty_count": dirty, "bak_file_count": None,
            "orphan_lock_count": None, "stale_state_file_count": None,
            "cleanup_dir_bytes": None,
        },
    }

def refresh_readonly_snapshot(db_path, out_path, *, budget_sec=60.0):
    """Periodic SQL-only producer, independent of generative P3/post-dedup.

    A SQLite read transaction pins one committed epoch without blocking WAL
    writers. The exclusive P3 adapter below remains mandatory for runtime
    measurements; this producer never calls it or measures services/models.
    Failure keeps the prior artifact and timestamp intact.
    """
    if isinstance(budget_sec, bool) or not math.isfinite(budget_sec) or not 0 < budget_sec <= 120:
        raise ValueError("METRICS_BUDGET_INVALID")
    out = Path(out_path)
    if out.resolve() == Path(db_path).resolve():
        raise ValueError("METRICS_OUTPUT_IS_DATABASE")
    started = time.monotonic()
    deadline = started + budget_sec
    metrics = build_metrics(db_path, deadline=deadline, scan_filesystem=False)
    if any(type(metrics["db"].get(t, {}).get("rowcount")) is not int
           for t in ("raw_turns", "distilled_points", "rag_chunks")):
        raise ValueError("METRICS_CORE_COUNTS_UNAVAILABLE")
    metrics.update(producer="scheduled_readonly", consistency="sqlite_read_transaction",
                   duration_seconds=time.monotonic() - started)
    raw = json.dumps(metrics, ensure_ascii=False, allow_nan=False).encode("utf-8")
    out.parent.mkdir(parents=True, exist_ok=True)
    pending = out.with_name(out.name + "." + uuid.uuid4().hex + ".pending")
    # A failed replace retains its own pending file for diagnosis.
    with pending.open("xb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    if time.monotonic() >= deadline:
        raise TimeoutError("METRICS_DEADLINE_EXCEEDED")
    os.replace(pending, out)
    return {"status": "SNAPSHOT_PUBLISHED", "executed": True,
            "path": str(out), "ts_utc": metrics["ts_utc"],
            "duration_seconds": metrics["duration_seconds"]}


def scheduled_snapshot(*, acquire_window=None, build=None, publish=None,
                       p5_active=None):
    """Scheduler-only adapter. Unknown P5/coordinator never opens a database."""
    from clm_lib.p3_hooks import scheduled_snapshot as guarded_snapshot
    return guarded_snapshot(scheduled=True, acquire_window=acquire_window,
                            build=build, publish=publish, p5_active=p5_active)


def main():
    parser = argparse.ArgumentParser(description="Export metrics.json for Phase 0 baseline")
    parser.add_argument("--out", default=DEFAULT_OUT, help="Output path for metrics.json")
    parser.add_argument("--db", default=DEFAULT_DB, help="Path to librarian.db")
    parser.add_argument("--samples", type=int, default=DEFAULT_SAMPLES,
                        help="Latency samples per endpoint")
    parser.add_argument("--latency-timeout", type=int, default=DEFAULT_LATENCY_TIMEOUT,
                        help="Timeout per endpoint probe (seconds)")
    parser.add_argument("--probe-runtime", action="store_true", help="Read local health endpoints explicitly")
    parser.add_argument("--scheduled-readonly", action="store_true",
                        help="Refresh SQL metrics only; no runtime/model probes or writer window")
    args = parser.parse_args()
    if args.scheduled_readonly:
        if args.probe_runtime:
            parser.error("--scheduled-readonly cannot probe runtime")
        try:
            result = refresh_readonly_snapshot(args.db, args.out)
        except Exception as exc:
            print(json.dumps({"status": "FAILED", "executed": False,
                              "error_name": type(exc).__name__, "error": str(exc)}))
            raise SystemExit(1) from exc
        print(json.dumps(result))
        return

    # Live publication needs a real scheduler-held exclusive writer window.
    # CLI has no coordinator capability; never scan or publish live by accident.
    if (Path(args.db).resolve() == Path(DEFAULT_DB).resolve() or
            Path(args.out).resolve() == Path(DEFAULT_OUT).resolve()):
        print(json.dumps({"status": "DEFERRED", "executed": False,
                          "reason": "exclusive_writer_coordinator_unavailable"}))
        return
    metrics = build_metrics(args.db, probe_runtime=args.probe_runtime)

    # Ensure output dir
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    out_path.write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"metrics_snapshot: wrote {out_path} ({out_path.stat().st_size} bytes)")
    print(f"  schema_version={metrics['schema_version']}")
    print(f"  ts_utc={metrics['ts_utc']}")
    print(f"  db tables: {len(metrics['db'])}")
    print(f"  orphan point->raw={metrics['orphan']['point_to_raw']}, "
          f"chunk->point={metrics['orphan']['chunk_to_point']}, "
          f"chunk->raw={metrics['orphan']['chunk_to_raw']}, "
          f"vector->chunk={metrics['orphan']['vector_to_chunk']}")
    print(f"  coverage: vector={metrics['coverage']['vector_pct']}%, "
          f"verify={metrics['coverage']['verify_pct']}%")
    print(f"  cleanliness: git_dirty={metrics['cleanliness']['git_dirty_count']}, "
          f"bak={metrics['cleanliness']['bak_file_count']}")


if __name__ == "__main__":
    main()
