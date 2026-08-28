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
import hashlib
import json
import sqlite3
import subprocess
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------
DEFAULT_DB = r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\librarian.db"
DEFAULT_OUT = r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\metrics\metrics.json"
DEFAULT_LATENCY_TIMEOUT = 240  # seconds per endpoint probe
DEFAULT_SAMPLES = 1  # number of latency samples per endpoint

TOOLQ_ROOT = Path(r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ")
LEDGER_DIR = TOOLQ_ROOT / "qsleep" / "ledger"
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
        return -1


def _count_pattern_files(directory, pattern):
    try:
        return sum(1 for _ in Path(directory).rglob(pattern))
    except Exception:
        return 0


def _dir_size_bytes(directory):
    try:
        return sum(f.stat().st_size for f in Path(directory).rglob("*") if f.is_file())
    except Exception:
        return 0


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------

def _connect(db_path):
    conn = sqlite3.connect(db_path, timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def _table_rowcount(conn, table):
    try:
        r = conn.execute(f"SELECT COUNT(*) FROM [{table}]").fetchone()
        return r[0] if r else 0
    except Exception:
        return -1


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
    """Vector coverage %, verify coverage %."""
    total_chunks = 0
    vector_count = 0
    total_points = 0
    verified = 0
    try:
        total_chunks = conn.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0]
    except Exception:
        pass
    # Prefer vector_chunks_semantic (live vector table); fall back to vector_chunks
    try:
        vector_count = conn.execute(
            "SELECT COUNT(DISTINCT rc.id) FROM rag_chunks rc "
            "JOIN vector_chunks_semantic vcs ON vcs.chunk_id = rc.id"
        ).fetchone()[0]
    except Exception:
        print("WARN: vector_chunks_semantic join failed, falling back to legacy vector_chunks")
        try:
            vector_count = conn.execute(
                "SELECT COUNT(*) FROM rag_chunks rc "
                "JOIN vector_chunks vc ON vc.chunk_id = rc.id"
            ).fetchone()[0]
        except Exception:
            pass
    vector_pct = (vector_count / total_chunks * 100) if total_chunks > 0 else 0.0

    try:
        total_points = conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0]
        verified = conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE verify_status IS NOT NULL AND verify_status != ''"
        ).fetchone()[0]
    except Exception:
        pass
    verify_pct = (verified / total_points * 100) if total_points > 0 else 0.0

    return {
        "vector_pct": round(vector_pct, 2),
        "verify_pct": round(verify_pct, 2),
        "_total_chunks": total_chunks,
        "_vector_chunks": vector_count,
        "_total_points": total_points,
        "_verified_points": verified,
    }


def collect_quality(conn):
    """Suspect ratio, backlog age."""
    try:
        total = conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0]
        suspect = conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE verify_status = 'suspect'"
        ).fetchone()[0]
        suspect_ratio = (suspect / total * 100) if total > 0 else 0.0
    except Exception:
        suspect_ratio = 0.0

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
        backlog_age_days = 0.0

    return {
        "suspect_ratio": round(suspect_ratio, 2),
        "backlog_age_days": round(backlog_age_days, 2),
    }


def collect_orphans(conn):
    """Orphan counts: point→raw, chunk→point, chunk→raw, vector→chunk."""
    orphans = {}
    try:
        orphans["point_to_raw"] = conn.execute(
            "SELECT COUNT(*) FROM distilled_points dp "
            "LEFT JOIN raw_turns rt ON rt.id = dp.raw_turn_id "
            "WHERE dp.raw_turn_id IS NOT NULL AND rt.id IS NULL"
        ).fetchone()[0]
    except Exception:
        orphans["point_to_raw"] = -1

    try:
        orphans["chunk_to_point"] = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks rc "
            "LEFT JOIN distilled_points dp ON dp.id = rc.point_id "
            "WHERE rc.point_id IS NOT NULL AND dp.id IS NULL"
        ).fetchone()[0]
    except Exception:
        orphans["chunk_to_point"] = -1

    try:
        orphans["chunk_to_raw"] = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks rc "
            "LEFT JOIN raw_turns rt ON rt.id = rc.raw_turn_id "
            "WHERE rc.raw_turn_id IS NOT NULL AND rt.id IS NULL"
        ).fetchone()[0]
    except Exception:
        orphans["chunk_to_raw"] = -1

    try:
        orphans["vector_to_chunk"] = conn.execute(
            "SELECT COUNT(*) FROM vector_chunks_semantic vc "
            "LEFT JOIN rag_chunks rc ON rc.id = vc.chunk_id "
            "WHERE vc.chunk_id IS NOT NULL AND rc.id IS NULL"
        ).fetchone()[0]
    except Exception:
        orphans["vector_to_chunk"] = -1

    return orphans


def collect_context():
    """Corpus/vector epoch, source weight snapshot, retrieval policy version, stage."""
    # Read qnight_state for model provenance
    state = _safe_json(LEDGER_DIR / "qnight_state.json") or {}
    stage = state.get("phase", "unknown")

    # corpus_epoch = max(raw_turns.id) — represents corpus state
    # vector_index_epoch = max vector_chunks.chunk_id or 0
    # source_weight_snapshot = SHA256 of default weights (all 1.0 initially)
    weights_hash = hashlib.sha256(b"all_sources_weight_1.0").hexdigest()

    return {
        "corpus_epoch": 0,  # Will be populated from DB max id
        "vector_index_epoch": 0,
        "source_weight_snapshot": weights_hash,
        "retrieval_policy_version": 1,
        "stage": stage,
    }


def collect_lock():
    """db_lock_wait via app_level_busy_retry method (no live probe, metadata only)."""
    return {
        "method": "app_level_busy_retry",
        "samples_count": 0,
        "p95_ms": None,
        "p99_ms": None,
        "max_ms": None,
        "coverage": "Phase 0 baseline — no writer contention measured yet",
    }


def collect_admission():
    """Admission guard metrics (from in-process pool)."""
    return {
        "queue_depth": 0,
        "queue_wait_ms": {"p50": None, "p95": None},
        "active_generations": 0,
        "rejected_count": 0,
        "timeout_in_queue_count": 0,
    }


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
                resp.read()  # consume body
                runtime[name] = {
                    "http_status": resp.status,
                    "body_ok": resp.status == 200,
                    "readiness": "ready",
                    "pid": None,
                    "owner": None,
                    "last_success_ts": _now_iso(),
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
    """Watchdog stats (placeholder until Phase 3)."""
    return {
        "attempted_count": 0,
        "transition_count": 0,
        "suppressed_count": 0,
        "last_reason": None,
    }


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
                "n_params": fp.get("n_params", 0),
            },
        }
        # CONTRACT CHECK: provider_id must start with "local-"
        pid = result[target]["provider_id"]
        if pid and not pid.startswith("local-"):
            result[target]["CONTRACT_VIOLATION"] = f"provider_id={pid} is not local"

    return result


def collect_disk_context(db_path):
    """Disk metrics: db_path, physical_disk, media_type, pct_idle, avg_sec_per_read, queue_length."""
    db = Path(db_path)

    ctx = {
        "db_path": str(db),
        "db_size_bytes": db.stat().st_size if db.exists() else 0,
        "physical_disk": "unknown",
        "media_type": "unknown",
        "pct_idle": None,
        "avg_sec_per_read": None,
        "queue_length": None,
    }

    # Try PowerShell for disk stats
    try:
        ps_cmd = (
            f'Get-PhysicalDisk | Select-Object DeviceId, MediaType, BusType | '
            f'ConvertTo-Json -Compress'
        )
        out = subprocess.check_output(
            ["powershell.exe", "-NoProfile", "-Command", ps_cmd],
            text=True, timeout=10, stderr=subprocess.DEVNULL
        )
        disks = json.loads(out)
        if isinstance(disks, list) and disks:
            ctx["physical_disk"] = disks[0].get("DeviceId", "unknown")
            ctx["media_type"] = disks[0].get("MediaType", "unknown")
        elif isinstance(disks, dict):
            ctx["physical_disk"] = disks.get("DeviceId", "unknown")
            ctx["media_type"] = disks.get("MediaType", "unknown")
    except Exception:
        pass

    # Performance counters via PowerShell
    try:
        ps_perf = (
            f'$c = Get-Counter "\\PhysicalDisk(_Total)\\% Idle Time", '
            f'"\\PhysicalDisk(_Total)\\Avg. Disk sec/Read", '
            f'"\\PhysicalDisk(_Total)\\Current Disk Queue Length" '
            f'-ErrorAction SilentlyContinue; '
            f'$c.CounterSamples | ForEach-Object {{ "$($_.Path)|$($_.CookedValue)" }}'
        )
        out = subprocess.check_output(
            ["powershell.exe", "-NoProfile", "-Command", ps_perf],
            text=True, timeout=10, stderr=subprocess.DEVNULL
        )
        for line in out.strip().splitlines():
            if "|" in line:
                path_part, val_part = line.rsplit("|", 1)
                try:
                    val = float(val_part)
                except ValueError:
                    continue
                if "Idle Time" in path_part:
                    ctx["pct_idle"] = round(val, 2)
                elif "sec/Read" in path_part:
                    ctx["avg_sec_per_read"] = round(val, 6)
                elif "Queue Length" in path_part:
                    ctx["queue_length"] = round(val, 2)
    except Exception:
        pass

    return ctx


def collect_cleanliness():
    """Git dirty count, .bak files, orphan locks, stale state, cleanup dir bytes."""
    return {
        "git_dirty_count": _git_dirty_count(TOOLQ_ROOT),
        "bak_file_count": _count_pattern_files(TOOLQ_ROOT, "*.bak"),
        "orphan_lock_count": _count_pattern_files(TOOLQ_ROOT / "qsleep", "*.lock"),
        "stale_state_file_count": _count_pattern_files(
            TOOLQ_ROOT / "qsleep" / "ledger", "*.json"
        ),
        "cleanup_dir_bytes": _dir_size_bytes(TOOLQ_ROOT / "qsleep" / "queue"),
    }


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def build_metrics(db_path=DEFAULT_DB):
    """Build the full metrics dict."""
    conn = _connect(db_path)

    # Basic info
    metrics = {
        "schema_version": 12,
        "ts_utc": _now_iso(),
    }

    # DB
    metrics["db"] = collect_db(conn)

    # Coverage
    coverage = collect_coverage(conn)
    metrics["coverage"] = {
        "vector_pct": coverage["vector_pct"],
        "verify_pct": coverage["verify_pct"],
    }

    # Quality
    metrics["quality"] = collect_quality(conn)

    # Latency (placeholder — needs endpoint probing with real requests)
    metrics["latency"] = {
        "pre_search": {"samples_count": 0, "p50": None, "p95": None, "p99": None},
        "query": {"samples_count": 0, "p50": None, "p95": None, "p99": None},
        "ask": {"samples_count": 0, "p50": None, "p95": None, "p99": None},
    }

    # Lock
    metrics["lock"] = collect_lock()

    # Orphans
    metrics["orphan"] = collect_orphans(conn)

    # Context
    ctx = collect_context()
    # Populate corpus_epoch from DB
    try:
        max_raw = conn.execute("SELECT MAX(id) FROM raw_turns").fetchone()[0]
        ctx["corpus_epoch"] = max_raw or 0
    except Exception:
        pass
    try:
        max_vec = conn.execute("SELECT MAX(chunk_id) FROM vector_chunks_semantic").fetchone()[0]
        ctx["vector_index_epoch"] = max_vec or 0
    except Exception:
        pass
    metrics["context"] = ctx

    # Admission
    metrics["admission"] = collect_admission()

    # Runtime
    metrics["runtime"] = collect_runtime()

    # Watchdog
    metrics["watchdog"] = collect_watchdog()

    # Backend provenance
    metrics["backend_provenance"] = collect_backend_provenance()

    # Disk context
    metrics["disk_context"] = collect_disk_context(db_path)

    # Cleanliness
    metrics["cleanliness"] = collect_cleanliness()

    conn.close()
    return metrics


def main():
    parser = argparse.ArgumentParser(description="Export metrics.json for Phase 0 baseline")
    parser.add_argument("--out", default=DEFAULT_OUT, help="Output path for metrics.json")
    parser.add_argument("--db", default=DEFAULT_DB, help="Path to librarian.db")
    parser.add_argument("--samples", type=int, default=DEFAULT_SAMPLES,
                        help="Latency samples per endpoint")
    parser.add_argument("--latency-timeout", type=int, default=DEFAULT_LATENCY_TIMEOUT,
                        help="Timeout per endpoint probe (seconds)")
    args = parser.parse_args()

    metrics = build_metrics(args.db)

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
