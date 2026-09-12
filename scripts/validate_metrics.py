# -*- coding: utf-8 -*-
"""validate_metrics.py — Validate metrics.json against PLAN.md V18 schema.

Usage:
    python scripts/validate_metrics.py [--file metrics/metrics.json]
"""

import json
import math
import sys
from pathlib import Path

REQUIRED_TOP_KEYS = [
    "schema_version", "ts_utc", "db", "coverage", "quality",
    "latency", "lock", "orphan", "context", "admission",
    "runtime", "watchdog", "backend_provenance", "disk_context", "cleanliness",
]

REQUIRED_DB_TABLES = [
    "raw_turns", "distilled_points", "rag_chunks",
]

REQUIRED_ORPHAN_KEYS = ["point_to_raw", "chunk_to_point", "chunk_to_raw", "vector_to_chunk"]


def validate(path):
    errors = []
    checks = []

    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception as e:
        print(f"FAIL: Cannot parse {path}: {e}")
        return False

    # 1. schema_version
    sv = data.get("schema_version")
    ok = sv == 12
    checks.append(("schema_version=12", ok, f"got {sv}"))
    if not ok:
        errors.append(f"schema_version must be 12, got {sv}")

    # 2. Top-level keys
    missing = [k for k in REQUIRED_TOP_KEYS if k not in data]
    ok = len(missing) == 0
    checks.append(("all top-level keys present", ok, f"missing={missing}" if missing else "OK"))
    if missing:
        errors.append(f"Missing top-level keys: {missing}")

    # 3. DB tables exist
    db = data.get("db", {})
    for t in REQUIRED_DB_TABLES:
        if t in db:
            rc = db[t].get("rowcount", -1)
            ok = isinstance(rc, int) and not isinstance(rc, bool) and rc >= 0
            checks.append((f"db.{t}.rowcount >= 0", ok, f"got {rc}"))
            if not ok:
                errors.append(f"db.{t}.rowcount = {rc} (table missing or error)")
        else:
            checks.append((f"db.{t} exists", False, "missing"))
            errors.append(f"db.{t} missing from metrics")

    # 4. Coverage
    cov = data.get("coverage", {})
    vpct = cov.get("vector_pct")
    checks.append(("coverage.vector_pct is number", isinstance(vpct, (int, float)), f"got {type(vpct).__name__}"))
    if not isinstance(vpct, (int, float)) or isinstance(vpct, bool) or not math.isfinite(vpct) or not 0 <= vpct <= 100:
        errors.append("coverage.vector_pct unknown or outside finite 0..100")

    # 5. Orphan counts all = 0
    orphan = data.get("orphan", {})
    for k in REQUIRED_ORPHAN_KEYS:
        v = orphan.get(k)
        ok = v == 0
        checks.append((f"orphan.{k} == 0", ok, f"got {v}"))
        if not ok:
            errors.append(f"orphan.{k} = {v} (expected 0)")

    # 6. backend_provenance provider starts with "local-"
    bp = data.get("backend_provenance", {})
    for target in ("qnight", "qsleep"):
        pid = bp.get(target, {}).get("provider_id", "")
        ok = pid.startswith("local-") if pid else False
        checks.append((f"backend_provenance.{target}.provider_id starts with 'local-'", ok, f"got '{pid}'"))
        if not ok:
            errors.append(f"backend_provenance.{target}.provider_id = '{pid}' (contract violation)")

    # 7. lock.method
    lock = data.get("lock", {})
    ok = lock.get("method") in {"app_level_busy_retry", "instrumented_writer_lock"}
    checks.append(("lock.method recognized", ok, f"got '{lock.get('method')}'"))
    if not ok:
        errors.append("lock.method unknown")
    if data.get("measurement_contract") == "S2.3-R4":
        for key in ("run_id", "timezone", "source"):
            if not data.get(key):
                errors.append(f"R4 missing {key}")
        source = data.get("source", {})
        for key in ("head", "dirty", "loaded_sha256"):
            if source.get(key) is None:
                errors.append(f"R4 source.{key} unknown; release evidence incomplete")
        if not isinstance(lock.get("coverage"), dict):
            errors.append("R4 lock.coverage missing")

    # Print results
    print(f"=== Metrics Validation: {path} ===")
    print()
    passed = sum(1 for _, ok, _ in checks if ok)
    failed = sum(1 for _, ok, _ in checks if not ok)
    for name, ok, detail in checks:
        status = "PASS" if ok else "FAIL"
        print(f"  [{status}] {name}: {detail}")

    print()
    print(f"Result: {passed}/{passed+failed} checks passed")
    if errors:
        print(f"Errors: {len(errors)}")
        for e in errors:
            print(f"  - {e}")
    else:
        print("All checks passed!")

    return len(errors) == 0


if __name__ == "__main__":
    p = sys.argv[1] if len(sys.argv) > 1 else "metrics/metrics.json"
    ok = validate(p)
    sys.exit(0 if ok else 1)
