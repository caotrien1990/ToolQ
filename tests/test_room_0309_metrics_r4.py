"""S2.3 metrics: unknowns, actual epochs, lock provenance, snapshot consistency."""
from __future__ import annotations
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import sys
import pytest

REPO = next(p for p in Path(__file__).resolve().parents if (p/"pyproject.toml").exists())
SOURCE = Path(os.environ.get("TOOLQ_POLICY_EXTRA_SOURCE", str(REPO)))
spec = importlib.util.spec_from_file_location("metrics_r4_under_test", SOURCE/"scripts/metrics_snapshot.py")
assert spec and spec.loader
metrics = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = metrics
spec.loader.exec_module(metrics)

def test_missing_is_unknown():
    with sqlite3.connect(":memory:") as conn:
        assert all(v is None for v in metrics.collect_orphans(conn).values())
        assert metrics.collect_coverage(conn)["vector_pct"] is None
        quality = metrics.collect_quality(conn)["suspect_ratio"]
        assert quality["status"] == "unknown"
        assert all(quality[key] is None for key in ("numerator", "denominator", "ratio"))
        assert metrics._table_rowcount(conn, "missing") is None
        assert metrics.collect_context(conn)["corpus_epoch"] is None
    assert metrics.collect_admission()["queue_depth"] is None
    assert metrics.collect_watchdog()["attempted_count"] is None


def test_review_counts_match_diagnostics_shape():
    with sqlite3.connect(":memory:") as conn:
        assert metrics.collect_review(conn) == {}
        conn.execute("CREATE TABLE review_queue(id INTEGER PRIMARY KEY, status TEXT)")
        conn.executemany("INSERT INTO review_queue(status) VALUES(?)",
                         [("applied",), ("applied",), ("rejected",), ("auto_rejected",)])
        result = metrics.collect_review(conn)
    assert result["counts"] == {"applied": 2, "rejected": 1, "auto_rejected": 1}
    assert result["accepted_only"] == {"status": "applied", "count": 2}


def test_validator_reports_unknown_without_crashing(tmp_path):
    validator_spec = importlib.util.spec_from_file_location("metrics_validator", SOURCE/"scripts/validate_metrics.py")
    assert validator_spec and validator_spec.loader
    validator = importlib.util.module_from_spec(validator_spec)
    validator_spec.loader.exec_module(validator)
    path = tmp_path/"unknown.json"
    path.write_text(json.dumps({"schema_version":12,"db":{"raw_turns":{"rowcount":None}},
                                "coverage":{"vector_pct":None},"measurement_contract":"S2.3-R5"}), encoding="utf-8")
    assert validator.validate(path) is False

def test_epochs_are_not_max_id_and_zero_is_real(tmp_path, monkeypatch):
    monkeypatch.setattr(metrics, "LEDGER_DIR", tmp_path)
    with sqlite3.connect(":memory:") as conn:
        conn.executescript("CREATE TABLE meta_kv(k,v); INSERT INTO meta_kv VALUES('corpus_epoch','0'),('vector_index_epoch','42');")
        result = metrics.collect_context(conn)
        assert result["corpus_epoch"] == 0
        assert result["vector_index_epoch"] == 42

def test_lock_samples_never_infer_wait_from_transaction_duration():
    result = metrics.collect_lock([
        {"event":"writer_lock","writer":"P5","lock_wait_ms":2,"transaction_duration_ms":90000},
        {"event":"writer_lock","writer":"P5","lock_wait_ms":4,"transaction_duration_ms":100000},
        {"event":"writer_lock","writer":"other","lock_wait_ms":9999},
        {"event":"writer_lock","writer":"P5","transaction_duration_ms":90000},
        {"event":"writer_lock","writer":"P5","lock_wait_ms":float("nan")},
        {"event":"writer_lock","writer":"P5","lock_wait_ms":True},
    ], ["P5"])
    assert result["samples_count"] == 2
    assert result["max_ms"] == 4
    assert result["transaction_duration"]["max_ms"] == 100000
    assert result["rejected_samples"] == 4
    assert result["coverage"]["observed_writers"] == ["P5"]
    assert metrics.collect_lock()["p95_ms"] is None

def test_build_offline_schema_no_runtime_or_disk_guess(tmp_path, monkeypatch):
    path = tmp_path/"clone.db"
    sqlite3.connect(path).close()
    monkeypatch.setattr(metrics, "TOOLQ_ROOT", tmp_path)
    monkeypatch.setattr(metrics, "LEDGER_DIR", tmp_path/"ledger")
    monkeypatch.setattr(metrics, "_git_dirty_count", lambda root: None)
    monkeypatch.setattr(metrics.subprocess, "check_output", lambda *a, **k: "abc123")
    def forbidden():
        raise AssertionError("offline snapshot must not probe live services")
    monkeypatch.setattr(metrics, "collect_runtime", forbidden)
    value = metrics.build_metrics(path, run_id="frozen-run")
    assert value["run_id"] == "frozen-run"
    assert value["timezone"] == "UTC"
    assert value["ts_utc"].endswith("+00:00")
    assert value["source"]["head"] == "abc123"
    assert value["source"]["dirty"] is None
    assert value["source"]["loaded_sha256"] is None
    assert value["disk_context"]["physical_disk"] is None
    assert value["cleanliness"]["orphan_lock_count"] is None
    assert value["cleanliness"]["stale_state_file_count"] is None
    json.dumps(value, allow_nan=False)

@pytest.mark.parametrize("body,ready", [
    ({"ok":True,"runtime_source_sha256":"loaded","source_sha256":"disk"},True),
    ({"ok":False},False), ({},False), ([],False)
])
def test_http_200_requires_health_body(monkeypatch, body, ready):
    import io
    import urllib.request
    class Response(io.BytesIO):
        status = 200
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: Response(json.dumps(body).encode()))
    result = metrics.collect_runtime()["librarian_8082"]
    assert result["body_ok"] is ready
    assert result["runtime_source_sha256"] == (body.get("runtime_source_sha256") if isinstance(body,dict) else None)
    if not ready:
        assert result["last_success_ts"] is None
