"""TQ-ST05b: consumer must not treat owner-tagged staging as a published queue."""
import importlib.util
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "qsleep" / "controller"))
import queue_builder  # noqa: E402


def _load_routes_write():
    spec = importlib.util.spec_from_file_location(
        "st05b_ingest", ROOT / "bin" / "clm_lib" / "routes_write.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _item(qid, cluster="c1"):
    return {
        "queue_id": qid,
        "queue_version": "candidate-queue.1",
        "cluster_id": cluster,
        "candidate_type": "metadata_enrich",
        "payload": {"target_id": qid},
        "source_refs": [],
    }


def _bind(mod, tmp_path, qdir, db):
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE review_queue (queue_id TEXT PRIMARY KEY, cluster_id TEXT, "
        "candidate_type TEXT, payload_json TEXT, source_refs_json TEXT, status TEXT, "
        "ingested_at TEXT, decided_at TEXT, decided_by TEXT, applied_point_id INTEGER)"
    )
    conn.commit()
    conn.close()
    mod.HOME = tmp_path
    mod._bind_api_globals = lambda: None
    mod._default_queue_dir = lambda: str(qdir)
    mod.connect = lambda: sqlite3.connect(db)
    mod.connect_readonly = lambda: sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)
    mod._ensure_review_table = lambda _conn: None
    mod.datetime = datetime
    mod.timezone = timezone
    mod.json = json


def test_consumer_does_not_ingest_write_queue_staging(tmp_path):
    """Staging from write_queue_staging is not *.jsonl; only the canonical is applied."""
    qdir = tmp_path / "qsleep" / "queue"
    qdir.mkdir(parents=True)
    db = tmp_path / "review.db"
    staging = queue_builder.write_queue_staging(
        [_item("stage-secret")], str(qdir), "c1", run_id="runA", generation="g1"
    )
    staging_path = Path(staging)
    assert staging_path.name.startswith(".c1.")
    assert staging_path.name.endswith(".staging")
    dest = qdir / "c1.queue.jsonl"
    dest.write_text(json.dumps(_item("published")) + "\n", encoding="utf-8")
    mod = _load_routes_write()
    _bind(mod, tmp_path, qdir, db)
    result = mod.handle_review_ingest({"queue_dir": str(qdir)})
    assert result["ok"] is True, result
    assert result["files"] == 1, result
    assert result["ingested"] == 1, result
    conn = sqlite3.connect(db)
    ids = [r[0] for r in conn.execute("SELECT queue_id FROM review_queue").fetchall()]
    conn.close()
    assert ids == ["published"]
    assert staging_path.exists()


def test_consumer_sees_zero_files_when_only_staging_present(tmp_path):
    qdir = tmp_path / "qsleep" / "queue"
    qdir.mkdir(parents=True)
    db = tmp_path / "review.db"
    staging = queue_builder.write_queue_staging(
        [_item("orphan-stage")], str(qdir), "c1", run_id="runB", generation="g2"
    )
    mod = _load_routes_write()
    _bind(mod, tmp_path, qdir, db)
    result = mod.handle_review_ingest({"queue_dir": str(qdir)})
    assert result["ok"] is True, result
    assert result["files"] == 0, result
    assert result["ingested"] == 0, result
    conn = sqlite3.connect(db)
    n = conn.execute("SELECT count(*) FROM review_queue").fetchone()[0]
    conn.close()
    assert n == 0
    assert Path(staging).exists()
