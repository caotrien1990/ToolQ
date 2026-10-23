"""SQLite writer admission must not turn warm startup or dedup into a failed pass."""
import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for rel in ("bin", "qsleep/bin", "tests"):
    sys.path.insert(0, str(ROOT / rel))

from clm_lib.schema import ensure_schema, SCHEMA_VERSION
from clm_lib.model_meta import seed_model_registry
from test_qnight_p2_p4_regressions import _create_db, _insert_point
import clm_qtask_dedup as dedup
import clm_qnight_common as common


@pytest.mark.parametrize("initializer", ["schema", "distill", "vector", "registry"])
def test_warm_initialization_needs_no_sqlite_writer(tmp_path, initializer):
    db = tmp_path / "warm.db"
    with sqlite3.connect(db) as setup:
        setup.execute("PRAGMA journal_mode=WAL")
        ensure_schema(setup)
    writer = sqlite3.connect(db)
    reader = sqlite3.connect(db, timeout=0.01)
    statements = []
    reader.set_trace_callback(statements.append)
    try:
        writer.execute("BEGIN IMMEDIATE")
        if initializer == "schema":
            ensure_schema(reader)
        elif initializer == "registry":
            assert seed_model_registry(reader) == 0
        elif initializer == "distill":
            from clm_librarian_distill import init_db
            init_db(reader)
        else:
            from clm_librarian_vector import init_db
            init_db(reader)
        assert not reader.in_transaction
        assert not any(s.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE")) for s in statements)
    finally:
        reader.close()
        writer.rollback()
        writer.close()


def test_warm_version_does_not_hide_missing_column_or_seed(tmp_path):
    with sqlite3.connect(tmp_path / "migrate.db") as conn:
        ensure_schema(conn)
        conn.execute("ALTER TABLE distill_runs DROP COLUMN error")
        conn.execute("DELETE FROM model_registry WHERE role='sparse'")
        conn.commit()
        ensure_schema(conn)
        assert "error" in {r[1] for r in conn.execute("PRAGMA table_info(distill_runs)")}
        assert conn.execute("SELECT 1 FROM model_registry WHERE role='sparse'").fetchone()
        assert conn.execute("SELECT 1 FROM schema_versions WHERE version=?", (SCHEMA_VERSION,)).fetchone()


def test_dedup_busy_publish_defers_without_checkpoint_and_resumes(tmp_path):
    db = tmp_path / "dedup.db"
    _create_db(db)
    conn = sqlite3.connect(db, timeout=0.01)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.row_factory = sqlite3.Row
    _insert_point(conn, 1, point="same alpha beta gamma")
    _insert_point(conn, 2, point="same alpha beta gamma")
    conn.commit()
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    class Job:
        def __init__(self, ledger):
            self.ledger = ledger
        def log(self, message):
            pass
    job = Job(ledger)
    process = dedup.make_process_fn("unused", {"c": [1, 2]}, True, job)
    writer = sqlite3.connect(db)
    try:
        writer.execute("BEGIN IMMEDIATE")
        candidates, stats = process(conn, "c")
        assert candidates == []
        assert stats["deferred"] and stats["incomplete"]
        assert stats["error_name"] == "WRITER_BUSY"
        assert not conn.in_transaction
        assert conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 0
        assert not (ledger / dedup._PROGRESS_FILE).exists()
        writer.rollback()
        candidates, stats = process(conn, "c")
        assert len(candidates) == 1 and stats["merges"] == 1
        assert conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 1
    finally:
        writer.rollback()
        writer.close()
        conn.close()


def test_deferred_cluster_is_not_processed_or_published(tmp_path):
    db = tmp_path / "job.db"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE touched(value)")
    ledger = tmp_path / "ledger"
    job = common.QNightJob("dedup", db=str(db), ledger=ledger, queue=tmp_path / "queue")
    visited = []
    def process(conn, cid):
        visited.append(cid)
        conn.execute("INSERT INTO touched VALUES (1)")
        return [{"must_not_publish": True}], {"deferred": True, "error_name": "WRITER_BUSY",
                                            "reason": "SQLITE_BUSY", "incomplete": True}
    try:
        result = job.run_clusters(["c1", "c2"], process)
    finally:
        job.cleanup()
    assert visited == ["c1"]
    assert result["deferred"] and result["incomplete"] and not result["finished"]
    assert result["error_name"] == "WRITER_BUSY"
    assert result["clusters"] == result["candidates"] == 0
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT count(*) FROM touched").fetchone()[0] == 0
    assert not job.processed_path.exists()
    progress = json.loads((ledger / "dedup_progress.json").read_text(encoding="utf-8"))
    assert progress["deferred"] and not progress["finished"] and progress["done"] == 0


def test_orphan_cleanup_without_orphans_does_not_take_writer(tmp_path):
    from clm_librarian_distill import close_orphan_runs
    db = tmp_path / "orphans.db"
    with sqlite3.connect(db) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        ensure_schema(conn)
    writer = sqlite3.connect(db)
    reader = sqlite3.connect(db, timeout=0.01)
    try:
        writer.execute("BEGIN IMMEDIATE")
        assert close_orphan_runs(reader) == 0
        assert not reader.in_transaction
    finally:
        reader.close()
        writer.rollback()
        writer.close()


@pytest.mark.parametrize("module_name", ["clm_librarian_distill", "clm_librarian_vector"])
@pytest.mark.parametrize("fault", ["busy", "broken_schema"])
def test_startup_defers_only_sqlite_writer_contention(tmp_path, monkeypatch, capsys, module_name, fault):
    import importlib
    from types import SimpleNamespace
    import clm_lib.disk_pressure as disk
    import clm_lib.runlock as locks
    mod = importlib.import_module(module_name)
    db = tmp_path / "startup.db"
    with sqlite3.connect(db) as setup:
        setup.execute("PRAGMA journal_mode=WAL")
        ensure_schema(setup)
        setup.execute("DELETE FROM model_registry WHERE role='sparse'")
    monkeypatch.setattr(disk, "writer_admission_decision", lambda *a: {})
    monkeypatch.setattr(locks, "acquire_singleton_lock", lambda *a: object())
    monkeypatch.setattr(locks, "foreign_writer_running", lambda *a: None)
    args = SimpleNamespace(db=db, search=None, dry_run=False, self_test=False)
    monkeypatch.setattr(mod, "parse_args", lambda *a: args)
    original_init = mod.init_db
    def init(conn):
        conn.execute("PRAGMA busy_timeout=1")
        if fault == "broken_schema":
            raise sqlite3.OperationalError("no such table: schema_versions")
        return original_init(conn)
    monkeypatch.setattr(mod, "init_db", init)
    worker = "distill" if module_name.endswith("_distill") else "index_vectors"
    monkeypatch.setattr(mod, worker, lambda *a, **k: pytest.fail("startup refusal ran work"))
    writer = sqlite3.connect(db)
    try:
        writer.execute("BEGIN IMMEDIATE")
        if fault == "broken_schema":
            with pytest.raises(sqlite3.OperationalError, match="no such table"):
                mod.main()
        else:
            assert mod.main() == 0
            result = json.loads(capsys.readouterr().out)
            assert result["deferred"] and result["skipped_overlap"] and result["incomplete"]
            assert result["error_name"] == "WRITER_BUSY"
    finally:
        writer.rollback()
        writer.close()
