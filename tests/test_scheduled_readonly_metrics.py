"""Scheduled metrics measure a consistent read snapshot, never launch work or fake freshness."""
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def metrics(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("scheduled_readonly_metrics", ROOT/"scripts/metrics_snapshot.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "TOOLQ_ROOT", tmp_path)
    monkeypatch.setattr(mod, "LEDGER_DIR", tmp_path/"ledger")
    monkeypatch.setattr(mod, "_git_dirty_count", lambda _: 0)
    monkeypatch.setattr(mod.subprocess, "check_output", lambda *a, **k: "fixture-head")
    monkeypatch.setattr(mod, "collect_runtime", lambda: pytest.fail("scheduled job probed runtime"))
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: pytest.fail("scheduled job scanned filesystem"))
    db = tmp_path/"memory.db"
    with sqlite3.connect(db) as c:
        c.execute("PRAGMA journal_mode=WAL")
        for table in ("raw_turns", "distilled_points", "rag_chunks"):
            c.execute("CREATE TABLE " + table + "(id INTEGER PRIMARY KEY)")
            c.execute("INSERT INTO " + table + " VALUES(1)")
    return mod, db, tmp_path/"metrics.json"


def test_scheduled_snapshot_allows_writer_and_keeps_read_epoch(metrics, monkeypatch):
    mod, db, out = metrics
    original = mod.collect_db
    def collect(conn):
        value = original(conn)
        with sqlite3.connect(db, timeout=0) as writer:
            writer.execute("INSERT INTO rag_chunks VALUES(2)")
        return value
    monkeypatch.setattr(mod, "collect_db", collect)
    assert mod.refresh_readonly_snapshot(db, out)["status"] == "SNAPSHOT_PUBLISHED"
    result = json.loads(out.read_text(encoding="utf-8"))
    assert result["db"]["rag_chunks"]["rowcount"] == 1
    assert result["coverage"]["_total_chunks"] == 1
    assert result["runtime"] == {} and result["consistency"] == "sqlite_read_transaction"
    assert result["cleanliness"]["bak_file_count"] is None
    with sqlite3.connect(db) as c:
        assert c.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0] == 2


def test_deadline_does_not_replace_previous_snapshot(metrics, monkeypatch):
    mod, db, out = metrics
    out.write_text('{"ts_utc":"old"}')
    def expensive(conn):
        # _table_rowcount-style collectors may catch SQLITE_INTERRUPT. The outer
        # deadline must still reject the partial snapshot instead of refreshing ts.
        try:
            conn.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100000000) SELECT SUM(x) FROM n").fetchone()
        except sqlite3.OperationalError:
            pass
        return {}
    monkeypatch.setattr(mod, "collect_db", expensive)
    with pytest.raises(TimeoutError, match="METRICS_DEADLINE_EXCEEDED"):
        mod.refresh_readonly_snapshot(db, out, budget_sec=.01)
    assert out.read_text() == '{"ts_utc":"old"}'
    with sqlite3.connect(db, timeout=0) as c:
        c.execute("INSERT INTO raw_turns VALUES(2)")


def test_missing_database_is_not_created(metrics):
    mod, db, out = metrics
    missing = db.with_name("missing.db")
    with pytest.raises(sqlite3.OperationalError):
        mod.refresh_readonly_snapshot(missing, out)
    assert not missing.exists() and not out.exists()


def test_missing_core_tables_cannot_publish_fresh_unknown(metrics):
    mod, db, out = metrics
    with sqlite3.connect(db) as c:
        c.execute("DROP TABLE raw_turns")
    out.write_text("prior")
    with pytest.raises(ValueError, match="METRICS_CORE_COUNTS_UNAVAILABLE"):
        mod.refresh_readonly_snapshot(db, out)
    assert out.read_text() == "prior"


def test_atomic_publish_failure_preserves_previous(metrics, monkeypatch):
    mod, db, out = metrics
    out.write_text("prior")
    def fail(*a):
        raise OSError("replace blocked")
    monkeypatch.setattr(mod.os, "replace", fail)
    with pytest.raises(OSError, match="replace blocked"):
        mod.refresh_readonly_snapshot(db, out)
    assert out.read_text() == "prior"


def test_distill_schedule_runs_metrics_even_when_distill_fails(tmp_path):
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    root = tmp_path/"install"
    (root/"bin").mkdir(parents=True)
    (root/"scripts").mkdir()
    data = tmp_path/"data"
    data.mkdir()
    (root/"bin/clm_librarian_distill_runner.ps1").write_bytes((ROOT/"bin/clm_librarian_distill_runner.ps1").read_bytes())
    py = sys.executable.replace("'", "''")
    (root/"bin/clm_python.ps1").write_text("function Resolve-ClmPython { return '"+py+"' }")
    code = "import os,sys,pathlib\np=pathlib.Path(os.environ['CLAUDE_MEM_HOME'])/'calls'\nwith p.open('a') as f: f.write(pathlib.Path(__file__).name+' '+repr(sys.argv[1:])+'\\n')\n"
    (root/"scripts/metrics_snapshot.py").write_text(code)
    (root/"bin/clm_librarian_distill.py").write_text(code+"sys.exit(9)\n")
    (root/"bin/clm_librarian_vector.py").write_text(code)
    env = os.environ.copy()
    env["CLAUDE_MEM_HOME"] = str(data)
    result = subprocess.run(["powershell.exe","-NoProfile","-NonInteractive","-File",str(root/"bin/clm_librarian_distill_runner.ps1")],
                            env=env,capture_output=True,text=True,timeout=30)
    assert result.returncode == 9, result.stderr
    calls = (data/"calls").read_text().splitlines()
    assert calls[0] == "metrics_snapshot.py ['--scheduled-readonly']"
    assert len(calls) == 3


def test_scheduled_cli_uses_data_root_without_code_there(tmp_path):
    env = os.environ.copy()
    env["CLAUDE_MEM_HOME"] = str(tmp_path)
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "PYVENV_LAUNCHER", "__PYVENV_LAUNCHER__"):
        env.pop(key, None)
    with sqlite3.connect(tmp_path/"librarian.db") as c:
        for t in ("raw_turns", "distilled_points", "rag_chunks"):
            c.execute("CREATE TABLE "+t+"(id INTEGER PRIMARY KEY)")
    result = subprocess.run([sys.executable,str(ROOT/"scripts/metrics_snapshot.py"),"--scheduled-readonly"],
                            env=env,capture_output=True,text=True,timeout=30)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["status"] == "SNAPSHOT_PUBLISHED"
    assert json.loads((tmp_path/"metrics/metrics.json").read_text())["db"]["raw_turns"]["rowcount"] == 0
