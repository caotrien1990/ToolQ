"""Writer policy: real lock wait, read-only snapshots and init failure cleanup."""
from __future__ import annotations
import ast
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any
import pytest

REPO = next(p for p in Path(__file__).resolve().parents if (p / "pyproject.toml").exists())
SOURCE = Path(os.environ.get("TOOLQ_POLICY_EXTRA_SOURCE", str(REPO)))

def loader(rel: str, name: str, engine: Any = sqlite3):
    path = SOURCE / rel
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    scope: dict[str, Any] = {"sqlite3": engine, "Path": Path}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), scope)
    return scope[name]

@pytest.mark.parametrize("readonly", [False, True])
def test_zone_policy(tmp_path, readonly):
    db = tmp_path / "zone #1.db"
    sqlite3.connect(db).close()
    conn = loader("bin/clm_zone_migration.py", "connect_database")(db, readonly)
    try:
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == (30000 if readonly else 60000)
        assert conn.execute("PRAGMA query_only").fetchone()[0] == int(readonly)
        if readonly:
            with pytest.raises(sqlite3.OperationalError):
                conn.execute("CREATE TABLE forbidden(v)")
    finally:
        conn.close()

def test_snapshot_60s_readonly_never_creates(tmp_path):
    connect = loader("scripts/metrics_snapshot.py", "_connect")
    db = tmp_path / "snapshot #1.db"
    with pytest.raises(sqlite3.OperationalError):
        connect(db)
    assert not db.exists()
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE preserved(v)")
    before = db.read_bytes()
    conn = connect(db)
    try:
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 60000
        assert conn.execute("PRAGMA query_only").fetchone()[0] == 1
        with pytest.raises(sqlite3.OperationalError):
            conn.execute("INSERT INTO preserved VALUES(1)")
    finally:
        conn.close()
    assert db.read_bytes() == before

@pytest.mark.parametrize("rel,name", [
    ("bin/clm_zone_migration.py", "connect_database"),
    ("scripts/metrics_snapshot.py", "_connect"),
])
def test_init_error_closes_connection(tmp_path, rel, name):
    class Conn:
        closed = False
        def execute(self, sql):
            raise sqlite3.OperationalError("init failure")
        def close(self):
            self.closed = True
    conn = Conn()
    class Engine:
        Row = sqlite3.Row
        def connect(self, *args, **kwargs):
            assert kwargs["timeout"] == 60
            return conn
    call = loader(rel, name, Engine())
    with pytest.raises(sqlite3.OperationalError, match="init failure"):
        call(tmp_path / "clone.db", False) if name == "connect_database" else call(tmp_path / "clone.db")
    assert conn.closed

@pytest.mark.skipif(os.environ.get("TOOLQ_REAL_60S_LOCK_TEST") != "1", reason="explicit 60-second clone lock battery")
def test_writer_really_waits_60_seconds(tmp_path):
    db = tmp_path / "lock-clone.db"
    owner = sqlite3.connect(db)
    owner.execute("CREATE TABLE probe(v)")
    owner.commit()
    owner.execute("BEGIN IMMEDIATE")
    began = threading.Event()
    done = threading.Event()
    result: dict[str, Any] = {}
    def contender():
        conn = loader("bin/clm_zone_migration.py", "connect_database")(db, False)
        start = time.monotonic()
        began.set()
        try:
            conn.execute("INSERT INTO probe VALUES(1)")
            result["unexpected_success"] = True
        except sqlite3.OperationalError as exc:
            result["error"] = str(exc)
        finally:
            result["elapsed"] = time.monotonic() - start
            conn.close()
            done.set()
    thread = threading.Thread(target=contender)
    thread.start()
    try:
        assert began.wait(5)
        assert not done.wait(58), result
        assert done.wait(15), "writer exceeded SQLite timeout margin"
        assert result.get("error") == "database is locked", result
        assert 60 <= result["elapsed"] < 73, result
        print(f"actual_writer_lock_wait_s={result['elapsed']:.6f}", flush=True)
    finally:
        owner.rollback()
        owner.close()
        thread.join(5)
    assert not thread.is_alive()
