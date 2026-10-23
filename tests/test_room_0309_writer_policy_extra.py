"""Writer policy: real lock wait, read-only snapshots and init failure cleanup."""
from __future__ import annotations
import ast
import os
from pathlib import Path
import sqlite3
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

# Standalone zone migration has been retired; snapshot read policy below remains live.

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
    # Retired zone migration is excluded; the snapshot connection still needs cleanup.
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

# The opt-in 60s lock test used retired zone migration, not an active writer.
