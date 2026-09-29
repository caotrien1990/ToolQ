"""BUG-4 completion: effective SQLite busy policy, reader safety and transactions."""
from __future__ import annotations
import ast
from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
from types import SimpleNamespace
from typing import Any
import pytest
REPO=next(p for p in Path(__file__).resolve().parents if (p/"pyproject.toml").exists())
SOURCE=Path(os.environ.get("TOOLQ_WRITER_COMPLETION_SOURCE",str(REPO)))

def extract(rel,names,env=None):
    tree=ast.parse((SOURCE/rel).read_text(encoding="utf-8-sig"))
    nodes: list[ast.stmt]=[n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and n.name in names]
    assert len(nodes)==len(names)
    scope: dict[str,Any]={"sqlite3":sqlite3,"Path":Path,"contextmanager":contextmanager}
    scope.update(env or {})
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(SOURCE/rel),"exec"),scope)
    return scope

def test_pragma_replaces_initial_timeout():
    conn=sqlite3.connect(":memory:",timeout=.03)
    try:
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0]==30
        conn.execute("PRAGMA busy_timeout=80")
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0]==80
    finally:conn.close()

@pytest.mark.parametrize("name",["connect","_connect_db_path"])
def test_store_writer_policy(name,tmp_path):
    path=tmp_path/"store.db"
    env=extract("bin/clm_lib/store.py",["_apply_writer_pragmas",name],
                {"DB_PATH":path,"_SYNC_MODE":"NORMAL","_CACHE_SIZE":-8192})
    conn=env[name](path) if name=="_connect_db_path" else env[name]()
    try:
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0]==60000
        assert conn.execute("PRAGMA journal_mode").fetchone()[0]=="wal"
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0]==1
    finally:conn.close()

@pytest.mark.parametrize("rel",["q_agent/jobs.py","q_agent/pipeline.py"])
def test_qagent_effective_policy_commit_rollback_close(rel,tmp_path):
    env=extract(rel,["_cx"])
    path=tmp_path/"agent.db"
    def factory():
        return env["_cx"](SimpleNamespace(db_path=path)) if rel.endswith("jobs.py") else env["_cx"](path)
    with factory() as conn:
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0]==60000
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0]==1
        conn.execute("CREATE TABLE probe(v)")
        conn.execute("INSERT INTO probe VALUES(1)")
    with pytest.raises(sqlite3.ProgrammingError):conn.execute("SELECT 1")
    with pytest.raises(RuntimeError):
        with factory() as conn:
            conn.execute("INSERT INTO probe VALUES(2)")
            raise RuntimeError("rollback")
    with factory() as conn:
        assert conn.execute("SELECT v FROM probe").fetchall()[0][0]==1
        assert len(conn.execute("SELECT v FROM probe").fetchall())==1

@pytest.mark.parametrize("rel",["q_agent/jobs.py","q_agent/pipeline.py",
    "bin/clm_lib/store.py","qsleep/bin/clm_assist_rerank.py","qsleep/bin/clm_qnight_runner.py"])
def test_connection_defaults_are_60s(rel,tmp_path):
    tree=ast.parse((SOURCE/rel).read_text(encoding="utf-8-sig"))
    targets=[]
    for n in ast.walk(tree):
        if isinstance(n,ast.Call) and isinstance(n.func,ast.Attribute) and n.func.attr=="connect":
            for kw in n.keywords:
                if kw.arg=="timeout" and isinstance(kw.value,ast.Constant):
                    targets.append(kw.value.value)
    assert targets and all(value==60 for value in targets)

def test_redistill_effective_policy(tmp_path):
    rel="qsleep/bin/clm_qnight_runner.py"
    tree=ast.parse((SOURCE/rel).read_text(encoding="utf-8"))
    fn=next(n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and n.name=="_eligible_qsleep_rows")
    opening=next(n for n in fn.body if isinstance(n,ast.Assign) and isinstance(n.value,ast.Call)
                 and ast.unparse(n.value.func)=="_sq.connect")
    pragma=next(n for n in fn.body if isinstance(n,ast.Expr) and "PRAGMA busy_timeout" in ast.unparse(n))
    env: dict[str,Any]={"_sq":sqlite3,"db_path":str(tmp_path/"redistill.db")}
    exec(compile(ast.Module(body=[opening,pragma],type_ignores=[]),str(SOURCE/rel),"exec"),env)
    try:assert env["con"].execute("PRAGMA busy_timeout").fetchone()[0]==60000
    finally:env["con"].close()

@pytest.mark.parametrize("readonly",[False,True])
def test_zone_migration_read_and_write_policy(tmp_path,readonly):
    path=tmp_path/"zone.db"
    sqlite3.connect(path).close()
    env=extract("bin/clm_zone_migration.py",["connect_database"])
    conn=env["connect_database"](path,readonly)
    try:
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0]==(30000 if readonly else 60000)
        if readonly:
            with pytest.raises(sqlite3.OperationalError):conn.execute("CREATE TABLE forbidden(v)")
    finally:conn.close()

def test_purge_planning_is_readonly_and_preserves_file(tmp_path):
    path=tmp_path/"purge#fixture.db"
    with sqlite3.connect(path) as conn:
        conn.executescript("CREATE TABLE review_queue(payload_json,candidate_type,status); CREATE TABLE distilled_points(id,subject,deleted_at);")
        conn.execute("INSERT INTO distilled_points VALUES(1,'topic',NULL)")
    before=path.read_bytes()
    def plan(conn,*a,**kw):
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0]==30000
        with pytest.raises(sqlite3.OperationalError):conn.execute("CREATE TABLE forbidden(v)")
        return {"ids":[1]}
    env=extract("qsleep/bin/clm_qtask_purge.py",["build_clusters"],
        {"LEDGER":tmp_path,"plan_warehouse_scan":plan,"_cluster_id":lambda x:x})
    assert env["build_clusters"](path,10)[0]=={"topic":[1]}
    assert path.read_bytes()==before
    with pytest.raises(sqlite3.OperationalError):
        env["build_clusters"](tmp_path/"missing.db",10)
    assert not (tmp_path/"missing.db").exists()
