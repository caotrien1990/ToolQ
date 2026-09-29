"""Writer admission must use 60s; startup must not override the connection policy."""
from __future__ import annotations
import ast
from contextlib import closing
import os
from pathlib import Path
import sqlite3
from types import SimpleNamespace
from typing import Any
import pytest

REPO = next(p for p in Path(__file__).resolve().parents if (p / "pyproject.toml").exists())
SOURCE = Path(os.environ.get("TOOLQ_WRITER_SOURCE", str(REPO)))

def tree(rel):
    return ast.parse((SOURCE / rel).read_text(encoding="utf-8-sig"))

def function(rel, name):
    return next(n for n in ast.walk(tree(rel)) if isinstance(n, ast.FunctionDef) and n.name == name)

# Execute the production connection/open-PRAGMA statements with an actual
# disposable SQLite DB, without running ingestion or reading user files.
CASES = [
    ("qsleep/bin/clm_qnight_common.py", "run_clusters", "conn"),
    ("bin/clm_folder_watcher.py", "watch_folder", "folder_db"),
    ("bin/clm_folder_watcher.py", "main", "purge_conn"),
    ("bin/clm_folder_watcher.py", "main", "conn"),
    ("bin/clm_librarian_capture.py", "main", "conn"),
    ("bin/clm_librarian_distill.py", "main", "conn"),
    ("bin/clm_librarian_vector.py", "main", "conn"),
    ("bin/z2_ingest.py", "main", "conn"),
]

@pytest.mark.parametrize("rel,name,variable", CASES)
def test_writer_open_and_effective_timeout(rel,name,variable,tmp_path):
    path=tmp_path/"writer.db"
    sqlite3.connect(path).close()
    fn=function(rel,name)
    opens=[n for n in ast.walk(fn) if isinstance(n,ast.Assign)
           and any(isinstance(t,ast.Name) and t.id==variable for t in n.targets)
           and isinstance(n.value,ast.Call) and ast.unparse(n.value.func)=="sqlite3.connect"]
    assert len(opens)==1
    opening=opens[0]
    settings=sorted([n for n in ast.walk(fn) if isinstance(n,ast.Expr)
        and isinstance(n.value,ast.Call) and ast.unparse(n.value.func)==variable+".execute"
        and n.value.args and "PRAGMA busy_timeout" in ast.unparse(n.value.args[0])
        and n.lineno>opening.lineno],key=lambda n:n.lineno)
    assert settings
    calls=[]
    def connect(*a,**kw):
        calls.append(kw.get("timeout",5))
        return sqlite3.connect(*a,**kw)
    env: dict[str,Any]={"sqlite3":SimpleNamespace(connect=connect),"Path":Path,
        "self":SimpleNamespace(db=str(path)), "args":SimpleNamespace(db=path,dry_run=False),
        "db_path":path,"DB":str(path),"mode":"rw","dry_run":False,"readonly":False,"target":str(path)}
    code=ast.fix_missing_locations(ast.Module(body=[opening,settings[0]],type_ignores=[]))
    exec(compile(code,str(SOURCE/rel),"exec"),env)
    conn=env[variable]
    try:
        assert calls==[60]
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0]==60000
        conn.execute("CREATE TABLE probe(value)")
        conn.execute("INSERT INTO probe VALUES(1)")
        conn.commit()
    finally: conn.close()

@pytest.mark.parametrize("rel,name",[
    ("bin/clm_llm_backfill.py","connect"),("bin/clm_zone_index_repair.py","connect_database")])
@pytest.mark.parametrize("readonly",[False,True])
def test_maintenance_factory_preserves_read_policy(rel,name,readonly,tmp_path):
    path=tmp_path/"maintenance.db"
    sqlite3.connect(path).close()
    node=function(rel,name)
    env: dict[str,Any]={"sqlite3":sqlite3,"Path":Path,"DB":str(path)}
    exec(compile(ast.Module(body=[node],type_ignores=[]),str(SOURCE/rel),"exec"),env)
    conn=env[name](path,readonly) if name=="connect_database" else env[name](readonly)
    try:
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0]==(30000 if readonly else 60000)
        if readonly:
            with pytest.raises(sqlite3.OperationalError,match="readonly"):
                conn.execute("CREATE TABLE forbidden(value)")
    finally:conn.close()

@pytest.mark.parametrize("timeout",[60000,45000])
def test_startup_inherits_writer_policy_without_overriding(timeout):
    rel="bin/clm_librarian_api.py"
    node=function(rel,"_prepare_startup_database")
    seen=[]
    conn=sqlite3.connect(":memory:",timeout=timeout/1000)
    def probe(c):
        seen.append(c.execute("PRAGMA busy_timeout").fetchone()[0])
        return True
    env: dict[str,Any]={"closing":closing,"sqlite3":sqlite3,"connect":lambda:conn,
        "_api_schema_ready":probe,"refresh_rule_bridge":lambda c:None,
        "subzone_taxonomy":lambda c:None}
    exec(compile(ast.Module(body=[node],type_ignores=[]),str(SOURCE/rel),"exec"),env)
    assert env["_prepare_startup_database"]()=="ready"
    assert seen==[timeout]
    with pytest.raises(sqlite3.ProgrammingError,match="closed"):conn.execute("SELECT 1")

@pytest.mark.parametrize("rel,name,variable,expected",[
    ("bin/clm_folder_watcher.py","watch_folder","folder_db",30),
    ("bin/clm_folder_watcher.py","main","conn",30),
    ("bin/clm_librarian_distill.py","main","conn",1.5)])
def test_readonly_open_timeout_not_increased(rel,name,variable,expected):
    fn=function(rel,name)
    opening=next(n for n in ast.walk(fn) if isinstance(n,ast.Assign)
        and any(isinstance(t,ast.Name) and t.id==variable for t in n.targets)
        and isinstance(n.value,ast.Call) and ast.unparse(n.value.func)=="sqlite3.connect")
    assert isinstance(opening.value,ast.Call)
    timeout=next(k.value for k in opening.value.keywords if k.arg=="timeout")
    value=eval(compile(ast.Expression(timeout),str(SOURCE/rel),"eval"),
               {"dry_run":True,"args":SimpleNamespace(dry_run=True),"readonly":True})
    assert value==expected
