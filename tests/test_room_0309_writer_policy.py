"""Writer policy stays 60s; warm startup explicitly opts into nonblocking maintenance."""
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
    ("bin/clm_folder_watcher.py", "run_purge_job", "purge_conn"),  # FW v15 SS7: purge left main()
    ("bin/clm_folder_watcher.py", "main", "conn"),
    ("bin/clm_librarian_capture.py", "main", "conn"),
    ("bin/clm_librarian_distill.py", "main", "conn"),
    ("bin/clm_librarian_vector.py", "main", "conn"),
    # z2_ingest is retired; active ingestion uses the guarded input pipeline.
]

@pytest.mark.parametrize("rel,name,variable", CASES)
def test_writer_open_and_effective_timeout(rel,name,variable,tmp_path):
    path=tmp_path/"writer.db"
    sqlite3.connect(path).close()
    fn=function(rel,name)
    opens=[n for n in ast.walk(fn) if isinstance(n,ast.Assign)
           and any(isinstance(t,ast.Name) and t.id==variable for t in n.targets)
           and isinstance(n.value,(ast.Call, ast.IfExp))
           and any(isinstance(c, ast.Call) and ast.unparse(c.func) in {"sqlite3.connect", "connect_writer"}
                   for c in ast.walk(n.value))]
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
    from clm_lib.writer_admission import connect_writer as real_writer
    def writer_connect(*a, **kw):
        calls.append(kw.get("timeout", 5))
        # FW v15 SS3.7 fencing is not this test's subject: what it pins is the 60s
        # writer policy of the open. There is no lease here, and connect_writer fails
        # fast on lock_name-without-lease_identity, so the fencing kwargs are dropped
        # and the real 60s policy is still exercised end to end. The commit-time fence
        # itself is pinned in tests/test_fw_writer_fencing.py, added with this upgrade
        # (at 7d46791 no test referenced lease_identity at all).
        kw.pop("lock_name", None); kw.pop("lease_identity", None)
        return real_writer(*a, **kw)
    env: dict[str,Any]={"sqlite3":SimpleNamespace(connect=connect),"Path":Path,
        "connect_writer":writer_connect, "uri":path.resolve().as_uri()+"?mode=rw",
        "self":SimpleNamespace(db=str(path), job="metadata"), "args":SimpleNamespace(db=path,dry_run=False),
        # FW v15 SS3.7: the fenced opens read these two names, so they must resolve
        # in the isolated exec. _ACTIVE_LEASE is a module global defined at import
        # time (clm_folder_watcher.py:83); "lease" is the Job 3 local the purge open
        # references. The values do not matter to the pin - the writer_connect stub
        # above strips the fencing kwargs - they only have to exist.
        "_ACTIVE_LEASE":None, "lease":SimpleNamespace(identity=None),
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

# Retired llm_backfill and zone_index_repair factories have no live writer contract.

@pytest.mark.parametrize("timeout",[60000,45000])
@pytest.mark.parametrize("schema_ready",[False,True])
def test_startup_inherits_writer_policy_without_overriding(timeout, schema_ready, tmp_path):
    # Cold migration keeps the factory policy; proven-ready maintenance opts
    # into a zero budget at creation, without changing an open connection.
    rel="bin/clm_librarian_api.py"
    node=function(rel,"_prepare_startup_database")
    db=tmp_path/"startup.db"
    db.touch()
    reader=sqlite3.connect(":memory:",timeout=1.5)
    checks=iter([schema_ready,True])
    calls=[]
    writers=[]
    observed=[]
    def connect(**kwargs):
        calls.append(kwargs)
        conn=sqlite3.connect(":memory:",timeout=kwargs.get("timeout",timeout/1000))
        writers.append(conn)
        return conn
    def refresh(conn):
        observed.append(conn.execute("PRAGMA busy_timeout").fetchone()[0])
    env: dict[str,Any]={"closing":closing,"sqlite3":sqlite3,"connect":connect,
        "DB_PATH":db,"connect_readonly":lambda:reader,
        "_api_schema_ready":lambda conn:next(checks),
        "ensure_api_tables":lambda conn:None,"ensure_filter_schema":lambda conn:None,
        "refresh_rule_bridge":refresh,"subzone_taxonomy":lambda conn:None}
    exec(compile(ast.Module(body=[node],type_ignores=[]),str(SOURCE/rel),"exec"),env)
    assert env["_prepare_startup_database"]()==("ready" if schema_ready else "migrated")
    assert calls==([{"timeout":0.0}] if schema_ready else [{}])
    assert observed==([0] if schema_ready else [timeout])
    for conn in [reader,*writers]:
        with pytest.raises(sqlite3.ProgrammingError,match="closed"):conn.execute("SELECT 1")

@pytest.mark.parametrize("rel,name,variable,expected",[
    ("bin/clm_folder_watcher.py","watch_folder","folder_db",30),
    ("bin/clm_folder_watcher.py","main","conn",30),
    ("bin/clm_librarian_distill.py","main","conn",1.5)])
def test_readonly_open_timeout_not_increased(rel,name,variable,expected):
    fn=function(rel,name)
    opening=next(n for n in ast.walk(fn) if isinstance(n,ast.Assign)
        and any(isinstance(t,ast.Name) and t.id==variable for t in n.targets)
        and isinstance(n.value,(ast.Call, ast.IfExp)))
    call = opening.value.body if isinstance(opening.value, ast.IfExp) else opening.value
    assert isinstance(call, ast.Call) and ast.unparse(call.func) == "sqlite3.connect"
    timeout=next(k.value for k in call.keywords if k.arg=="timeout")
    value=eval(compile(ast.Expression(timeout),str(SOURCE/rel),"eval"),
               {"dry_run":True,"args":SimpleNamespace(dry_run=True),"readonly":True})
    assert value==expected
