"""IN110 clone queue: schema gate, durable states and immutable captured content."""
from __future__ import annotations
import os
from pathlib import Path
import sqlite3
import sys
import pytest
REPO=next(p for p in Path(__file__).resolve().parents if (p/"pyproject.toml").exists())
SOURCE=Path(os.environ.get("TOOLQ_INPUT_SOURCE",str(REPO)))
sys.path.insert(0,str(SOURCE/"bin"))
from clm_lib import input_pipeline as ip
assert Path(ip.__file__).resolve()==(SOURCE/"bin/clm_lib/input_pipeline.py").resolve()

@pytest.fixture
def conn(tmp_path):
    c=sqlite3.connect(tmp_path/"clone.db")
    ip.apply_schema(c)
    yield c
    c.close()

def test_missing_schema_fails_without_creating_tables():
    with sqlite3.connect(":memory:") as c:
        before=c.execute("SELECT name FROM sqlite_master").fetchall()
        with pytest.raises(RuntimeError,match="SCHEMA_REQUIRED"):
            ip.submit(c,{"source_type":"manual_text","zone":"Z1","content":"hello"})
        assert c.execute("SELECT name FROM sqlite_master").fetchall()==before

@pytest.mark.parametrize("kind",["manual_text","clipboard","url","chat","code"])
def test_text_ingresses_durable_done_receipt(conn,kind):
    body={"source_type":kind,"zone":"Z1","content":"hello","source_path":"https://example.test/doc" if kind=="url" else "a.py"}
    queued=ip.handle(conn,body,lambda p:{"ok":True})
    job=queued["job_id"]
    assert queued["state"]=="queued" and not conn.in_transaction
    ran=[]
    result=ip.run_job(conn,job,lambda p:ran.append(p) or {"ok":True,"inserted":1})
    assert result["state"]=="done" and result["receipt"]["inserted"]==1
    assert len(ran)==1
    assert ip.run_job(conn,job,lambda p:pytest.fail("must not replay done"))["state"]=="done"
    assert ip.submit(conn,{**body,"session_id":"another"})["duplicate"] is True

def test_zone_is_part_of_job_identity(conn):
    body={"source_type":"manual_text","zone":"Z1","content":"hello"}
    one=ip.submit(conn,body)
    two=ip.submit(conn,{**body,"zone":"Z2"})
    assert one["job_id"]!=two["job_id"]

def test_failed_retry_and_cancel_are_state_checked(conn):
    body={"source_type":"clipboard","zone":"Z1","content":"hello"}
    job=ip.submit(conn,body)["job_id"]
    conn.commit()
    assert ip.run_job(conn,job,lambda p:{"ok":False,"error":"transient"})["state"]=="failed"
    assert ip.transition(conn,job,"retry")["state"]=="queued"
    assert ip.transition(conn,job,"cancel")["state"]=="cancelled"
    conn.commit()
    assert ip.run_job(conn,job,lambda p:pytest.fail("cancelled"))["state"]=="cancelled"
    with pytest.raises(ValueError,match="STATE_CONFLICT"):
        ip.transition(conn,job,"retry")

def test_file_snapshot_survives_source_change(conn,tmp_path):
    path=tmp_path/"a.txt"
    path.write_text("old exact content",encoding="utf-8")
    job=ip.submit(conn,{"source_type":"file","path":str(path),"zone":"Z1"})["job_id"]
    conn.commit()
    path.write_text("new content",encoding="utf-8")
    received=[]
    ip.run_job(conn,job,lambda p:received.append(p) or {"ok":True})
    assert received[0]["content"]=="old exact content"

def test_folder_and_unsupported_parsers_are_explicit(conn,tmp_path):
    folder=tmp_path/"docs"
    folder.mkdir()
    (folder/"a.txt").write_text("hello",encoding="utf-8")
    (folder/"b.pdf").write_bytes(b"%PDF-1.7")
    (folder/"c.png").write_bytes(b"image")
    result=ip.handle(conn,{"source_type":"folder","path":str(folder),"zone":"Z1"},lambda p:{"ok":True})
    assert len(result["jobs"])==3 and result["rejected"]==2
    assert {j["state"] for j in result["jobs"]}=={"queued","rejected"}
    assert all("PARSER_UNAVAILABLE" in j["error"] for j in result["jobs"] if j["state"]=="rejected")

def test_api_and_watcher_have_real_flagged_call_sites():
    import ast
    route=ast.parse((SOURCE/"bin/clm_lib/routes_write.py").read_text(encoding="utf-8-sig"))
    wrapper=next(n for n in route.body if isinstance(n,ast.FunctionDef) and n.name=="handle_ingest_path")
    calls=[ast.unparse(n.func) for n in ast.walk(wrapper) if isinstance(n,ast.Call)]
    assert "contract_enabled" in calls and "input_pipeline.handle" in calls and "_handle_ingest_path_legacy" in calls
    watcher=ast.parse((SOURCE/"bin/clm_folder_watcher.py").read_text(encoding="utf-8-sig"))
    for name in ("ingest_file","replace_file_atomic"):
        fn=next(n for n in watcher.body if isinstance(n,ast.FunctionDef) and n.name==name)
        assert any(isinstance(n,ast.Call) and ast.unparse(n.func)=="contract_enabled" for n in ast.walk(fn))

def route_wrapper(tmp_path, received):
    import ast
    tree=ast.parse((SOURCE/"bin/clm_lib/routes_write.py").read_text(encoding="utf-8-sig"))
    fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="handle_ingest_path")
    db=tmp_path/"route.db"
    c=sqlite3.connect(db)
    ip.apply_schema(c)
    c.close()
    def legacy(body,**kwargs):
        received.append((body,kwargs))
        return {"ok":True,"inserted":1}
    scope={"Any":object,"DB_PATH":db,"_bind_api_globals":lambda:None,
           "_handle_ingest_path_legacy":legacy,"_connect_db_path":sqlite3.connect,
           "_structured_ingest_error":lambda message,name:{"ok":False,"error_name":name}}
    exec(compile(ast.Module(body=[fn],type_ignores=[]),"route-wrapper","exec"),scope)
    return scope["handle_ingest_path"]

def test_route_flag_off_unchanged(monkeypatch,tmp_path):
    monkeypatch.setenv("CLM_INPUT_CONTRACT","0")
    received=[]
    route=route_wrapper(tmp_path,received)
    body={"source_type":"old-custom"}
    assert route(body)=={"ok":True,"inserted":1}
    assert received==[(body,{})]

def test_route_flag_on_submit_run_passes_validated_snapshot(monkeypatch,tmp_path):
    monkeypatch.setenv("CLM_INPUT_CONTRACT","1")
    received=[]
    route=route_wrapper(tmp_path,received)
    path=tmp_path/"note.txt"
    path.write_text("captured version",encoding="utf-8")
    job=route({"source_type":"file","path":str(path),"zone":"Z1"})
    assert job["state"]=="queued" and not received
    path.write_text("later change",encoding="utf-8")
    done=route({"action":"run","job_id":job["job_id"]})
    assert done["state"]=="done"
    assert received[0][1]["_validated_file"]["content"]=="captured version"


def test_code_flags_feed_saved_ingress_artifacts(conn,tmp_path,monkeypatch):
    monkeypatch.setenv("CLM_SYMBOL_CHUNK","1")
    monkeypatch.setenv("CLM_CODE_GRAPH","1")
    path=tmp_path/"mod.py"
    path.write_text("def alpha():\n    return beta()\ndef beta():\n    return 1\n".replace("\n", "\n"),encoding="utf-8")
    result=ip.normalize({"source_type":"file","path":str(path),"zone":"Z1"})
    assert result["symbol_chunks"][0]["source_sha256"]
    assert any(e["target_qualname"]=="mod.beta" for e in result["code_graph"]["edges"])


def test_recovery_requires_expired_exact_owner(conn):
    job=ip.submit(conn,{"source_type":"manual_text","zone":"Z1","content":"x"})["job_id"]
    conn.execute("UPDATE input_requests SET state='running',owner='abandoned',updated_at=100 WHERE job_id=?",(job,))
    conn.commit()
    for owner,stamp in [("wrong",1000),("abandoned",200)]:
        with pytest.raises(ValueError,match="RECOVERY_CONFLICT"):
            ip.recover_job(conn,job,owner,now=stamp)
    recovered=ip.recover_job(conn,job,"abandoned",now=1000)
    assert recovered["state"]=="failed" and recovered["error"]=="INPUT_OWNER_ABANDONED"
    ip.transition(conn,job,"retry")
    conn.commit()
    assert ip.run_job(conn,job,lambda p:{"ok":True})["state"]=="done"
    with pytest.raises(ValueError,match="RECOVERY_CONFLICT"):
        ip.recover_job(conn,job,"abandoned",now=2000)


def test_consumer_changes_rollback_with_receipt_failure(conn):
    conn.execute("CREATE TABLE changes(value TEXT)")
    conn.commit()
    job=ip.handle(conn,{"source_type":"manual_text","zone":"Z1","content":"x"},lambda p:{})["job_id"]
    def consume(payload):
        conn.execute("INSERT INTO changes VALUES('must rollback')")
        return {"ok":True,"bad":float("nan")}
    assert ip.run_job(conn,job,consume)["state"]=="failed"
    assert conn.execute("SELECT value FROM changes").fetchall()==[]


def test_file_revert_is_new_job_and_old_queued_version_cannot_overwrite(conn,tmp_path):
    path=tmp_path/"version.txt"
    body={"source_type":"file","path":str(path),"zone":"Z1"}
    path.write_text("version A",encoding="utf-8")
    first=ip.handle(conn,body,lambda p:{})["job_id"]
    assert ip.run_job(conn,first,lambda p:{"ok":True})["state"]=="done"
    path.write_text("version B",encoding="utf-8")
    second=ip.handle(conn,body,lambda p:{})["job_id"]
    path.write_text("version A",encoding="utf-8")
    third=ip.handle(conn,body,lambda p:{})["job_id"]
    assert third!=first
    result=ip.run_job(conn,second,lambda p:pytest.fail("superseded version must not write"))
    assert result["state"]=="failed" and result["error"]=="INPUT_SUPERSEDED"
    assert ip.run_job(conn,third,lambda p:{"ok":True})["state"]=="done"


def test_atomic_receipt_with_real_ingest(monkeypatch,tmp_path):
    from test_p2in02_file_replacement import load
    api=load("input_atomic_api","clm_librarian_api.py")
    route=load("input_atomic_route","clm_lib/routes_write.py")
    db=tmp_path/"atomic.db"
    with sqlite3.connect(db) as c:
        api.ensure_schema(c)
        ip.apply_schema(c)
        c.execute("INSERT INTO zones(name,created_at) VALUES('Z1','now')")
    monkeypatch.setattr(api,"DB_PATH",db)
    monkeypatch.setattr(api,"_register_job",lambda *a,**k:None)
    monkeypatch.setattr(route,"_active_api_module",lambda:api)
    route._bind_api_globals()
    monkeypatch.setenv("CLM_INPUT_CONTRACT","1")
    path=tmp_path/"real.txt"
    path.write_text("old",encoding="utf-8")
    body={"source_type":"file","path":str(path),"zone":"Z1"}
    first=route.handle_ingest_path(body)
    assert route.handle_ingest_path({"action":"run","job_id":first["job_id"]})["state"]=="done"
    path.write_text("new",encoding="utf-8")
    second=route.handle_ingest_path(body)
    original=route._handle_ingest_path_legacy
    def broken(*args,**kwargs):
        result=original(*args,**kwargs)
        assert result["ok"]
        return {**result,"invalid_receipt":float("nan")}
    monkeypatch.setattr(route,"_handle_ingest_path_legacy",broken)
    assert route.handle_ingest_path({"action":"run","job_id":second["job_id"]})["state"]=="failed"
    with sqlite3.connect(db) as c:
        assert c.execute("SELECT user_prompt FROM raw_turns WHERE deleted_at IS NULL").fetchall()==[("old",)]
        assert c.execute("SELECT user_prompt FROM raw_turns WHERE user_prompt='new'").fetchall()==[]

def test_watcher_queue_drains_into_same_clone(monkeypatch,tmp_path):
    from test_p2in02_file_replacement import load
    from clm_lib import routes_write
    api=load("input_watcher_api","clm_librarian_api.py")
    watcher=load("input_watcher","clm_folder_watcher.py")
    db=tmp_path/"watcher.db"
    with sqlite3.connect(db) as c:
        api.ensure_schema(c)
        ip.apply_schema(c)
        c.execute("INSERT INTO zones(name,created_at) VALUES('Z1','now')")
    # Deliberately leave API DB_PATH pointed elsewhere: the writer must use
    # the clone explicitly owned by watch_folder, never the default database.
    monkeypatch.setattr(api,"DB_PATH",tmp_path/"must-not-create.db")
    monkeypatch.setattr(api,"_register_job",lambda *a,**k:None)
    monkeypatch.setattr(routes_write,"_active_api_module",lambda:api)
    path=tmp_path/"watch.txt"
    path.write_text("watch version one",encoding="utf-8")
    monkeypatch.setenv("CLM_INPUT_CONTRACT","1")
    with sqlite3.connect(db) as c:
        first=watcher._process_contract_file(c,db,str(path),"Z1",None,"watch")
        assert first["state"]=="done"
        second=watcher._process_contract_file(c,db,str(path),"Z1",None,"watch")
        assert second["duplicate"] is True
        path.write_text("watch version two",encoding="utf-8")
        assert watcher._process_contract_file(c,db,str(path),"Z1",None,"watch")["state"]=="done"
        assert c.execute("SELECT user_prompt FROM raw_turns WHERE deleted_at IS NULL").fetchall()==[("watch version two",)]
    assert not (tmp_path/"must-not-create.db").exists()

def test_recovery_cannot_steal_active_writer(tmp_path):
    import threading
    db=tmp_path/"active.db"
    with sqlite3.connect(db) as c:
        ip.apply_schema(c)
        job=ip.handle(c,{"source_type":"manual_text","zone":"Z1","content":"active"},lambda p:{})["job_id"]
    entered=threading.Event()
    release=threading.Event()
    outcomes=[]
    def worker():
        with sqlite3.connect(db) as c:
            def consume(payload):
                c.execute("UPDATE input_requests SET updated_at=1 WHERE job_id=?",(job,))
                entered.set()
                assert release.wait(3)
                return {"ok":True}
            outcomes.append(ip.run_job(c,job,consume))
    thread=threading.Thread(target=worker)
    thread.start()
    try:
        assert entered.wait(3)
        with sqlite3.connect(db,timeout=0.02) as c:
            owner=ip.status(c,job)["owner"]
            with pytest.raises(sqlite3.OperationalError,match="locked"):
                ip.recover_job(c,job,owner,now=1e12)
    finally:
        release.set()
        thread.join(3)
    assert not thread.is_alive() and outcomes[0]["state"]=="done"
    with sqlite3.connect(db) as c:
        with pytest.raises(ValueError,match="RECOVERY_CONFLICT"):
            ip.recover_job(c,job,owner,now=1e12)


def test_own_child_crash_rolls_back_then_recovers(tmp_path):
    import subprocess
    db=tmp_path/"child-clone.db"
    with sqlite3.connect(db) as c:
        ip.apply_schema(c)
        c.execute("CREATE TABLE child_effect(value TEXT)")
        c.commit()
        job=ip.handle(c,{"source_type":"manual_text","zone":"Z1","content":"crash"},lambda p:{})["job_id"]
    script="\n".join([
        "import os,sqlite3",
        "from clm_lib import input_pipeline as ip",
        "from pathlib import Path",
        "assert Path(ip.__file__).resolve() == Path("+repr(str(SOURCE.resolve()/"bin/clm_lib/input_pipeline.py"))+")",
        "c=sqlite3.connect("+repr(str(db))+")",
        "def consume(payload):",
        "    c.execute(\"INSERT INTO child_effect VALUES('uncommitted')\")",
        "    os._exit(72)",
        "ip.run_job(c,"+repr(job)+",consume)",
    ])
    child_env = dict(os.environ)
    child_env["PYTHONPATH"] = os.pathsep.join(
        [str(SOURCE.resolve() / "bin"), str(SOURCE.resolve())]
    )
    child=subprocess.run([sys.executable,"-c",script],capture_output=True,timeout=8,
                         env=child_env,cwd=tmp_path)
    assert child.returncode==72,child.stderr
    with sqlite3.connect(db) as c:
        current=ip.status(c,job)
        assert current["state"]=="running"
        assert c.execute("SELECT value FROM child_effect").fetchall()==[]
        recovered=ip.recover_job(c,job,current["owner"],now=current["updated_at"]+301)
        assert recovered["state"]=="failed"
        ip.transition(c,job,"retry")
        c.commit()
        def finish(payload):
            c.execute("INSERT INTO child_effect VALUES('committed')")
            return {"ok":True}
        assert ip.run_job(c,job,finish)["state"]=="done"
        assert c.execute("SELECT value FROM child_effect").fetchall()==[("committed",)]

def test_queued_a_b_a_keeps_latest_revision(conn,tmp_path):
    path=tmp_path/"rapid.txt"
    body={"source_type":"file","path":str(path),"zone":"Z1"}
    ids=[]
    for text in ["A","B","A"]:
        path.write_text(text,encoding="utf-8")
        ids.append(ip.handle(conn,body,lambda p:{})["job_id"])
    assert len(set(ids))==3
    for job in ids[:2]:
        assert ip.run_job(conn,job,lambda p:pytest.fail("obsolete"))["error"]=="INPUT_SUPERSEDED"
    assert ip.run_job(conn,ids[2],lambda p:{"ok":True})["state"]=="done"


def test_two_producers_only_enqueue_one_revision(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    db=tmp_path/"producers.db"
    with sqlite3.connect(db) as c:
        ip.apply_schema(c)
    def enqueue(index):
        with sqlite3.connect(db,timeout=2) as c:
            return ip.handle(c,{"source_type":"manual_text","zone":"Z1","content":"same"},lambda p:{})["job_id"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        ids=list(pool.map(enqueue,range(2)))
    assert ids[0]==ids[1]
