# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""Offline regressions for audit2 backfill, coverage and maintenance reports."""
from __future__ import annotations
import importlib.util
import json
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace
import pytest

BIN = Path(__file__).resolve().parents[1] / "bin"
sys.path.insert(0, str(BIN)) if str(BIN) not in sys.path else None

def fresh(name, path):
    spec = importlib.util.spec_from_file_location(name, BIN / path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

@pytest.fixture
def corpus(tmp_path):
    db = tmp_path / "memory#fixture.db"
    with sqlite3.connect(db) as c:
        c.executescript("""
            CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, source_path TEXT,
                source_line_start INTEGER, source_line_end INTEGER, deleted_at TEXT);
            CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER,
                anchor_symbol TEXT, anchor_provenance TEXT, deleted_at TEXT,
                retrieval_class TEXT);
            INSERT INTO raw_turns VALUES(1,'note.md',2,2,NULL),(2,'mod.py',2,2,NULL);
            INSERT INTO distilled_points VALUES(1,1,NULL,NULL,NULL,'code'),
                (2,2,NULL,NULL,NULL,'code'),(3,2,NULL,NULL,NULL,'code');
        """)
    dto = tmp_path / "dto.json"
    dto.write_text(json.dumps({"dto":"cbm.graph/v1","symbols":[
        {"name":"alpha","qualified_name":"alpha","file":"mod.py","kind":"function",
         "line_start":1,"line_end":5}], "edges":[],
        "provenance":{"index_tool":"test","commit_or_mtime":"1","counts":{}}}))
    return db, dto

def backfill_run(monkeypatch, capsys, corpus, *extra):
    m = fresh("backfill_room_test", "clm_p4_anchor_backfill.py")
    db, dto = corpus
    monkeypatch.setattr(sys, "argv", ["backfill","--db",str(db),"--dto",str(dto),*extra])
    rc = m.main()
    return rc, json.loads(capsys.readouterr().out)

def test_backfill_uri_and_incremental_limit(monkeypatch, capsys, corpus):
    db, _ = corpus
    for _ in range(2):
        rc, report = backfill_run(monkeypatch, capsys, corpus,"--apply","--limit","1")
        assert rc == 0 and report["applied"] == 1
    with sqlite3.connect(db) as c:
        assert c.execute("SELECT count(*) FROM distilled_points WHERE anchor_symbol='alpha'").fetchone()[0] == 2
        assert c.execute("PRAGMA journal_mode").fetchone()[0] == "delete"

def test_backfill_dry_run_cannot_apply(monkeypatch, capsys, corpus):
    with pytest.raises(SystemExit) as e:
        backfill_run(monkeypatch, capsys, corpus,"--apply","--dry-run")
    assert e.value.code == 2

def test_backfill_preserves_concurrent_anchor(monkeypatch, capsys, corpus):
    m = fresh("backfill_room_race", "clm_p4_anchor_backfill.py")
    db, dto = corpus
    def racing(conn, **kw):
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT dp.id point_id, dp.anchor_symbol cur_anchor,"
            "dp.anchor_provenance cur_prov, rt.source_path, rt.source_line_start,"
            "rt.source_line_end FROM distilled_points dp JOIN raw_turns rt "
            "ON rt.id=dp.raw_turn_id WHERE dp.id=2").fetchall()
        with sqlite3.connect(db) as other:
            other.execute("UPDATE distilled_points SET anchor_symbol='newer' WHERE id=2")
        yield from rows
    monkeypatch.setattr(m, "_iter_candidates", racing)
    monkeypatch.setattr(sys,"argv",["backfill","--db",str(db),"--dto",str(dto),"--apply"])
    assert m.main() == 0
    report = json.loads(capsys.readouterr().out)
    with sqlite3.connect(db) as c:
        assert c.execute("SELECT anchor_symbol FROM distilled_points WHERE id=2").fetchone()[0] == "newer"
    assert report["applied"] == 0 and report["race_skipped"] == 1

def test_coverage_rounding_is_not_acceptance():
    m = fresh("coverage_rounding", "clm_anchor_coverage.py")
    rows = [("mod.py",2,"a")]*18999 + [("mod.py",2,"")]*1001
    report = m.evaluate_coverage(rows, {"mod.py":[(1,5)]}, 95.0)
    assert report["eligible_coverage_pct"] == 95.0
    assert report["pass"] is False

def test_coverage_soft_deleted_source_excluded(monkeypatch,capsys,corpus):
    db,dto = corpus
    with sqlite3.connect(db) as c:
        c.execute("UPDATE raw_turns SET deleted_at='now' WHERE id=2")
        c.execute("UPDATE distilled_points SET anchor_symbol='alpha' WHERE raw_turn_id=2")
    m=fresh("coverage_tombstone","clm_anchor_coverage.py")
    assert m.main(["--db",str(db),"--dto",str(dto)]) == 2
    report=json.loads(capsys.readouterr().out)
    assert report["total_code_points"] == 1 and report["status"] == "inconclusive"

def test_maintenance_nested_report_and_failure(monkeypatch, tmp_path):
    m=fresh("maintenance_report","clm_cd_maintenance.py")
    dto=tmp_path/"dto.json"
    dto.write_text("{}")
    rep={"anchored_new":3,"applied":2,"complete":False,"partial_applied":True,
         "reason_histogram":{"ok":3},"errors":["locked"]}
    monkeypatch.setattr(m.subprocess,"run",lambda *a,**k: SimpleNamespace(
        returncode=1,stdout="progress\n"+json.dumps(rep,indent=2),stderr=""))
    report=m.reanchor_missing("test.db",str(dto))
    assert report["anchored_new"] == 3
    assert report["applied"] == 2
    assert report["error"] and report["complete"] is False

def test_maintenance_uses_selected_dto_and_exits_failure(monkeypatch,tmp_path,capsys):
    m=fresh("maintenance_dto","clm_cd_maintenance.py")
    dto=tmp_path/"chosen.json"
    dto.write_text("{}")
    calls=[]
    monkeypatch.setattr(m,"LEDGER",tmp_path/"ledger")
    monkeypatch.setattr(m,"reclassify_legacy",lambda db:0)
    monkeypatch.setattr(m,"reindex_graph",lambda:{"status":"done"})
    monkeypatch.setattr(m,"regenerate_dto",lambda path:calls.append(path) or {"error":"offline"})
    monkeypatch.setattr(m,"reanchor_missing",lambda db,path:{"exit":0,"error":None})
    monkeypatch.setattr(sys,"argv",["maintenance","--db","test.db","--dto",str(dto)])
    rc=m.main()
    assert calls == [str(dto)]
    assert rc != 0

def test_reindex_graph_posts_incremental_index_payload(monkeypatch):
    import urllib.request
    m=fresh("maintenance_reindex_payload","clm_cd_maintenance.py")
    captured={}
    class _Resp:
        def __enter__(self): return self
        def __exit__(self,*a): return False
        def read(self): return json.dumps({"ok":True,"result":{
            "reindexed":3,"deleted":0,"status":"completed"}}).encode("utf-8")
    def fake_urlopen(req,timeout=None):
        captured["url"]=req.full_url
        captured["body"]=json.loads(req.data.decode("utf-8"))
        captured["timeout"]=timeout
        return _Resp()
    monkeypatch.setattr(urllib.request,"urlopen",fake_urlopen)
    out=m.reindex_graph()
    assert captured["url"].endswith("/api/call/cbm_incremental_index")
    assert captured["body"]=={"project_path":m.TOOLA_PROJECT,"scope":"full"}
    assert captured["timeout"]==300
    assert out=={"reindexed":3,"deleted":0,"status":"completed"}

def test_reindex_graph_http_failure_does_not_abort_run(monkeypatch,tmp_path,capsys):
    import urllib.error
    import urllib.request
    m=fresh("maintenance_reindex_failopen","clm_cd_maintenance.py")
    def boom(req,timeout=None):
        raise urllib.error.URLError("connection refused")
    monkeypatch.setattr(urllib.request,"urlopen",boom)
    out=m.reindex_graph()
    assert out["skipped"]=="orchestrator_unreachable"
    # And a main() run whose reindex_graph raises still completes the other jobs.
    dto=tmp_path/"chosen.json"
    dto.write_text("{}")
    seq=[]
    monkeypatch.setattr(m,"LEDGER",tmp_path/"ledger")
    monkeypatch.setattr(m,"reclassify_legacy",lambda db:0)
    def raising(): raise RuntimeError("orch down")
    monkeypatch.setattr(m,"reindex_graph",raising)
    monkeypatch.setattr(m,"regenerate_dto",lambda path:seq.append("regen") or {"symbols":1})
    monkeypatch.setattr(m,"reanchor_missing",lambda db,path:seq.append("anchor") or {"exit":0,"error":None})
    monkeypatch.setattr(sys,"argv",["maintenance","--db","test.db","--dto",str(dto)])
    rc=m.main()
    report=json.loads(capsys.readouterr().out)
    assert seq==["regen","anchor"]
    assert report["reindex_graph"]["error"]
    assert rc==1  # run reports failure, but was NOT aborted: both later jobs ran
