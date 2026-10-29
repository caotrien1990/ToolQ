"""Real graph handler against disposable SQLite only."""
import ast
import json
import re
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]

@pytest.fixture
def graph(tmp_path):
    path=tmp_path/"fixture.db"
    conn=sqlite3.connect(path)
    conn.executescript("""
    CREATE TABLE raw_turns(id INTEGER PRIMARY KEY,writer TEXT,session_id TEXT,zone TEXT,source_type TEXT,user_prompt TEXT,deleted_at TEXT);
    CREATE TABLE distilled_points(id INTEGER PRIMARY KEY,raw_turn_id INTEGER,subject TEXT,point TEXT,deleted_at TEXT);
    CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY,raw_turn_id INTEGER,point_id INTEGER,chunk_text TEXT,deleted_at TEXT);
    CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text);
    """)
    for i in range(1,121):
        z=["OLD","NEW","THIRD"][(i-1)//40]
        conn.execute("INSERT INTO raw_turns VALUES(?,?,?,?,?,?,NULL)",(i,"test",str(i),z,"manual","raw "+str(i)))
        conn.execute("INSERT INTO distilled_points VALUES(?,?,?,?,NULL)",(i,i,"subject "+str(i),"point "+str(i)))
        conn.execute("INSERT INTO rag_chunks VALUES(?,?,?,?,NULL)",(i,i,i,"chunk needle "+str(i)))
        conn.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text) VALUES(?,?)",(i,"chunk needle "+str(i)))
    conn.execute("INSERT INTO raw_turns VALUES(999,'test','raw-only','RAWONLY','manual','raw only',NULL)")
    conn.commit()
    conn.close()
    tree=ast.parse((ROOT/"bin/clm_lib/routes_read.py").read_text(encoding="utf-8"))
    node=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="handle_graph3d")
    helper=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="_graph_label_snip")
    env={"Any":Any,"time":time,"closing":closing,"json":json,"re":re,"_bind_api_globals":lambda:None,
         "connect_readonly":lambda:sqlite3.connect("file:"+str(path)+"?mode=ro",uri=True),
         "clean_space":lambda s:" ".join(str(s).split()),
         "clamp_int":lambda v,d,lo,hi:max(lo,min(hi,int(v if v is not None else d))),
         "log_event":lambda *a:None,"exception_event":lambda *a,**kw:None}
    exec(compile(ast.Module(body=[helper,node],type_ignores=[]),str(ROOT/"bin/clm_lib/routes_read.py"),"exec"),env)
    return env["handle_graph3d"]

def check(result,limit):
    assert result["ok"],result
    assert len(result["nodes"])<=limit
    ids={n["id"] for n in result["nodes"]}
    assert all(l["source"] in ids and l["target"] in ids for l in result["links"])
    return result

def test_all_zones_keep_every_available_type(graph):
    r=check(graph({"limit":60}),60)
    for z in ["OLD","NEW","THIRD"]:
        assert {n["group"] for n in r["nodes"] if n["zone"]==z}=={"raw","dp","rc"},r["counts"]
    assert any(n["zone"]=="RAWONLY" for n in r["nodes"])
    assert r["sampled"] is True

@pytest.mark.parametrize("zone",["OLD","NEW","THIRD"])
def test_zone_has_lineage_not_only_raws(graph,zone):
    r=check(graph({"limit":30,"zone":zone}),30)
    assert {n["group"] for n in r["nodes"]}=={"raw","dp","rc"}
    assert all(n["zone"]==zone for n in r["nodes"])

@pytest.mark.parametrize("limit",[5,7,30,3000,9000])
def test_hard_limit_and_valid_links(graph,limit):
    check(graph({"limit":limit}),min(limit,3000))

def test_query_no_match_never_returns_unfiltered_data(graph):
    r=check(graph({"limit":30,"query":"notfoundtoken"}),30)
    assert r["nodes"]==[] and r["links"]==[]

def test_query_still_includes_selected_lineage(graph):
    r=check(graph({"limit":30,"zone":"OLD","query":"needle"}),30)
    assert {n["group"] for n in r["nodes"]}=={"raw","dp","rc"}

    
@pytest.mark.parametrize("kind",["dp","rc"])
def test_dense_new_zone_cannot_starve_older_zone_children(graph,tmp_path,kind):
    with sqlite3.connect(tmp_path/"fixture.db") as conn:
        for i in range(1000,1100):
            if kind=="dp":
                conn.execute("INSERT INTO distilled_points VALUES(?,?,?,?,NULL)",(i,120,"dense","point"))
                conn.execute("INSERT INTO rag_chunks VALUES(?,?,?,?,NULL)",(i,120,i,"dense chunk"))
            else:
                conn.execute("INSERT INTO rag_chunks VALUES(?,?,?,?,NULL)",(i,120,120,"dense chunk"))
    r=check(graph({"limit":60}),60)
    for z in ["OLD","NEW","THIRD"]:
        assert {n["group"] for n in r["nodes"] if n["zone"]==z}=={"raw","dp","rc"},r["counts"]
