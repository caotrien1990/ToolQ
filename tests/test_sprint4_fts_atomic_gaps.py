"""WHY: inline FTS mirrors and serving filters must survive reuse/revival."""
from __future__ import annotations

import ast
import json
import re
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

import clm_librarian_distill as distill
from clm_lib.writer_admission import connect_writer

ROOT = Path(__file__).resolve().parents[1]


def load_function(rel, name, **namespace):
    tree = ast.parse((ROOT / rel).read_text(encoding="utf-8-sig"))
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    helper = next((n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_graph_label_snip"), None)
    env = {"sqlite3": sqlite3, "Any": Any, "time": time, "closing": closing, **namespace}
    nodes: list[ast.stmt] = [node]
    if helper is not None and name != "_graph_label_snip":
        nodes.insert(0, helper)
        env.update({"json": json, "re": re})
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(ROOT / rel), "exec"), env)
    return env[name]


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "fixture.db"
    conn = connect_writer(path, writer="test.s4")
    conn.executescript("""
    CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, writer TEXT, session_id TEXT,
      zone TEXT, source_type TEXT, user_prompt TEXT, deleted_at TEXT);
    CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER,
      subject TEXT, point TEXT, verify_status TEXT, qwen_verify_status TEXT,
      rag_indexed INTEGER, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT);
    CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER,
      writer TEXT, project TEXT, subject TEXT, subtopic TEXT, chunk_text TEXT,
      tags_json TEXT, aliases_json TEXT, source_path TEXT, source_line_start INTEGER,
      deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT);
    CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY, raw_turn_id INTEGER,
      deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT);
    CREATE TABLE vector_chunks_v2(id INTEGER PRIMARY KEY, raw_turn_id INTEGER,
      deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT);
    CREATE TABLE vector_chunks_semantic(chunk_id INTEGER PRIMARY KEY,
      deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT);
    CREATE TABLE sentinel(value INTEGER);
    CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text,subject,subtopic,tags);
    """)
    yield conn, path
    conn.close()


def seed(conn, ident=1, *, raw_id=None, deleted=False, owner="folder_watcher",
         status="ok", qstatus="ok", mirror=True, text="oldtoken"):
    raw_id = ident if raw_id is None else raw_id
    conn.execute("INSERT OR IGNORE INTO raw_turns VALUES(?, 'test','session','Z1','manual','raw',NULL)", (raw_id,))
    stamp = "2026-01-01" if deleted else None
    who = owner if deleted else None
    conn.execute("INSERT INTO distilled_points VALUES(?,?, 'topic', ?,?,?,0,?,?,NULL)",
                 (ident, raw_id, text, status, qstatus, stamp, who))
    conn.execute("INSERT INTO rag_chunks VALUES(?,?,?,'test','test','topic','sub',?,'tag','alias','source',1,?,?,NULL)",
                 (ident, ident, raw_id, text, stamp, who))
    if mirror:
        conn.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) VALUES(?,?,'topic','sub','tag alias')",
                     (ident, text))
    conn.commit()


def matches(conn, term):
    return [r[0] for r in conn.execute("SELECT rowid FROM rag_chunks_fts WHERE rag_chunks_fts MATCH ?", (term,))]


def revive(conn, ident):
    return load_function("bin/clm_folder_watcher.py", "revive_derived")(conn, ident)


def graph(path, body):
    handler = load_function(
        "bin/clm_lib/routes_read.py", "handle_graph3d",
        _bind_api_globals=lambda: None,
        connect_readonly=lambda: sqlite3.connect(path.as_uri() + "?mode=ro", uri=True),
        clean_space=lambda s: " ".join(str(s).split()),
        clamp_int=lambda v, d, lo, hi: max(lo, min(hi, int(d if v is None else v))),
        log_event=lambda *a: None, exception_event=lambda *a, **kw: None,
    )
    result = handler(body)
    assert result["ok"], result
    return result


@pytest.mark.parametrize("deleted", [False, True])
@pytest.mark.parametrize("mirror", [False, True])
def test_reuse_updates_match_without_rebuild(db, deleted, mirror):
    conn, _ = db
    seed(conn, deleted=deleted, mirror=mirror)
    assert distill._reuse_existing_chunk(conn, 1, "newtoken")
    conn.commit()
    assert matches(conn, "newtoken") == [1]
    assert matches(conn, "oldtoken") == []
    assert conn.execute("SELECT rag_indexed FROM distilled_points").fetchone() == (1,)
    assert conn.execute("SELECT deleted_at FROM rag_chunks").fetchone() == (None,)
    assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)


def test_reuse_fts_failure_rolls_back_even_if_caller_catches(db):
    conn, path = db
    seed(conn)
    # A dropped mirror simulates a schema/FTS failure before sync. The caller
    # catches it and commits unrelated work: the old chunk/flag must remain.
    conn.execute("DROP TABLE rag_chunks_fts")
    conn.commit()
    conn.execute("INSERT INTO sentinel VALUES(7)")
    with pytest.raises(sqlite3.Error):
        distill._reuse_existing_chunk(conn, 1, "newtoken")
    conn.commit()
    with sqlite3.connect(path) as check:
        assert check.execute("SELECT chunk_text FROM rag_chunks").fetchone() == ("oldtoken",)
        assert check.execute("SELECT rag_indexed FROM distilled_points").fetchone() == (0,)
        assert check.execute("SELECT value FROM sentinel").fetchone() == (7,)


@pytest.mark.parametrize("mirror", [False, True])
def test_revive_restores_missing_mirror_idempotently(db, mirror):
    conn, _ = db
    seed(conn, deleted=True, mirror=mirror)
    seed(conn, 2, raw_id=1, deleted=True, owner="manual", mirror=False, text="privateword")
    assert revive(conn, 1) == 2
    assert revive(conn, 1) == 0
    conn.commit()
    assert matches(conn, "oldtoken") == [1]
    assert matches(conn, "privateword") == []
    assert conn.execute("SELECT deleted_by FROM rag_chunks WHERE id=2").fetchone() == ("manual",)


def test_revive_fts_failure_cannot_commit_partial_revival(db):
    conn, _ = db
    seed(conn, deleted=True, mirror=False)
    conn.execute("DROP TABLE rag_chunks_fts")
    conn.commit()
    conn.execute("INSERT INTO sentinel VALUES(8)")
    with pytest.raises(sqlite3.Error):
        revive(conn, 1)
    conn.commit()
    assert conn.execute("SELECT deleted_by FROM rag_chunks").fetchone() == ("folder_watcher",)
    assert conn.execute("SELECT deleted_by FROM distilled_points").fetchone() == ("folder_watcher",)
    assert conn.execute("SELECT value FROM sentinel").fetchone() == (8,)


@pytest.mark.parametrize("column", ["verify_status", "qwen_verify_status"])
@pytest.mark.parametrize("status", ["quarantine", "rejected"])
def test_graph_query_cannot_select_raw_from_hidden_point(db, column, status):
    conn, path = db
    seed(conn, status=status if column == "verify_status" else "ok",
         qstatus=status if column == "qwen_verify_status" else "ok", text="hiddenword")
    assert graph(path, {"query": "hiddenword"})["nodes"] == []


@pytest.mark.parametrize("body", [{"limit": 30}, {"limit": 30, "zone": "Z1"}, {"query": "needle", "limit": 30}])
@pytest.mark.parametrize("column", ["verify_status", "qwen_verify_status"])
def test_graph_never_expands_quarantined_sibling(db, body, column):
    conn, path = db
    seed(conn, text="needle")
    seed(conn, 2, raw_id=1, status="quarantine" if column == "verify_status" else "ok",
         qstatus="quarantine" if column == "qwen_verify_status" else "ok", text="hiddenword")
    result = graph(path, body)
    ids = {n["id"] for n in result["nodes"]}
    assert {"r1", "d1", "c1"} <= ids
    assert not {"d2", "c2"} & ids
    assert all(e["source"] in ids and e["target"] in ids for e in result["links"])


@pytest.mark.parametrize("column", ["verify_status", "qwen_verify_status"])
@pytest.mark.parametrize("status", ["quarantine", "rejected"])
def test_cli_search_excludes_nonservable_points(db, column, status):
    conn, _ = db
    seed(conn, text="needle")
    seed(conn, 2, status=status if column == "verify_status" else "ok",
         qstatus=status if column == "qwen_verify_status" else "ok", text="needle")
    assert [r["id"] for r in distill.search(conn, "needle", 10)] == [1]


@pytest.mark.parametrize("operation", ["reuse", "revive"])
def test_mirror_stays_inside_caller_transaction(db, operation):
    conn, path = db
    seed(conn, deleted=operation == "revive", mirror=operation != "revive")
    if operation == "reuse":
        distill._reuse_existing_chunk(conn, 1, "newtoken")
    else:
        revive(conn, 1)
    assert conn.in_transaction
    # Releasing the local savepoint must not commit a caller's transaction.
    with sqlite3.connect(path) as observer:
        assert matches(observer, "newtoken") == []
        if operation == "revive":
            assert observer.execute("SELECT deleted_at FROM rag_chunks").fetchone()[0] is not None
    conn.rollback()
    assert conn.execute("SELECT rag_indexed FROM distilled_points").fetchone() == (0,)
    assert matches(conn, "newtoken") == []
    if operation == "revive":
        assert matches(conn, "oldtoken") == []
        assert conn.execute("SELECT deleted_at FROM rag_chunks").fetchone()[0] is not None
