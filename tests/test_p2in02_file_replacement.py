"""Complete-file replacement is atomic, occurrence-aware and zone-scoped."""
import importlib.util
import sqlite3
import sys
from pathlib import Path

import pytest

from tests.helpers.ingest_load import ROOT, load


@pytest.fixture
def env(tmp_path):
    api = load("p2in02_api", "clm_librarian_api.py")
    route = load("p2in02_routes", "clm_lib/routes_write.py")
    watcher = load("p2in02_watcher", "clm_folder_watcher.py")
    db = tmp_path / "fixture.db"
    with sqlite3.connect(db) as c:
        api.ensure_schema(c)
        c.executemany("INSERT INTO zones(name,created_at) VALUES(?,'now')", [("Z1",), ("Z2",)])
    api.DB_PATH = db
    api._register_job = lambda *a, **k: None
    route._active_api_module = lambda: api
    route._bind_api_globals()
    # Explicit small chunks exercise duplicate occurrences without a large fixture.
    api._chunk_text_for_ingest = lambda text: [
        {"content": part, "line_start": idx + 1, "line_end": idx + 1}
        for idx, part in enumerate(text.splitlines()) if part.strip()
    ]
    watcher.chunk_text = lambda text: [
        (part, idx + 1, idx + 1) for idx, part in enumerate(text.splitlines()) if part.strip()
    ]
    folder = tmp_path / "source"
    folder.mkdir()
    path = folder / "notes.txt"
    return api, route, watcher, db, path


def rows(db, sql, args=()):
    with sqlite3.connect(db) as c:
        return c.execute(sql, args).fetchall()


def live(db, path, zone="Z1", writer="A"):
    return rows(db, "SELECT id,user_prompt FROM raw_turns WHERE source_path=? AND zone=? AND writer=? AND deleted_at IS NULL ORDER BY turn_index,id", (str(path), zone, writer))


@pytest.mark.parametrize("kind", ["file", "folder"])
def test_api_replaces_three_chunks_and_empty_snapshot(env, kind):
    _, route, _, db, path = env
    body = {"source_type": kind, "path": str(path if kind == "file" else path.parent), "zone": "Z1"}
    path.write_text("old one\nold two\nold three", encoding="utf-8")
    assert route.handle_ingest_path(body)["ok"]
    original = live(db, path)
    assert len(original) == 3
    with sqlite3.connect(db) as c:
        c.execute("INSERT INTO distilled_points(id,raw_turn_id,point,created_at) VALUES(1,?,'old evidence','now')", (original[0][0],))
        c.execute("INSERT INTO rag_chunks(id,point_id,raw_turn_id,chunk_text,created_at) VALUES(1,1,?,'old evidence','now')", (original[0][0],))
        c.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text) VALUES(1,'old evidence')")
    assert route.handle_ingest_path(dict(body, zone="Z2"))["ok"]
    other = live(db, path, "Z2")
    path.write_text("new one", encoding="utf-8")
    assert route.handle_ingest_path(body)["ok"]
    assert [r[1] for r in live(db, path)] == ["new one"]
    assert live(db, path, "Z2") == other
    assert all(rows(db, "SELECT deleted_at FROM raw_turns WHERE id=?", (rid,))[0][0] for rid, _ in original)
    assert rows(db, "SELECT deleted_at IS NOT NULL FROM rag_chunks") == [(1,)]
    assert rows(db, "SELECT rowid FROM rag_chunks_fts") == []
    path.write_text("", encoding="utf-8")
    assert route.handle_ingest_path(body)["ok"]
    assert live(db, path) == []
    assert live(db, path, "Z2") == other


@pytest.mark.parametrize("kind", ["file", "folder"])
def test_api_repeated_hash_reduces_occurrences_and_rejected_file_keeps_old(env, kind):
    _, route, _, db, path = env
    body = {"source_type": kind, "path": str(path if kind == "file" else path.parent), "zone": "Z1"}
    path.write_text("same\nsame\nsame", encoding="utf-8")
    assert route.handle_ingest_path(body)["ok"]
    path.write_text("same", encoding="utf-8")
    assert route.handle_ingest_path(body)["ok"]
    assert len(live(db, path)) == 1
    prior = live(db, path)
    path.write_bytes(b"invalid\x00binary")
    route.handle_ingest_path(body)
    assert live(db, path) == prior


@pytest.mark.parametrize("kind", ["file", "folder"])
def test_api_retire_failure_rolls_back_new_and_old_chunks(env, kind):
    _, route, _, db, path = env
    body = {"source_type": kind, "path": str(path if kind == "file" else path.parent), "zone": "Z1"}
    path.write_text("old one\nold two", encoding="utf-8")
    route.handle_ingest_path(body)
    prior = live(db, path)
    original = route._retire_stale_file_chunks
    def fail(*a, **k):
        original(*a, **k)
        raise RuntimeError("retirement interrupted")
    route._retire_stale_file_chunks = fail
    path.write_text("replacement", encoding="utf-8")
    with pytest.raises(RuntimeError, match="retirement interrupted"):
        route.handle_ingest_path(body)
    assert live(db, path) == prior
    assert rows(db, "SELECT id FROM raw_turns WHERE user_prompt='replacement'") == []


def test_retire_scopes_writer_file_zone_and_empty_keep(env):
    api, route, watcher, db, path = env
    with sqlite3.connect(db) as c:
        watcher.ingest_file(c, str(path), "Z1", None, "test", content="old", writer="A")
        watcher.ingest_file(c, str(path), "Z1", None, "test", content="old", writer="B")
        watcher.ingest_file(c, str(path) + ".other", "Z1", None, "test", content="old")
        rid = c.execute("SELECT id FROM raw_turns WHERE writer='A' AND source_path=?", (str(path),)).fetchone()[0]
        api._upsert_zone_index(c, rid, "Z2", None, "now")
        assert route._retire_stale_file_chunks(c, writer="A", source_type="file", source_path=str(path), zone="Z1", keep_hashes=set(), now="later") == 1
        assert c.execute("SELECT zone,deleted_at FROM raw_turns WHERE id=?", (rid,)).fetchone() == ("Z2", None)
        assert c.execute("SELECT zone FROM zone_index WHERE raw_turn_id=?", (rid,)).fetchall() == [("Z2",)]
        assert route._retire_stale_file_chunks(c, writer="A", source_type="manual_text", source_path=str(path), zone="Z2", keep_hashes=set(), now="later") == 0
    assert len(live(db, path, writer="B")) == 1
    assert len(live(db, str(path) + ".other")) == 1


def test_watcher_occurrences_reorder_cross_zone_and_empty(env):
    _, _, w, db, path = env
    with sqlite3.connect(db) as c:
        assert w.ingest_file(c, str(path), "Z1", None, "test", content="one\ntwo\none") == 3
        assert w.ingest_file(c, str(path), "Z2", None, "test", content="one\ntwo\none") == 3
        assert w.ingest_file(c, str(path), "Z1", None, "test", content="other writer", writer="B") == 1
        assert w.replace_file_atomic(c, str(path), "Z1", None, "test", "two\none\ntwo") == 1
        assert [r[0] for r in c.execute("SELECT user_prompt FROM raw_turns WHERE zone='Z1' AND writer='A' AND deleted_at IS NULL ORDER BY turn_index")] == ["two", "one", "two"]
        assert w.replace_file_atomic(c, str(path), "Z1", None, "test", "one") == 0
        assert w.replace_file_atomic(c, str(path), "Z1", None, "test", "") == 0
    assert live(db, path) == []
    assert len(live(db, path, "Z2")) == 3
    assert len(live(db, path, writer="B")) == 1


def test_api_then_watcher_reuses_same_zone_identity(env):
    _, route, w, db, path = env
    path.write_text("same", encoding="utf-8")
    assert route.handle_ingest_path({"source_type": "file", "path": str(path), "zone": "Z1"})["ok"]
    prior = live(db, path)
    with sqlite3.connect(db) as c:
        assert w.ingest_file(c, str(path), "Z1", None, "test", content="same") == 0
        assert w.replace_file_atomic(c, str(path), "Z1", None, "test", "same") == 0
    assert live(db, path) == prior
