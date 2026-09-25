"""Independent temporary-SQLite fixtures for Room 0309 filter-event tests."""
from __future__ import annotations

import importlib.util
import json
import sqlite3
import time
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
TABLES = (
    "raw_turns",
    "distilled_points",
    "rag_chunks",
    "vector_chunks",
    "vector_chunks_v2",
    "vector_chunks_semantic",
)


def _schema_module(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "bin"))
    from clm_lib import schema

    return schema


def _load_routes_write() -> Any:
    path = ROOT / "bin" / "clm_lib" / "routes_write.py"
    spec = importlib.util.spec_from_file_location("room_filter_events", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _seed_lineage(connection: sqlite3.Connection):
    now = "2026-07-25T00:00:00Z"
    connection.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,"
        "source_line_end,turn_index,user_prompt,assistant_response,prompt_sha256,"
        "response_sha256,content_hash,created_at,zone) "
        "VALUES('codex','s','p','f',1,2,1,'q','a','p','r','h',?,'Z4')",
        (now,),
    )
    raw_id = connection.execute("SELECT id FROM raw_turns").fetchone()[0]
    connection.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(?,?,?, ?,1)",
        (raw_id, "s", "point", now),
    )
    point_id = connection.execute("SELECT id FROM distilled_points").fetchone()[0]
    connection.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,?,?,?,?,?,?)",
        (point_id, raw_id, "codex", "s", "s", "chunk", now),
    )
    chunk_id = connection.execute("SELECT id FROM rag_chunks").fetchone()[0]
    for table, model in (("vector_chunks", "m1"), ("vector_chunks_v2", "m2")):
        connection.execute(
            f"INSERT INTO {table}(chunk_id,point_id,raw_turn_id,model,dim,vector_blob,"
            "text_sha256,created_at) VALUES(?,?,?,?,1,?,?,?)",
            (chunk_id, point_id, raw_id, model, b"0", "x", now),
        )
    connection.execute(
        "INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) "
        "VALUES(?,?,?,1,'sem',?)",
        (chunk_id, point_id, b"0", now),
    )
    connection.execute(
        "INSERT INTO zone_index(raw_turn_id,zone,ingested_at) VALUES(?,?,?)",
        (raw_id, "Z4", now),
    )
    return raw_id, point_id, chunk_id


@pytest.fixture
def env(tmp_path, monkeypatch):
    schema = _schema_module(monkeypatch)
    db = tmp_path / "events.db"
    with closing(sqlite3.connect(db)) as connection:
        schema.ensure_schema(connection)
        ids = _seed_lineage(connection)
        connection.execute("INSERT INTO zones(name,created_at) VALUES('Z4','now')")
        connection.execute("UPDATE distilled_points SET rag_indexed=1")
        connection.execute(
            "INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) "
            "VALUES(1,'chunk','s','','')"
        )
        connection.commit()

    mod = _load_routes_write()
    opened = []

    def connect():
        opened_connection = sqlite3.connect(db)
        opened_connection.row_factory = sqlite3.Row
        opened.append(opened_connection)
        return opened_connection

    mod._bind_api_globals = lambda: None
    mod.connect = connect
    mod.ensure_filter_schema = lambda connection: None
    mod._begin_immediate_with_retry = lambda connection: connection.execute("BEGIN IMMEDIATE")
    mod.time, mod.json, mod.uuid = time, json, uuid
    mod.utc_now = lambda: datetime.now(timezone.utc).isoformat()
    mod.norm_actor = mod.clean_space = lambda value: str(value or "")
    mod.quote_ident = lambda value: '"' + value + '"'
    mod.log_event = lambda *args: None
    mod.FILTER_TABLES = TABLES[:4]
    mod.soft_delete_subtree = schema.soft_delete_subtree
    mod._upsert_zone_index = lambda connection, raw_id, zone, subject, timestamp: connection.execute(
        "INSERT OR REPLACE INTO zone_index(raw_turn_id,zone,ingested_at) VALUES(?,?,?)",
        (raw_id, zone, timestamp),
    )

    def targets(connection, body):
        if body.get("chunk_ids"):
            return {"rag_chunks": [ids[2]]}, [], ""
        return {table: [1] for table in TABLES[:4]}, [ids[0]], ""

    mod.resolve_filter_targets = targets
    try:
        yield mod, db, ids, opened
    finally:
        for opened_connection in opened:
            opened_connection.close()


def inspect(db, sql, args=()):
    with closing(sqlite3.connect(db)) as connection:
        return connection.execute(sql, args).fetchall()
