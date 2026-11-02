"""Fixtures shared by semantic matrix snapshot and worker-cache tests."""
from __future__ import annotations

import importlib.util
import sqlite3
from contextlib import closing
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def mod(monkeypatch):
    """Load the managed semantic implementation with a deterministic embedding."""
    path = ROOT / "bin" / "clm_semantic_embed.py"
    monkeypatch.syspath_prepend(str(ROOT / "bin"))
    spec = importlib.util.spec_from_file_location("p1m1_shared", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setenv("CLM_SEMANTIC_ROWS_TTL", "120")
    monkeypatch.setenv("CLM_SEM_MATRIX_MAX_ROWS", "100")
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "DIM", 4)
    monkeypatch.setattr(
        module,
        "embed_text",
        lambda *args, **kwargs: np.array([1, 0, 0, 0], dtype=np.float32),
    )
    return module


@pytest.fixture
def db(tmp_path, mod):
    path = tmp_path / "vectors.db"
    with closing(connect(path)) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.executescript(
            """
            CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, deleted_at TEXT);
            CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, deleted_at TEXT);
            CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, deleted_at TEXT);
            CREATE TABLE vector_chunks_semantic(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chunk_id INTEGER NOT NULL,
                point_id INTEGER,
                model_version TEXT,
                embedding BLOB,
                deleted_at TEXT
            );
            """
        )
        seed(connection, mod, 1, [1, 0, 0, 0])
        seed(connection, mod, 2, [0, 1, 0, 0])
        yield path, connection


def connect(path):
    connection = sqlite3.connect(path)
    connection.row_factory = sqlite3.Row
    return connection


def seed(connection, mod, row_id, vector):
    connection.execute("INSERT INTO raw_turns(id) VALUES (?)", (row_id,))
    connection.execute("INSERT INTO distilled_points(id) VALUES (?)", (row_id,))
    connection.execute("INSERT INTO rag_chunks(id,raw_turn_id) VALUES (?,?)", (row_id, row_id))
    connection.execute(
        "INSERT INTO vector_chunks_semantic"
        " (id, chunk_id, point_id, model_version, embedding, deleted_at)"
        " VALUES (?,?,?,?,?,NULL)",
        (
            row_id,
            row_id,
            row_id,
            mod.MODEL_VERSION,
            np.array(vector, dtype=np.float32).tobytes(),
        ),
    )
    connection.commit()


def ids(mod, connection):
    return [row["id"] for row in mod.semantic_search(connection, "query", top_k=10)]
