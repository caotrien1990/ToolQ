# pyright: reportAttributeAccessIssue=false, reportOptionalMemberAccess=false
# Justification: test scaffolding monkeypatches module attributes (routes_write
# late-bound globals, _bind_api_globals, sys.modules) — pattern test_ws1 c8c9e1e.
"""P2A residual: review_apply IntegrityError is insert-only; reuse recreates chunk."""
from __future__ import annotations

import importlib.util
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def seed(path, qid, payload):
    from clm_lib.schema import ensure_schema
    c = sqlite3.connect(path)
    ensure_schema(c)
    now = datetime.now(timezone.utc).isoformat()
    c.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,user_prompt,"
        "assistant_response,content_hash,created_at) VALUES('codex','s','p','x','u','a',?,?)",
        (qid, now),
    )
    c.execute(
        "INSERT INTO review_queue(queue_id,candidate_type,payload_json,source_refs_json,"
        "status,ingested_at) VALUES(?,?,?,?,'pending',?)",
        (qid, "redistill_candidate", json.dumps(payload), "[1]", now),
    )
    c.commit()
    c.close()


def route(path, factory=None):
    mod = load("rw_resid_" + path.stem, "bin/clm_lib/routes_write.py")
    mod._bind_api_globals = lambda: None
    mod._ensure_review_table = lambda c: None
    mod.json = json
    mod.datetime = datetime
    mod.timezone = timezone
    mod._table_columns = lambda c, t: {str(row[1]) for row in c.execute(f"PRAGMA table_info({t})")}
    mod.connect = factory or (lambda: sqlite3.connect(path))
    return mod


def state(path):
    c = sqlite3.connect(path)
    counts = tuple(
        c.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        for t in ("distilled_points", "rag_chunks", "rag_chunks_fts")
    )
    status = c.execute("SELECT status,applied_point_id FROM review_queue").fetchone()
    c.close()
    return counts, status


class FtsIntegrityConn:
    def __init__(self, path):
        self.inner = sqlite3.connect(path)

    def execute(self, sql, params=()):
        if "INSERT INTO rag_chunks_fts" in sql:
            raise sqlite3.IntegrityError("UNIQUE constraint failed: rag_chunks_fts")
        return self.inner.execute(sql, params)

    def commit(self):
        self.inner.commit()

    def rollback(self):
        self.inner.rollback()

    def close(self):
        self.inner.close()


def test_fts_integrity_error_rolls_back(tmp_path):
    p = tmp_path / "fts.db"
    seed(p, "qf", {"point": "narrow memory", "point_type": "corrective"})
    with pytest.raises(sqlite3.IntegrityError, match="rag_chunks_fts"):
        route(p, lambda: FtsIntegrityConn(p)).handle_review_apply(
            {"queue_id": "qf", "actor": "self_adjudicate"}
        )
    assert state(p) == ((0, 0, 0), ("pending", None))


def test_reuse_recreates_missing_live_chunk(tmp_path):
    p = tmp_path / "missing.db"
    seed(p, "first", {"point": "same memory", "point_type": "extractive"})
    first = route(p).handle_review_apply({"queue_id": "first", "actor": "self_adjudicate"})
    assert first["ok"]
    c = sqlite3.connect(p)
    c.execute("DELETE FROM rag_chunks_fts")
    c.execute("DELETE FROM rag_chunks")
    c.commit()
    c.close()
    seed(p, "second", {"point": "same memory", "point_type": "extractive"})
    out = route(p).handle_review_apply({"queue_id": "second", "actor": "self_adjudicate"})
    assert out["ok"] and out.get("idempotent") is True
    counts, _ = state(p)
    assert counts[0] == 1
    assert counts[1] >= 1
    assert counts[2] >= 1