"""P2A MEDIUM: E-M1 commit lock is counted; E-M3 CLI connect sets WAL/FK."""
from __future__ import annotations

import importlib.util
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))


def _load():
    path = ROOT / "bin" / "clm_semantic_embed.py"
    spec = importlib.util.spec_from_file_location("test_embed_em1_em3_semantic", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_embed_commit_every_defaults_to_200(monkeypatch) -> None:
    semantic = _load()
    monkeypatch.delenv("CLM_EMBED_COMMIT_EVERY", raising=False)
    assert semantic._embed_commit_every() == 200
    monkeypatch.setenv("CLM_EMBED_COMMIT_EVERY", "1")
    assert semantic._embed_commit_every() == 1
    monkeypatch.setenv("CLM_EMBED_COMMIT_EVERY", "nope")
    assert semantic._embed_commit_every() == 200


def test_commit_index_batch_counts_locked_commit() -> None:
    semantic = _load()
    class Boom:
        def commit(self) -> None:
            raise sqlite3.OperationalError("database is locked")
    stats: dict = {"commit_failures": 0}
    semantic._commit_index_batch(Boom(), stats)
    assert stats["commit_failures"] == 1


def test_commit_index_batch_success_does_not_count() -> None:
    semantic = _load()
    class Ok:
        def commit(self) -> None:
            return None
    stats: dict = {"commit_failures": 0}
    semantic._commit_index_batch(Ok(), stats)
    assert stats["commit_failures"] == 0


def test_connect_embed_db_sets_writer_pragmas(tmp_path) -> None:
    semantic = _load()
    path = tmp_path / "embed_pragma.db"
    conn = semantic._connect_embed_db(path)
    try:
        journal = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        assert journal == "wal"
        assert int(conn.execute("PRAGMA synchronous").fetchone()[0]) == 1
        assert int(conn.execute("PRAGMA foreign_keys").fetchone()[0]) == 1
        assert int(conn.execute("PRAGMA busy_timeout").fetchone()[0]) == 60000
    finally:
        conn.close()


def _seed_pending(conn: sqlite3.Connection, token: str) -> None:
    from clm_lib.schema import ensure_schema
    ensure_schema(conn)
    now = "2026-08-29T00:00:00Z"
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,"
        "turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) "
        "VALUES('codex','s','p','f',1,2,1,'q','a','p','r',?,?,'Z4')",
        (token, now),
    )
    raw_id = int(conn.execute("SELECT id FROM raw_turns").fetchone()[0])
    conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(?,?,?,?,0)",
        (raw_id, "s", token, now),
    )
    point_id = int(conn.execute("SELECT id FROM distilled_points").fetchone()[0])
    conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,?,?,?,?,?,?)",
        (point_id, raw_id, "codex", "s", "s", token, now),
    )
    conn.commit()


def test_index_locked_commit_is_not_ok(monkeypatch, tmp_path) -> None:
    semantic = _load()
    monkeypatch.setenv("CLM_EMBED_COMMIT_EVERY", "1")
    started = {"go": False}
    blob = bytes(semantic.DIM * 4)

    def fake_embed(text, model_url=None):
        started["go"] = True
        return SimpleNamespace(tobytes=lambda: blob)

    monkeypatch.setattr(semantic, "embed_text", fake_embed)
    path = tmp_path / "locked.db"
    inner = sqlite3.connect(path)
    inner.row_factory = sqlite3.Row
    _seed_pending(inner, "pending-chunk")

    class LockedCommit:
        def __getattr__(self, name):
            return getattr(inner, name)

        def commit(self) -> None:
            if started["go"]:
                raise sqlite3.OperationalError("database is locked")
            return inner.commit()

    stats = semantic.index(LockedCommit(), apply=True, limit=1, max_seconds=0.0)
    assert started["go"] is True
    assert int(stats["commit_failures"]) >= 1
    assert stats["ok"] is False
    assert stats["drained"] is False
    inner.close()


def test_commit_index_batch_retries_four_times_then_counts_once(monkeypatch) -> None:
    semantic = _load()
    monkeypatch.setattr(semantic.time, "sleep", lambda s: None)
    class Boom:
        n = 0
        def commit(self) -> None:
            self.n += 1
            raise sqlite3.OperationalError("database is locked")
    boom = Boom()
    stats: dict = {"commit_failures": 0}
    semantic._commit_index_batch(boom, stats)
    assert boom.n == 4
    assert stats["commit_failures"] == 1


def test_commit_index_batch_retries_then_succeeds(monkeypatch) -> None:
    semantic = _load()
    sleeps: list[float] = []
    monkeypatch.setattr(semantic.time, "sleep", lambda s: sleeps.append(s))
    class Flaky:
        n = 0
        def commit(self) -> None:
            self.n += 1
            if self.n < 3:
                raise sqlite3.OperationalError("database is locked")
    stats: dict = {"commit_failures": 0}
    semantic._commit_index_batch(Flaky(), stats)
    assert stats["commit_failures"] == 0
    assert sleeps == [0.25, 0.5]
