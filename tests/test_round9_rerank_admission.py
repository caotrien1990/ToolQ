"""Round 9: a transient reader must not destroy a ranked cache or repeat inference."""
import importlib.util
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def rerank(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "bin"))
    monkeypatch.syspath_prepend(str(ROOT / "qsleep/bin"))
    spec = importlib.util.spec_from_file_location("round9_rerank", ROOT / "qsleep/bin/clm_qtask_rerank.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("failures", [1, 2, 99])
def test_writer_busy_retries_only_cache_transaction(rerank, monkeypatch, failures):
    from clm_lib.writer_admission import WriterBusy
    conn = sqlite3.connect(":memory:")
    rerank.ensure_cache(conn)
    conn.execute("INSERT INTO rerank_cache VALUES ('cid',99,1,'old')")
    conn.commit()
    calls = []
    sleeps = []
    original = rerank.ensure_cache
    attempts = []

    def ensure(c):
        attempts.append(1)
        if len(attempts) <= failures:
            raise WriterBusy("INTERACTIVE_READER_ACTIVE")
        original(c)

    monkeypatch.setattr(rerank, "ensure_cache", ensure)
    monkeypatch.setattr(rerank, "candidates", lambda *a: [(1, "one", "Z1", None), (2, "two", "Z1", None)])
    monkeypatch.setattr(rerank, "rank_qwen", lambda *a: calls.append(1) or {1: 1, 2: 2})
    monkeypatch.setattr(rerank.time, "sleep", sleeps.append)
    job = SimpleNamespace(log=lambda _: None, cap_reached=lambda: False)
    try:
        items, stats = rerank.make_process_fn("unused", {"cid": "query"}, 8, job)(conn, "cid")
        assert calls == [1], "WHY: retrying admission must not spend another model request"
        assert not conn.in_transaction
        if failures < 5:
            assert stats["ranked"] == 2
            assert conn.execute("SELECT chunk_id FROM rerank_cache ORDER BY rank").fetchall() == [(1,), (2,)]
            assert len(attempts) == failures + 1
        else:
            assert not items and stats["deferred"] and stats["error_name"] == "WRITER_BUSY"
            assert conn.execute("SELECT chunk_id FROM rerank_cache").fetchall() == [(99,)]
            assert len(attempts) == 5, "WHY: permanent contention must yield, never livelock"
        assert len(sleeps) < 5
    finally:
        conn.close()


def test_fatal_sql_failure_rolls_back_cache_instead_of_retry(rerank, monkeypatch):
    class Broken(sqlite3.Connection):
        def execute(self, sql, params=()):
            if sql.startswith("INSERT OR REPLACE"):
                raise sqlite3.OperationalError("disk I/O error")
            return super().execute(sql, params)
    conn = sqlite3.connect(":memory:", factory=Broken)
    rerank.ensure_cache(conn)
    conn.execute("INSERT INTO rerank_cache VALUES ('cid',99,1,'old')")
    conn.commit()
    monkeypatch.setattr(rerank, "candidates", lambda *a: [(1, "one", "Z1", None), (2, "two", "Z1", None)])
    monkeypatch.setattr(rerank, "rank_qwen", lambda *a: {1: 1, 2: 2})
    monkeypatch.setattr(rerank.time, "sleep", lambda _: pytest.fail("fatal SQL must not retry"))
    try:
        with pytest.raises(sqlite3.OperationalError, match="disk I/O"):
            rerank.make_process_fn("unused", {"cid": "query"}, 8, SimpleNamespace(log=lambda _: None))(conn, "cid")
        assert not conn.in_transaction
        assert conn.execute("SELECT chunk_id FROM rerank_cache").fetchall() == [(99,)]
    finally:
        conn.close()


def test_real_admission_reader_hold_releases_then_reuses_model_result(rerank, tmp_path, monkeypatch):
    import json
    import time
    from clm_lib.writer_admission import connect_writer, gate_path
    db = tmp_path / "memory.db"
    conn = connect_writer(db, writer="rerank-test", timeout=0.1)
    gate = gate_path(db)
    gate.parent.mkdir(parents=True)
    rerank.ensure_cache(conn)
    conn.commit()
    gate.write_text(json.dumps({"until": time.time() + 100}), encoding="utf-8")
    ranks = []
    waits = []
    monkeypatch.setattr(rerank, "candidates", lambda *a: [(1, "one", "Z1", None), (2, "two", "Z1", None)])
    monkeypatch.setattr(rerank, "rank_qwen", lambda *a: ranks.append(1) or {1: 1, 2: 2})
    common = importlib.import_module("clm_qnight_common")

    def clear_reader(max_wait=0., gate_path=None):
        # WHY: the cooperative checkpoint now parks before admission retries.
        waits.append(max_wait)
        assert gate_path == gate
        assert not conn.in_transaction and not conn.admission_owned
        gate.write_text('{"until":0}', encoding="utf-8")
    monkeypatch.setattr(common, "wait_interactive_hold", clear_reader)
    try:
        _, stats = rerank.make_process_fn("unused", {"cid": "query"}, 8,
                                         SimpleNamespace(log=lambda _: None))(conn, "cid")
        assert stats["ranked"] == 2 and ranks == [1] and len(waits) == 1
        assert conn.execute("SELECT COUNT(*) FROM rerank_cache").fetchone()[0] == 2
        assert not conn.admission_owned
    finally:
        conn.close()
