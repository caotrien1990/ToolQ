"""H1: a cold corpus must yield bounded, honest semantic evidence instead of permanent rejection."""
import sqlite3
import numpy as np
import pytest
import clm_semantic_embed as sem


@pytest.fixture
def corpus(monkeypatch):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
    CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, deleted_at TEXT);
    CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, deleted_at TEXT, qwen_verify_status TEXT);
    CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER, deleted_at TEXT);
    CREATE TABLE vector_chunks_semantic(id INTEGER PRIMARY KEY, chunk_id INTEGER, point_id INTEGER,
                                        embedding BLOB, model_version TEXT, deleted_at TEXT);
    """)
    for i in range(1, 1030):
        conn.execute("INSERT INTO raw_turns VALUES (?,NULL)", (i,))
        conn.execute("INSERT INTO distilled_points VALUES (?,NULL,NULL)", (i,))
        conn.execute("INSERT INTO rag_chunks VALUES (?,?,?,NULL)", (i, i, i))
        vec = np.zeros(1024, dtype=np.float32)
        vec[0 if i % 2 else 1] = 1
        conn.execute("INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,model_version,deleted_at) "
                     "VALUES (?,?,?,'m',NULL)", (i, i, vec.tobytes()))
    conn.commit()
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, 1024, dtype=np.float32)[0])
    sem.invalidate_live_rows_cache()
    try:
        yield conn
    finally:
        conn.close()


def reject_cold(*a):
    raise TimeoutError("semantic_cold_budget: fixture corpus exceeds read estimate")


def test_h1_oversized_cold_corpus_still_scores_live_rows(corpus, monkeypatch):
    # WHY: preserve F4/live-chain and cosine ranking even when full materialization is denied.
    for sql in ("UPDATE raw_turns SET deleted_at='gone' WHERE id=1",
                "UPDATE distilled_points SET qwen_verify_status='quarantine' WHERE id=3",
                "UPDATE rag_chunks SET deleted_at='gone' WHERE id=5",
                "UPDATE vector_chunks_semantic SET deleted_at='gone' WHERE chunk_id=7"):
        corpus.execute(sql)
    corpus.commit()
    exact = sem.semantic_search(corpus, "evidence", 10, model_version="m")
    monkeypatch.setattr(sem, "_guard_cold_semantic_read", reject_cold)
    monkeypatch.setattr(sem.time, "monotonic", lambda: 0.)
    streamed = sem.semantic_search(corpus, "evidence", 10, model_version="m", cold_deadline=10.)
    assert [(r["chunk_id"], r["score"]) for r in streamed] == [(r["chunk_id"], r["score"]) for r in exact]
    assert getattr(streamed, "partial_reason", None) is None
    assert sem._LIVE_ROWS_TLS.last_key is None  # Incomplete materialization never enters the warm cache.


def test_h1_deadline_keeps_scored_prefix_and_reports_partial(corpus, monkeypatch):
    # WHY: full-corpus admission cannot be the prerequisite for any semantic evidence.
    monkeypatch.setattr(sem, "_guard_cold_semantic_read", reject_cold)
    clock = [0.]
    monkeypatch.setattr(sem.time, "monotonic", lambda: clock[0])
    build = sem._build_sem_matrix
    batches = []
    def slow_batch(rows):
        batches.append(len(rows))
        out = build(rows)
        clock[0] = 9.5
        return out
    monkeypatch.setattr(sem, "_build_sem_matrix", slow_batch)
    result = sem.semantic_search(corpus, "evidence", 5, model_version="m", cold_deadline=10.)
    assert result and len(result) == 5
    assert max(batches) <= 1024
    assert result.partial_reason == "semantic_partial: deadline; rows_scored=1024"
    assert sem._LIVE_ROWS_CACHE["key"] is None


def test_h1_non_budget_timeout_is_not_hidden(corpus, monkeypatch):
    def fail(*a):
        raise TimeoutError("unexpected storage failure")
    monkeypatch.setattr(sem, "_guard_cold_semantic_read", fail)
    with pytest.raises(TimeoutError, match="unexpected storage"):
        sem.semantic_search(corpus, "q", cold_deadline=10.)


def test_h1_route_preserves_partial_reason_even_without_hits(monkeypatch):
    from clm_lib import routes_read as rr, embed, retrieval_deadline
    class Partial(list):
        partial_reason = "semantic_partial: deadline; rows_scored=0"
    monkeypatch.setattr(embed, "semantic_search", lambda *a, **k: Partial())
    monkeypatch.setattr(retrieval_deadline, "_WORKER_DEADLINE", 10.)
    assert rr._semantic_hits(None, "query", 5) == ([], Partial.partial_reason)


def test_h1_real_cold_guard_rejection_still_returns_semantic_evidence(corpus, monkeypatch):
    # WHY: exercise the actual count/throughput estimate, not only a stubbed exception.
    monkeypatch.setenv("CLM_SEM_COLD_READ_MIB_PER_SEC", "0.5")
    monkeypatch.setattr(sem.time, "monotonic", lambda: 0.)
    with pytest.raises(TimeoutError, match="semantic_cold_budget:"):
        sem._guard_cold_semantic_read(corpus, "m", 10.)
    result = sem.semantic_search(corpus, "evidence", 10, model_version="m", cold_deadline=10.)
    assert len(result) == 10 and all(row["score"] == 1. for row in result)
    assert result.partial_reason is None
    assert sem._LIVE_ROWS_CACHE["key"] is None


def test_h1_sql_interrupt_preserves_previous_batch_and_closes_cursor(corpus, monkeypatch):
    # WHY: a slow later SQLite fetch must not discard already-scored evidence.
    monkeypatch.setattr(sem, "_guard_cold_semantic_read", reject_cold)
    monkeypatch.setattr(sem.time, "monotonic", lambda: 0.)
    original = sem._live_semantic_cursor
    closed = []

    class InterruptedCursor:
        def __init__(self):
            self.cursor = original(corpus, "m")
            self.calls = 0

        def fetchmany(self, count):
            self.calls += 1
            if self.calls == 1:
                return self.cursor.fetchmany(count)
            exc = sqlite3.OperationalError("interrupted")
            exc.sqlite_errorcode = sqlite3.SQLITE_INTERRUPT
            raise exc

        def close(self):
            closed.append(True)
            self.cursor.close()

    monkeypatch.setattr(sem, "_live_semantic_cursor", lambda *a: InterruptedCursor())
    result = sem.semantic_search(corpus, "evidence", 5, model_version="m", cold_deadline=10.)
    assert len(result) == 5
    assert result.partial_reason == "semantic_partial: deadline; rows_scored=1024"
    assert closed == [True]
