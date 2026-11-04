"""WHY: one slow channel must not erase ranked evidence or starve its peers."""
import sqlite3
import pytest
import clm_librarian_api as api
from clm_lib import routes_read as rr, retrieval_deadline as wall, retrieval_post_budget as post
from test_audit16_retrieval_costs import corpus  # noqa: F401


class InterruptedScan:
    def __init__(self, conn, message='interrupted'):
        self.conn, self.message, self.calls = conn, message, 0
    def execute(self, sql, args=()):
        cursor = self.conn.execute(sql, args)
        if 'SELECT v.vector_blob' not in sql:
            return cursor
        owner = self
        class Cursor:
            def fetchmany(self, size):
                owner.calls += 1
                if owner.calls == 4:
                    error = sqlite3.OperationalError(owner.message)
                    error.sqlite_errorcode = sqlite3.SQLITE_INTERRUPT if owner.message == 'interrupted' else sqlite3.SQLITE_CORRUPT
                    raise error
                return cursor.fetchmany(size)
            def close(self):
                cursor.close()
        return Cursor()
    def interrupt(self):
        pass


def test_hash_interrupt_retains_scored_prefix_and_records_partial(corpus):
    conn, _, _, errors = corpus
    events = []
    hits, reason = rr.run_channel_bounded(InterruptedScan(conn), 2., 'raw.hash_vector',
        api.vector_query, InterruptedScan(conn), 'fixture', 12, events=events)
    assert hits and len(hits) == 12
    assert not ({2, 3, 4, 5, 6, 7} & {h['id'] for h in hits})
    assert reason == 'deadline_interrupted_partial'
    assert events[-1]['partial'] and events[-1]['hit_count'] == 12
    assert not errors


def test_corrupt_vector_scan_never_masquerades_as_partial(corpus):
    conn, _, _, errors = corpus
    hits, reason = rr.run_channel_bounded(InterruptedScan(conn), 2., 'raw.hash_vector',
        api.vector_query, InterruptedScan(conn, 'database disk image is malformed'), 'fixture', 12)
    assert not hits and reason is None and errors


def test_vector_query_drives_small_vector_relation_even_with_stale_stats(corpus):
    conn, _, _, _ = corpus
    conn.conn.executescript("CREATE INDEX idx_rt_del ON raw_turns(deleted_at); "
        "CREATE INDEX idx_r_raw ON rag_chunks(raw_turn_id); "
        "CREATE INDEX idx_v_model ON vector_chunks(model); "
        "CREATE INDEX idx_v2_model ON vector_chunks_v2(model); ANALYZE;")
    # A stale estimate makes the unbounded join drive the much larger rag table.
    conn.conn.execute("UPDATE sqlite_stat1 SET stat='1 1' WHERE idx='idx_rt_del'")
    conn.conn.execute("UPDATE sqlite_stat1 SET stat='1000000 1000000' "
                      "WHERE idx IN ('idx_v_model','idx_v2_model')")
    conn.conn.execute("ANALYZE sqlite_schema")
    original = conn.execute
    plans = []
    def execute(sql, args=()):
        if 'SELECT v.vector_blob' in sql:
            plans.append(conn.conn.execute('EXPLAIN QUERY PLAN '+sql, args).fetchall())
        return original(sql, args)
    conn.execute = execute
    api.vector_query(conn, 'fixture', 12)
    assert len(plans) == 2
    assert all(' v' in p[0][3] for p in plans), [[r[3] for r in p] for p in plans]


def test_hash_quota_leaves_semantic_work_with_rerank_reserve(monkeypatch):
    clock = [0.]
    monkeypatch.setattr(rr.time, 'perf_counter', lambda: clock[0])
    monkeypatch.setattr(rr.time, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(wall, '_WORKER_DEADLINE', 40.)
    monkeypatch.setattr(wall, 'budget_seconds', lambda: 40.)
    monkeypatch.setattr(rr, '_env_flag', lambda *a: False)
    for name in ('schema_hint_fast_path', 'fts_query', 'vector_query'):
        monkeypatch.setattr(rr, name, lambda *a: [], raising=False)
    monkeypatch.setattr(rr, '_semantic_hits', lambda *a: ([], None))
    monkeypatch.setattr(post, 'exhausted', lambda start, trace, stage: stage == 'raw.semantic.post')
    budgets = {}
    def bounded(conn, budget, stage, fn, *args, **kwargs):
        budgets[stage] = budget
        if stage.endswith('.hash_vector'):
            clock[0] += budget
        return fn(*args), None
    monkeypatch.setattr(rr, 'run_channel_bounded', bounded)
    trace = {}
    rr._hybrid_retrieve(None, 'fixture', 5, [], [], 50, trace)
    assert 0 < budgets['raw.hash_vector'] <= 4.
    assert budgets['raw.semantic'] >= 6.
    assert trace['retrieval_budget'] == {'total_s': 40., 'retrieval_s': 18., 'rerank_s': 20., 'assembly_s': 2.}

@pytest.mark.parametrize("interrupted", [True, False])
def test_fts_preserves_only_verified_rows_when_cursor_fails(monkeypatch, interrupted):
    # WHY: fetchall throws away earlier rows; unrelated DB faults must still fail.
    class Cursor:
        calls = 0
        closed = False
        def fetchall(self):
            raise sqlite3.OperationalError('interrupted')
        def fetchone(self):
            self.calls += 1
            if self.calls == 3:
                error = sqlite3.OperationalError('interrupted' if interrupted else 'malformed')
                error.sqlite_errorcode = sqlite3.SQLITE_INTERRUPT if interrupted else sqlite3.SQLITE_CORRUPT
                raise error
            return {'id': self.calls}
        def close(self):
            self.closed = True
    cursor = Cursor()
    class Conn:
        def execute(self, sql, args=()):
            if 'PRAGMA' in sql:
                return type('Columns', (), {'fetchall': lambda self: []})()
            return cursor
        def interrupt(self):
            pass
    conn = Conn()
    monkeypatch.setattr(api, 'bm25_weighted_enabled', lambda: False)
    monkeypatch.setattr(api, 'lexical_score', lambda *a: 1.)
    monkeypatch.setattr(api, 'row_to_hit', lambda row, score, source: dict(row))
    if not interrupted:
        with pytest.raises(sqlite3.OperationalError):
            rr.run_channel_bounded(conn, 2., 'raw.fts', api.fts_query, conn, 'fixture', 10)
    else:
        events = []
        hits, reason = rr.run_channel_bounded(conn, 2., 'raw.fts', api.fts_query, conn, 'fixture', 10, events=events)
        assert [h['id'] for h in hits] == [1, 2]
        assert reason == 'deadline_interrupted_partial' and events[-1]['hit_count'] == 2
    assert cursor.closed
