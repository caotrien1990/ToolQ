"""Round 11: preserve retrieval quality and writer exclusion under bounded cost."""
import ast
import re
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def fts():
    from clm_lib.schema import servable_point_sql
    tree = ast.parse((ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    names = {"fts_query", "_bm25_rank_expr", "_fts_rank_config"}
    nodes: list[ast.stmt] = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    ns = dict(sqlite3=sqlite3, Any=object, re=re,
              BM25_WEIGHT_CHUNK_TEXT=2., BM25_WEIGHT_SUBJECT=3.,
              BM25_WEIGHT_SUBTOPIC=1.5, BM25_WEIGHT_TAGS=.5,
              quoted_query_terms=lambda q: [], _split_camel_terms=lambda terms: [],
              important_query_terms=lambda q: q.split(),
              _fts_match_phrases=lambda terms: ['"' + t + '"' for t in terms],
              lexical_score=lambda terms, row: 1.,
              row_to_hit=lambda row, score, source: dict(row), servable_point_sql=servable_point_sql)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "fts_test", "exec"), ns)
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.executescript("""
        CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text,subject,subtopic,tags);
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY,deleted_at);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY,deleted_at,verify_status,qwen_verify_status);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY,point_id,raw_turn_id,writer,project,
          subject,subtopic,chunk_text,source_path,source_line_start,deleted_at);
        CREATE TABLE vector_chunks(chunk_id PRIMARY KEY,mood,priority,deleted_at);
    """)
    for i in range(1, 41):
        c.execute("INSERT INTO raw_turns VALUES(?,NULL)", (i,))
        c.execute("INSERT INTO distilled_points VALUES(?,NULL,?,NULL)",
                  (i, "quarantine" if i <= 20 else ""))
        body = "memory " * (42-i) + "nguồn dữ liệu"
        c.execute("INSERT INTO rag_chunks VALUES(?,?,?,'test','p','memory','','','x',1,NULL)", (i,i,i))
        c.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) VALUES(?,?,?,'','')",
                  (i,body,"memory" if i % 2 else ""))
    yield c, ns
    c.close()


@pytest.mark.parametrize("weighted", [False, True])
def test_fts_native_rank_retains_weights_and_live_filter_before_limit(fts, weighted):
    """WHY: sorting every joined match wastes the quota; pre-limit would lose live hits."""
    c, ns = fts
    ns["bm25_weighted_enabled"] = lambda: weighted
    plans = []
    class Capture:
        def execute(self, sql, args=()):
            if "FROM rag_chunks_fts" in sql:
                plans.extend(str(r[3]) for r in c.execute("EXPLAIN QUERY PLAN " + sql, args))
            return c.execute(sql, args)
    actual = ns["fts_query"](Capture(), "memory", 5)
    expr = ns["_bm25_rank_expr"](weighted)
    expected = c.execute(f"""SELECT r.id,{expr} AS rank FROM rag_chunks_fts
        JOIN rag_chunks r ON r.id=rag_chunks_fts.rowid
        JOIN distilled_points dp ON dp.id=r.point_id
        WHERE rag_chunks_fts MATCH 'memory' AND dp.verify_status!='quarantine'
        ORDER BY rank LIMIT 5""").fetchall()
    assert [h["id"] for h in actual] == [r["id"] for r in expected]
    assert [h["rank"] for h in actual] == pytest.approx([r["rank"] for r in expected])
    assert len(actual) == 5 and all(h["id"] > 20 for h in actual)
    assert not any("TEMP B-TREE" in p for p in plans), plans


def test_semantic_normalization_has_bounded_temporary_matrix(monkeypatch):
    """WHY: a corpus-sized float64 norm temporary evicts caches before scoring starts."""
    import clm_semantic_embed as sem
    monkeypatch.setattr(sem, "DIM", 4)
    raw = np.array([3., 4., 0., 0.], dtype=np.float32).tobytes()
    rows = [{"chunk_id": i, "point_id": i, "embedding": raw} for i in range(4097)]
    norm = np.linalg.norm
    def bounded_norm(matrix, *args, **kwargs):
        assert matrix.shape[0] <= 1024, "normalization temporary scales with the whole corpus"
        return norm(matrix, *args, **kwargs)
    monkeypatch.setattr(np.linalg, "norm", bounded_norm)
    ids, pids, mat, skipped = sem._build_sem_matrix(rows)
    assert ids == pids == tuple(range(4097))
    assert skipped == 0 and not mat.flags.writeable
    np.testing.assert_allclose(mat, np.tile([.6, .8, 0., 0.], (4097, 1)), rtol=1e-6)


def test_semantic_matrix_keeps_malformed_filter_and_order(monkeypatch):
    """WHY: cheaper matrix construction must preserve exact-search candidate semantics."""
    import clm_semantic_embed as sem
    monkeypatch.setattr(sem, "DIM", 4)
    values = [[3.,4.,0.,0.], [0.,0.,0.,0.], [float("nan"),1.,0.,0.],
              [float("inf"),1.,0.,0.], [1.e30,1.e30,0.,0.]]
    rows = [{"chunk_id": i,"point_id": i+10,"embedding": np.array(v,dtype=np.float32).tobytes()}
            for i,v in enumerate(values)]
    rows.append({"chunk_id": 8,"point_id": 18,"embedding": b"bad"})
    ids, pids, mat, skipped = sem._build_sem_matrix(rows)
    assert ids == (0,4) and pids == (10,14) and skipped == 4
    np.testing.assert_allclose(np.linalg.norm(mat,axis=1), [1.,1.], rtol=1e-6)


@pytest.mark.parametrize("first_exit", [0,1])
def test_parallel_readers_share_fence_until_last_exit(tmp_path, first_exit):
    """WHY: readers may overlap, while both registered and legacy writers stay fenced."""
    from clm_lib.interactive_hold import InteractiveHold
    from clm_lib.writer_admission import _Slot, WriterBusy
    import time
    db = tmp_path / "fixture.db"
    sqlite3.connect(db).close()
    gate = tmp_path / "gate.json"
    entered = [threading.Event(), threading.Event()]
    leave = [threading.Event(), threading.Event()]
    def reader(i):
        with InteractiveHold("fixture", path=gate, db_path=db) as hold:
            outcome = hold.wait_for_writer_yield(max_wait=.5)
            entered[i].set()
            try:
                assert outcome["safe"], outcome
                assert leave[i].wait(5)
            finally:
                entered[i].set()
    def assert_fenced():
        slot = _Slot(db)
        try:
            with pytest.raises(WriterBusy):
                slot.acquire(time.monotonic())
        finally:
            slot.release()
        with sqlite3.connect(db, timeout=0) as c:
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                c.execute("BEGIN IMMEDIATE")
    with ThreadPoolExecutor(max_workers=2) as pool:
        one = pool.submit(reader, 0)
        assert entered[0].wait(3)
        two = pool.submit(reader, 1)
        try:
            assert entered[1].wait(3)
            # Surface a refused second reader instead of hiding it behind event timing.
            if two.done(): two.result()
            assert_fenced()
            leave[first_exit].set()
            (one if first_exit == 0 else two).result(timeout=3)
            assert_fenced()
        finally:
            for e in leave: e.set()
        one.result(timeout=3); two.result(timeout=3)
    with sqlite3.connect(db, timeout=0) as c:
        c.execute("BEGIN IMMEDIATE")
        c.rollback()
    slot = _Slot(db)
    slot.acquire(time.monotonic()+.1)
    slot.release()


def test_hit_gate_does_not_discard_single_channel_candidates():
    """WHY: deadline output must not be misdiagnosed as a multi-channel hit threshold."""
    tree = ast.parse((ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name=="evaluate_hit_gate")
    ns = {"Any":object,"WEAK_HIT_SCORE_THRESHOLD":.35}
    exec(compile(ast.Module(body=[node],type_ignores=[]),"gate_test","exec"),ns)
    hits=[{"id":1,"source":"hash_vector","score":.8}]
    assert ns["evaluate_hit_gate"](hits)["accepted"]
    assert hits == [{"id":1,"source":"hash_vector","score":.8}]


def test_fts_quota_allows_moderate_query_and_reserves_other_channels(monkeypatch):
    """WHY: 1s rejected real queries; 4s still leaves most of a 20s wall to other work."""
    from clm_lib import routes_read as rr, retrieval_deadline as wall, retrieval_post_budget as post
    monkeypatch.setattr(wall, "budget_seconds", lambda: 20.)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", None)
    monkeypatch.setattr(rr, "_env_flag", lambda *a: False)
    monkeypatch.setattr(rr, "schema_hint_fast_path", lambda *a: [], raising=False)
    monkeypatch.setattr(rr, "fts_query", lambda *a: [], raising=False)
    monkeypatch.setattr(rr, "vector_query", lambda *a: [], raising=False)
    seen = []
    def bounded(conn, budget, stage, fn, *args, **kwargs):
        if stage.endswith(".fts"):
            assert 3.9 <= budget <= 4.0
            seen.append(stage)
        return [], None
    monkeypatch.setattr(rr, "run_channel_bounded", bounded)
    monkeypatch.setattr(post, "exhausted", lambda start, trace, stage: stage=="raw.hash_vector.post")
    with sqlite3.connect(":memory:") as conn:
        rr._hybrid_retrieve(conn, "ordinary long question", 5, [], [], 50, {})
    assert seen == ["raw.fts"]


@pytest.mark.parametrize("blocked", [False, True])
def test_hash_checkpoint_survives_later_process_deadline(tmp_path, monkeypatch, blocked):
    """WHY: hash candidates need the SAME policy checkpoint before heavy semantic work."""
    from clm_lib import retrieval_deadline as wall
    monkeypatch.setenv("CLM_QUERY_DEADLINE_MS", "2000")
    monkeypatch.setenv("CLM_STAGE_BUDGET", "0")
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    fixture = tmp_path / "hash_checkpoint_fixture.py"
    fixture.write_text('''
import sqlite3,time
from clm_lib import routes_read as rr, retrieval_deadline as wall
def handle_pre_search(body):
    conn=sqlite3.connect(":memory:")
    rr.clean_space=lambda s:str(s)
    rr.schema_hint_fast_path=lambda *a:[]
    rr.fts_query=lambda *a:[]
    rr.vector_query=lambda *a:[{"id":7,"score":.8,"source":"hash_vector"}]
    rr.filter_hits_by_zone=lambda c,h,z,s:[] if body["blocked"] else h
    rr._filter_retrieval_classes=lambda c,h,q,strict:(h,{})
    # Keep semantic admitted in this fixture; the real parent still owns its 2s wall.
    wall.budget_seconds=lambda:20.
    wall._WORKER_DEADLINE=None
    rr._semantic_hits=lambda *a:time.sleep(4)
    try:
        rr._hybrid_retrieve(conn,"question",5,["Z1"],[],50,{})
    finally:conn.close()
''', encoding="utf-8")
    result = wall.execute_route(fixture, "handle_pre_search", {"blocked":blocked}, 2)
    assert result["reason"] == "deadline_exceeded"
    assert result["retrieval_trace"]["worker_reaped"]
    assert [h["id"] for h in result["hits"]] == ([] if blocked else [7])


@pytest.fixture
def semantic_db(tmp_path, monkeypatch):
    import clm_semantic_embed as sem
    from clm_lib.schema import ensure_schema
    from test_semantic_ttl_cache_identity import _seed_live_row
    monkeypatch.setenv("CLM_SEMANTIC_ROWS_TTL", "120")
    monkeypatch.delenv("CLM_SEM_COLD_READ_MIB_PER_SEC", raising=False)
    sem.invalidate_live_rows_cache()
    conn = sqlite3.connect(tmp_path / "semantic.db")
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    _seed_live_row(conn, "cold-budget")
    yield sem, conn
    conn.close()
    sem.invalidate_live_rows_cache()
    sem._close_live_rows_observer()


def test_semantic_cold_budget_rejects_before_blob_scan_or_embedding(semantic_db, monkeypatch):
    """WHY: keep the full-scan guard; H1's bounded streaming path is tested separately."""
    import time
    from types import SimpleNamespace
    sem, conn = semantic_db
    execute = sem._exec_busy
    sqls = []
    def counted(c, sql, args=()):
        sqls.append(sql)
        if "SELECT COUNT(*)" in sql and "vector_chunks_semantic" in sql:
            return SimpleNamespace(fetchone=lambda: (700247,))
        assert "SELECT vcs.chunk_id" not in sql, "BLOB scan started despite impossible budget"
        return execute(c, sql, args)
    monkeypatch.setattr(sem, "_exec_busy", counted)
    monkeypatch.setattr(sem, "embed_text", lambda *a: pytest.fail("model called before cold admission"))
    with pytest.raises(TimeoutError, match="semantic_cold_budget"):
        sem.select_live_semantic_rows(conn, sem.MODEL_VERSION, cold_deadline=time.monotonic() + 20)
    assert any("SELECT COUNT(*)" in sql and "vector_chunks_semantic" in sql for sql in sqls)


def test_semantic_small_cold_then_warm_cache_still_serves(semantic_db, monkeypatch):
    """WHY: the estimate applies only to a cache miss, not to cheap warm matrix scoring."""
    import time
    sem, conn = semantic_db
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM-1)[0])
    first = sem.semantic_search(conn, "query", cold_deadline=time.monotonic() + 20)
    assert len(first) == 1
    execute = sem._exec_busy
    def no_cold(c, sql, args=()):
        assert not ("SELECT COUNT(*)" in sql and "vector_chunks_semantic" in sql)
        assert "SELECT vcs.chunk_id" not in sql
        return execute(c, sql, args)
    monkeypatch.setattr(sem, "_exec_busy", no_cold)
    second = sem.semantic_search(conn, "query", cold_deadline=time.monotonic() + 1)
    assert second == first


@pytest.mark.parametrize("ann", ["0", "1"])
def test_semantic_route_forwards_worker_deadline_without_enabling_ann(monkeypatch, ann):
    """WHY: production must use the same cold-read guard in exact and opt-in ANN paths."""
    from clm_lib import embed, routes_read as rr, retrieval_deadline as wall
    calls = []
    monkeypatch.setenv("CLM_ANN_ENABLED", ann)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", 123.5)
    monkeypatch.setattr(embed, "semantic_search", lambda *a, **kw: calls.append(kw) or [])
    assert rr._semantic_hits(None, "query", 5) == ([], None)
    assert calls == [{"cold_deadline": 123.5, **({"use_ann": True} if ann == "1" else {})}]


@pytest.mark.parametrize("weighted", [False, True])
def test_long_query_framing_cannot_evict_its_scored_subject(fts, weighted):
    """WHY: broad stopwords filled the FTS cap before the subject that lexical_score requires."""
    from clm_lib.config import QUERY_STOPWORDS, GENERIC_CODE_TERMS
    c, ns = fts
    tree = ast.parse((ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    nodes: list[ast.stmt] = [n for n in tree.body if isinstance(n, ast.FunctionDef)
                             and n.name in {"quoted_query_terms", "important_query_terms"}]
    ns.update(QUERY_STOPWORDS=QUERY_STOPWORDS, GENERIC_CODE_TERMS=GENERIC_CODE_TERMS,
              bm25_weighted_enabled=lambda: weighted)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "real_terms", "exec"), ns)
    framing = "tôi muốn tìm hiểu ghi chú phân tích vấn đề liên quan đến không giải quyết được cho hay "
    hits = ns["fts_query"](c, framing + "memory", 5)
    # Flag-off retains its explicitly locked legacy contract.
    assert bool(hits) == weighted
    if weighted:
        assert len(hits) == 5 and all(h["id"] > 20 for h in hits)


def test_aligned_fts_keeps_explicit_short_and_stopword_quotes(fts):
    """WHY: reducing framing must not remove the user's explicit quoted search terms."""
    from clm_lib.config import QUERY_STOPWORDS, GENERIC_CODE_TERMS
    c, ns = fts
    tree = ast.parse((ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    nodes: list[ast.stmt] = [n for n in tree.body if isinstance(n, ast.FunctionDef)
                             and n.name in {"quoted_query_terms", "important_query_terms"}]
    ns.update(QUERY_STOPWORDS=QUERY_STOPWORDS, GENERIC_CODE_TERMS=GENERIC_CODE_TERMS,
              bm25_weighted_enabled=lambda: True)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "real_terms", "exec"), ns)
    matches = []
    class Capture:
        def execute(self, sql, args=()):
            if "FROM rag_chunks_fts" in sql: matches.append(args[0])
            return c.execute(sql, args)
    query = '"CA" "và" tôi muốn tìm hiểu ghi chú phân tích vấn đề liên quan đến không giải quyết memory'
    assert ns["fts_query"](Capture(), query, 5)
    assert matches[0].startswith('"ca" OR "và"')
    assert '"memory"' in matches[0] and '"không"' not in matches[0]
