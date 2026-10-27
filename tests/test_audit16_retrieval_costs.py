"""WHY: exact hash ranking must not materialize the corpus; checkpoints and admission must be honest."""
import array
import heapq
import sqlite3
import sys
from types import SimpleNamespace

import pytest
import clm_librarian_api as api
import clm_librarian_vector as lv
from clm_lib import routes_read as rr, retrieval_deadline as wall, retrieval_post_budget as post


class StreamConnection:
    def __init__(self, conn):
        self.conn = conn
        self.batch_sizes = []
        self.closed = 0

    def execute(self, sql, args=()):
        cursor = self.conn.execute(sql, args)
        if "SELECT v.vector_blob" not in sql:
            return cursor
        owner = self

        class Cursor:
            def fetchall(self):
                raise AssertionError("corpus fetchall must never allocate every BLOB")
            def fetchmany(self, size):
                owner.batch_sizes.append(size)
                assert 0 < size <= 1024
                return cursor.fetchmany(size)
            def close(self):
                owner.closed += 1
                cursor.close()
        return Cursor()


@pytest.fixture
def corpus(monkeypatch):
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript("""
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, deleted_at);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, deleted_at, verify_status, qwen_verify_status);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, raw_turn_id, point_id, deleted_at,
            writer, project, subject, subtopic, chunk_text, source_path, source_line_start);
        CREATE TABLE vector_chunks(chunk_id INTEGER PRIMARY KEY, model, vector_blob, mood, priority, deleted_at);
        CREATE TABLE vector_chunks_v2(chunk_id INTEGER PRIMARY KEY, model, vector_blob, mood, priority, deleted_at);
    """)
    q = array.array("f", [1.] + [0.] * 383)
    records = []
    for cid in range(1, 1030):
        score = 1. if cid in (1, 1029) else (cid % 7) / 10.
        vector = array.array("f", [score] + [0.] * 383)
        mood = "angry" if cid % 13 == 0 else "neutral"
        db.execute("INSERT INTO raw_turns VALUES(?,?)", (cid, "t" if cid == 2 else None))
        db.execute("INSERT INTO distilled_points VALUES(?,?,?,?)",
                   (cid, "t" if cid == 3 else None, "quarantine" if cid == 4 else None,
                    "rejected" if cid == 5 else None))
        db.execute("INSERT INTO rag_chunks VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                   (cid, cid, cid, "t" if cid == 6 else None, "A", "p", "s", "", "body", "fixture", 1))
        db.execute("INSERT INTO vector_chunks VALUES(?,?,?,?,?,?)",
                   (cid, lv.MODEL, vector.tobytes(), mood, 1, "t" if cid == 7 else None))
        if cid not in range(2, 8):
            records.append((cid, vector, mood))
    # Preferred namespace suppresses an older duplicate even below threshold.
    db.execute("INSERT INTO vector_chunks_v2 VALUES(?,?,?,?,?,?)",
               (1, lv.MODEL_V2, array.array("f", [.01] + [0.] * 383).tobytes(), "neutral", 1, None))
    expected = [(cid, lv.dot(q, vec) * (1.5 if mood == "angry" else 1.))
                for cid, vec, mood in records if cid != 1]
    expected = sorted((r for r in expected if r[1] >= .12), key=lambda r: r[1], reverse=True)[:12]
    monkeypatch.setattr(api, "ensure_bin_path", lambda: None)
    monkeypatch.setattr(api, "VECTOR_SCORE_MIN", .12)
    monkeypatch.setattr(api, "VECTOR_ANGRY_BOOST", 1.5)
    monkeypatch.setattr(lv, "embed", lambda query: q)
    monkeypatch.setattr(lv, "vector_search_sources",
                        lambda c: [(lv.QWEN_VECTOR_TABLE, lv.MODEL_V2, 0), (lv.LEGACY_VECTOR_TABLE, lv.MODEL, 1)])
    moods = []
    monkeypatch.setattr(lv, "detect_mood", lambda query: moods.append(query) or "angry")
    monkeypatch.setattr(api, "row_to_hit", lambda row, score, source: {"id": row["id"], "score": score, "source": source})
    monkeypatch.setattr(api, "add_zone_metadata", lambda conn, hits: hits)
    errors = []
    monkeypatch.setattr(api, "log_event", errors.append)
    yield StreamConnection(db), expected, moods, errors
    db.close()


@pytest.mark.parametrize("numpy_available", [True, False])
def test_exact_vector_topk_streams_all_rows_keeps_filters_namespace_and_ties(corpus, monkeypatch, numpy_available):
    conn, expected, moods, errors = corpus
    if numpy_available:
        # WHY: scoring may not fall back to a Python dimension loop per row.
        monkeypatch.setattr(lv, "dot", lambda *a: pytest.fail("numpy path called scalar dot"))
    else:
        monkeypatch.setitem(sys.modules, "numpy", None)
    sizes = []
    push = heapq.heappush
    def bounded_push(heap, item):
        push(heap, item)
        sizes.append(len(heap))
    monkeypatch.setattr(heapq, "heappush", bounded_push)
    hits = api.vector_query(conn, "angry fixture", 12)
    assert [(h["id"], h["score"]) for h in hits] == expected, errors
    assert 1029 in [h["id"] for h in hits]  # no arbitrary first-N SQL cap
    assert len(conn.batch_sizes) >= 3 and conn.closed == 2
    assert max(sizes) <= 12
    assert moods == ["angry fixture"]
    assert not errors


@pytest.mark.parametrize("broken", [False, True])
def test_checkpoint_db_work_is_timed_even_when_policy_fails(monkeypatch, broken):
    clock = [0.]
    monkeypatch.setattr(rr.time, "perf_counter", lambda: clock[0])
    monkeypatch.setattr(rr, "_env_flag", lambda *a: False)
    def filter_hits(*args):
        clock[0] += 2.75
        if broken:
            raise sqlite3.OperationalError("fixture")
        return [{"id": 1}]
    monkeypatch.setattr(rr, "filter_hits_by_zone", filter_hits, raising=False)
    saved = []
    monkeypatch.setattr(wall, "_CHECKPOINT", lambda stage, trace, hits: saved.append(hits))
    trace = {"stage_ms": {"raw.fts": 100.}}
    result = rr._checkpoint_fts(None, [{"id": 1}], [], [], 5, "raw.fts", trace)
    assert trace["stage_ms"]["raw.fts.checkpoint"] == 2750.
    assert trace["stage_ms"]["raw.fts"] == 100.  # separate, no double counting
    assert result == ([] if broken else [{"id": 1}])
    assert saved == ([None] if broken else [[{"id": 1}]])


@pytest.mark.parametrize("elapsed,admitted", [(12.6, True), (16., True), (17.9, False)])
def test_semantic_admission_uses_available_budget_not_obsolete_six_second_floor(monkeypatch, elapsed, admitted):
    from clm_lib import stage_budget
    clock = [0.]
    monkeypatch.setattr(stage_budget, "stage_budget_enabled", lambda: True)
    monkeypatch.setattr(stage_budget, "get_budget", lambda: SimpleNamespace(stage="S0", rerank_s=5., as_dict=lambda: {}))
    monkeypatch.setattr(wall, "budget_seconds", lambda: 40.)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", 40.)
    monkeypatch.setattr(rr.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(rr.time, "perf_counter", lambda: clock[0])
    monkeypatch.setattr(rr, "_env_flag", lambda *a: False)
    for name in ("schema_hint_fast_path", "fts_query", "vector_query"):
        monkeypatch.setattr(rr, name, lambda *a: [], raising=False)
    seen = []
    def semantic(conn, query, k, deadline, diagnostics):
        seen.append((deadline, clock[0]))
        return [], None
    monkeypatch.setattr(rr, "_semantic_hits", semantic)
    quotas = {}
    def bounded(conn, budget, stage, fn, *args, **kwargs):
        quotas[stage] = budget
        if stage.endswith(".hash_vector"):
            clock[0] = elapsed
        return fn(*args), None
    monkeypatch.setattr(rr, "run_channel_bounded", bounded)
    monkeypatch.setattr(post, "exhausted", lambda start, trace, stage: stage == "raw.semantic.post")
    rr._hybrid_retrieve(None, "fixture", 5, [], [], 50, {})
    assert bool(seen) is admitted
    if admitted:
        assert seen == [(18., elapsed)]
        assert quotas["raw.semantic"] == pytest.approx(18. - elapsed)
    assert quotas["raw.fts"] == 4.  # retain measured lexical allowance


def test_expansion_stays_optional_and_keeps_raw_authoritative():
    from clm_query_expand import build_search_branches
    assert build_search_branches("unmapped fixture") == [("raw", "unmapped fixture", 1.)]
    branches = build_search_branches("codo")
    assert branches[0] == ("raw", "codo", 1.)
    assert branches[1][0] == "domain_expansion" and branches[1][2] == .25


def test_vector_batch_scoring_matches_scalar_sum_for_dense_vectors(corpus, monkeypatch):
    import random
    conn, _, _, errors = corpus
    randomizer = random.Random(1315)
    qvec = array.array("f", [randomizer.uniform(-1, 1) for _ in range(384)])
    monkeypatch.setattr(lv, "embed", lambda query: qvec)
    monkeypatch.setattr(lv, "vector_search_sources", lambda c: [(lv.LEGACY_VECTOR_TABLE, lv.MODEL, 1)])
    monkeypatch.setattr(api, "VECTOR_SCORE_MIN", -1000.)
    expected = []
    for cid in range(8, 1030):
        vec = array.array("f", [randomizer.uniform(-1, 1) for _ in range(384)])
        conn.conn.execute("UPDATE vector_chunks SET vector_blob=? WHERE chunk_id=?", (vec.tobytes(), cid))
        expected.append((cid, lv.dot(qvec, vec) * (1.5 if cid % 13 == 0 else 1.)))
    # Do not let the scalar oracle mask a wrong accelerated reduction/threshold.
    conn.conn.execute("UPDATE vector_chunks SET deleted_at='fixture' WHERE chunk_id<8")
    expected.sort(key=lambda item: item[1], reverse=True)
    hits = api.vector_query(conn, "dense", 25)
    assert [(hit["id"], hit["score"]) for hit in hits] == expected[:25], errors
