from __future__ import annotations
import importlib.util
import sqlite3
import sys
from pathlib import Path
import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
sys.path.insert(0, str(BIN)) if str(BIN) not in sys.path else None

def _routes():
    spec = importlib.util.spec_from_file_location("routes_read_sparse_test", BIN / "clm_lib" / "routes_read.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod

def _hit(cid):
    return {"id":cid,"raw_turn_id":cid,"score":1.0,"source":"sparse","writer":"w","project":"p","subject":"s","subtopic":"t","snippet":"body","source_ref":"x:1","mood":"neutral","priority":1}

def _stub(monkeypatch, mod, sparse):
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setattr(mod, "schema_hint_fast_path", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "fts_query", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "vector_query", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "_semantic_hits", lambda *_: ([], None))
    monkeypatch.setattr(mod, "sparse_query", sparse, raising=False)
    monkeypatch.setattr(mod, "filter_hits_by_zone", lambda _c,h,_z,_s:h, raising=False)
    monkeypatch.setattr(mod, "_finalize_hit_ranking", lambda h,_q,top_k:h[:top_k], raising=False)

def test_default_on_calls_sparse(monkeypatch):
    mod = _routes(); calls = []
    def sparse(conn, q, k, trace=None):
        calls.append((q, k, trace)); return ([], None)
    _stub(monkeypatch, mod, sparse)
    monkeypatch.delenv("CLM_SPARSE", raising=False)
    trace={}
    assert mod._hybrid_retrieve(sqlite3.connect(":memory:"),"q",3,[],None,10,trace)==[]
    # default is ON (Anh duyet default-on): sparse must be called
    assert len(calls) > 0
    assert any(k.endswith(".sparse") for k in trace["channels"])

def test_kill_switch_clm_sparse_0_turns_off_sparse(monkeypatch):
    mod = _routes(); calls = []
    def sparse(conn, q, k, trace=None):
        calls.append((q, k, trace)); return ([], None)
    _stub(monkeypatch, mod, sparse)
    # explicit CLM_SPARSE=0 must disable sparse even though default is ON
    monkeypatch.setenv("CLM_SPARSE", "0")
    trace={}
    assert mod._hybrid_retrieve(sqlite3.connect(":memory:"),"q",3,[],None,10,trace)==[]
    assert calls == []
    assert not any(k.endswith(".sparse") for k in trace["channels"])

def test_on_wires_weight_label_trace_and_fail_open_error(monkeypatch):
    mod=_routes(); calls=[]
    def sparse(conn,q,k,trace):
        calls.append((q,k,trace)); return [_hit(7)], "encoder_error:down"
    _stub(monkeypatch,mod,sparse); monkeypatch.setenv("CLM_SPARSE","1")
    import clm_lib.embed as embed
    captured={}
    def fuse(*groups,**kw): captured.update(kw); return [h for g in groups for h in g]
    monkeypatch.setattr(embed,"rrf_fuse",fuse)
    monkeypatch.setattr(mod,"_read_rerank_cache",lambda *_:({},"cache_miss"))
    import clm_lib.rerank as rerank
    monkeypatch.setattr(rerank,"rerank",lambda *_a,**_k:None)
    conn=sqlite3.connect(":memory:"); conn.execute("CREATE TABLE rag_chunks(id INTEGER, chunk_text TEXT)")
    trace={}; out=mod._hybrid_retrieve(conn,"needle",3,[],None,10,trace)
    assert [h["id"] for h in out]==[7]
    assert calls[0][:2]==("needle",10)
    assert captured["labels"][-1]=="raw.sparse"
    assert captured["weights"][-1]==pytest.approx(0.9)
    assert trace["channels"]["raw.sparse"]==1 and "raw.sparse" in trace["stage_ms"]
    assert trace["sparse_errors"]==[{"branch":"raw","error":"encoder_error:down"}]

def _load_api():
    spec = importlib.util.spec_from_file_location("clm_librarian_api", BIN / "clm_librarian_api.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules["clm_librarian_api"] = mod
    spec.loader.exec_module(mod)
    return mod

def test_api_bootstrap_binding_supplies_sparse_query(monkeypatch):
    _load_api()
    mod = _routes()
    mod._bind_api_globals()
    _stub(monkeypatch, mod, lambda *_a, **_k: ([], None))
    monkeypatch.setenv("CLM_SPARSE", "1")
    assert mod._hybrid_retrieve(sqlite3.connect(":memory:"), "q", 3, [], None, 10, {}) == []

def test_direct_module_sparse_on_without_binding_fails_clearly(monkeypatch):
    mod = _routes()
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setenv("CLM_SPARSE", "1")
    monkeypatch.setattr(mod, "schema_hint_fast_path", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "fts_query", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "vector_query", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "_semantic_hits", lambda *_: ([], None))
    with pytest.raises(NameError, match="sparse_query"):
        mod._hybrid_retrieve(sqlite3.connect(":memory:"), "q", 3, [], None, 10, {})


def _pool_hit(cid, source="fts", score=1.0):
    hit = _hit(cid)
    hit.update({"source": source, "score": score, "snippet": f"doc-{cid}"})
    return hit


def _run_pool(monkeypatch, *, fts, semantic, sparse, enabled, top_k=30):
    mod = _routes()
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setenv("CLM_SPARSE", "1" if enabled else "0")
    # These tests pin the pre-P0 sparse-reserve pool behaviour. The P0 default
    # is CLM_POOL_MODE=rrf (pool = rrf_fused[:30], no reserve), so we explicitly
    # select legacy mode here; the rrf branch is covered in test_pool_mode.py.
    monkeypatch.setenv("CLM_POOL_MODE", "legacy")
    monkeypatch.setattr(mod, "schema_hint_fast_path", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "fts_query", lambda *_: list(fts), raising=False)
    monkeypatch.setattr(mod, "vector_query", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "_semantic_hits", lambda *_: (list(semantic), None))
    monkeypatch.setattr(mod, "sparse_query", lambda *_a, **_k: (list(sparse), None), raising=False)
    monkeypatch.setattr(mod, "filter_hits_by_zone", lambda _c, h, _z, _s: h, raising=False)
    monkeypatch.setattr(mod, "_finalize_hit_ranking", lambda h, _q, k: h[:k], raising=False)
    monkeypatch.setattr(mod, "_read_rerank_cache", lambda *_: ({}, "cache_miss"))
    import clm_lib.embed as embed
    monkeypatch.setattr(embed, "rrf_fuse", lambda *groups, **_kw: [h for group in groups for h in group])
    import clm_lib.rerank as rerank
    captured = {}
    def capture_pool(_query, docs, top_n=None, timeout=None):
        captured["ids"] = [int(doc.removeprefix("doc-")) for doc in docs]
        return [(i, float(len(docs) - i)) for i in range(len(docs))]
    monkeypatch.setattr(rerank, "rerank", capture_pool)
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE rag_chunks(id INTEGER, chunk_text TEXT, point_id INTEGER)")
    all_hits = {}
    for hit in [*fts, *semantic, *sparse]:
        try:
            cid = int(hit["id"])
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        all_hits[cid] = hit
    conn.executemany("INSERT INTO rag_chunks(id, chunk_text, point_id) VALUES(?,?,NULL)", [(cid, f"doc-{cid}") for cid in all_hits])
    trace = {}
    out = mod._hybrid_retrieve(conn, "q", top_k, [], None, 100, trace)
    return captured.get("ids", []), out, trace


def test_sparse_off_pool_matches_legacy_channel_order(monkeypatch):
    fts = [_pool_hit(i) for i in range(1, 21)]
    semantic = [_pool_hit(i, "semantic") for i in range(11, 51)]
    pool, _out, trace = _run_pool(monkeypatch, fts=fts, semantic=semantic, sparse=[_pool_hit(90, "sparse")], enabled=False)
    assert pool == list(range(1, 31))
    assert "sparse_admission" not in trace


def test_sparse_only_admitted_when_semantic_has_fifty(monkeypatch):
    semantic = [_pool_hit(i, "semantic") for i in range(1, 51)]
    pool, out, trace = _run_pool(monkeypatch, fts=[], semantic=semantic, sparse=[_pool_hit(999, "sparse", 9.0)], enabled=True)
    assert pool == [*range(1, 26), 999, *range(26, 30)]
    assert 999 in [h["id"] for h in out]
    assert trace["sparse_admission"] == {"retrieved": 1, "sparse_only_available": 1, "sparse_only_admitted": 1, "sparse_in_final_top_k": 1, "baseline_displacement": 1, "pool_mode": "legacy"}


def test_sparse_overlap_does_not_consume_reserved_slot(monkeypatch):
    semantic = [_pool_hit(i, "semantic") for i in range(1, 51)]
    sparse = [_pool_hit(1, "sparse", 100.0), *[_pool_hit(i, "sparse", 100.0 - i) for i in range(101, 106)]]
    pool, _out, trace = _run_pool(monkeypatch, fts=[], semantic=semantic, sparse=sparse, enabled=True)
    assert pool == [*range(1, 26), *range(101, 106)]
    assert trace["sparse_admission"]["sparse_only_available"] == 5
    assert trace["sparse_admission"]["sparse_only_admitted"] == 5
    assert trace["sparse_admission"]["baseline_displacement"] == 5


def test_sparse_shortfall_backfills_baseline_tail(monkeypatch):
    semantic = [_pool_hit(i, "semantic") for i in range(1, 51)]
    sparse = [_pool_hit(102, "sparse", 1.0), _pool_hit(101, "sparse", 1.0)]
    pool, _out, trace = _run_pool(monkeypatch, fts=[], semantic=semantic, sparse=sparse, enabled=True)
    assert pool == [*range(1, 26), 101, 102, 26, 27, 28]
    assert len(pool) == 30
    assert trace["sparse_admission"]["baseline_displacement"] == 2


def test_sparse_pool_is_bounded_deduplicated_and_deterministic(monkeypatch):
    semantic = [_pool_hit(i, "semantic") for i in range(1, 51)]
    sparse = [_pool_hit(202, "sparse", 3.0), _pool_hit(201, "sparse", 3.0), _pool_hit(201, "sparse", 3.0), *[_pool_hit(i, "sparse", 2.0) for i in range(203, 210)]]
    first, _out, _trace = _run_pool(monkeypatch, fts=[], semantic=semantic, sparse=sparse, enabled=True)
    second, _out, _trace = _run_pool(monkeypatch, fts=[], semantic=semantic, sparse=sparse, enabled=True)
    assert first == second
    assert len(first) == 30 == len(set(first))
    assert first[25:] == [201, 202, 203, 204, 205]


@pytest.mark.parametrize("bad_score", [None, "bad", float("nan"), float("inf")])
def test_sparse_malformed_score_is_dropped_fail_open(monkeypatch, bad_score):
    sparse = [_pool_hit(700, "sparse", bad_score), _pool_hit(701, "sparse", 2.0)]
    pool, out, trace = _run_pool(
        monkeypatch, fts=[], semantic=[], sparse=sparse, enabled=True,
    )
    assert pool == [701]
    assert [h["id"] for h in out] == [701]
    assert trace["sparse_admission"] == {
        "retrieved": 2,
        "sparse_only_available": 1,
        "sparse_only_admitted": 1,
        "sparse_in_final_top_k": 1,
        "baseline_displacement": 0,
        "pool_mode": "legacy",
    }


def test_sparse_invalid_id_is_dropped(monkeypatch):
    invalid = _pool_hit(702, "sparse", 3.0)
    invalid["id"] = "not-an-int"
    pool, out, trace = _run_pool(
        monkeypatch, fts=[], semantic=[],
        sparse=[invalid, _pool_hit(703, "sparse", 2.0)], enabled=True,
    )
    assert pool == [703]
    assert [h["id"] for h in out] == [703]
    assert trace["sparse_admission"]["retrieved"] == 2
    assert trace["sparse_admission"]["sparse_only_available"] == 1


def test_empty_baseline_and_sparse_pool_returns_empty(monkeypatch):
    pool, out, trace = _run_pool(
        monkeypatch, fts=[], semantic=[], sparse=[], enabled=True,
    )
    assert pool == []
    assert out == []
    assert "sparse_admission" not in trace


def test_sparse_final_count_includes_only_sparse_origin_ids(monkeypatch):
    semantic = [_pool_hit(i, "semantic") for i in range(1, 51)]
    sparse = [_pool_hit(1, "sparse", 9.0), _pool_hit(101, "sparse", 8.0)]
    _pool, out, trace = _run_pool(
        monkeypatch, fts=[], semantic=semantic, sparse=sparse, enabled=True,
    )
    assert [h["id"] for h in out][:27] == [*range(1, 26), 101, 26]
    assert trace["sparse_admission"]["sparse_in_final_top_k"] == 2


def test_sparse_raw_retrieved_and_unique_available_telemetry(monkeypatch):
    duplicate = _pool_hit(801, "sparse", 3.0)
    pool, _out, trace = _run_pool(
        monkeypatch, fts=[], semantic=[],
        sparse=[duplicate, dict(duplicate), _pool_hit(802, "sparse", 2.0)],
        enabled=True,
    )
    assert pool == [801, 802]
    assert trace["sparse_admission"]["retrieved"] == 3
    assert trace["sparse_admission"]["sparse_only_available"] == 2
