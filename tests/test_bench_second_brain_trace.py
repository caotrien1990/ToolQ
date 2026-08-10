from __future__ import annotations

import importlib.util
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
BENCH = ROOT / "benchmark" / "bench_second_brain_v1.py"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))


def _load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _hit(cid: int, source: str, score: float):
    return {
        "id": cid, "raw_turn_id": cid, "score": score,
        "source": source, "writer": "w", "project": "p",
        "subject": "s", "subtopic": "t", "snippet": f"doc-{cid}",
        "source_ref": "x:1", "mood": "neutral", "priority": 1,
    }


def _retrieve(monkeypatch, enabled: bool):
    mod = _load(BIN / "clm_lib" / "routes_read.py", f"routes_trace_{enabled}")
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setenv("CLM_SPARSE", "1")
    if enabled:
        monkeypatch.setenv("CLM_BENCH_TRACE", "1")
    else:
        monkeypatch.delenv("CLM_BENCH_TRACE", raising=False)
    fts = [_hit(1, "fts", 3.0), _hit(2, "fts", 2.0)]
    semantic = [_hit(3, "semantic", 1.5)]
    sparse = [_hit(4, "sparse", 4.0)]
    monkeypatch.setattr(mod, "schema_hint_fast_path", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "fts_query", lambda *_: list(fts), raising=False)
    monkeypatch.setattr(mod, "vector_query", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "_semantic_hits", lambda *_: (list(semantic), None))
    monkeypatch.setattr(mod, "sparse_query", lambda *_a, **_k: (list(sparse), None), raising=False)
    monkeypatch.setattr(mod, "filter_hits_by_zone", lambda _c, h, _z, _s: h, raising=False)
    monkeypatch.setattr(mod, "_finalize_hit_ranking", lambda h, _q, k: h[:k], raising=False)
    monkeypatch.setattr(mod, "_read_rerank_cache", lambda *_: ({}, "cache_miss"))
    import clm_lib.embed as embed
    import clm_lib.rerank as rerank
    monkeypatch.setattr(embed, "rrf_fuse", lambda *groups, **_kw: [h for group in groups for h in group])
    monkeypatch.setattr(rerank, "rerank", lambda _q, docs, **_kw: [(i, float(len(docs) - i)) for i in reversed(range(len(docs)))])
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE rag_chunks(id INTEGER, chunk_text TEXT, point_id INTEGER)")
    conn.executemany("INSERT INTO rag_chunks VALUES(?,?,?)", [(i, f"doc-{i}", i) for i in range(1, 5)])
    trace = {}
    out = mod._hybrid_retrieve(conn, "q", 4, [], None, 10, trace)
    return [int(h["id"]) for h in out], trace


def test_trace_off_preserves_output_and_trace_on_is_additive(monkeypatch):
    off_ids, off_trace = _retrieve(monkeypatch, False)
    on_ids, on_trace = _retrieve(monkeypatch, True)
    assert on_ids == off_ids
    assert off_trace["bench"] is None
    bench = on_trace["bench"]
    assert set(bench) == {
        "channel_candidates", "rrf_fused", "rerank_input",
        "rerank_output", "pre_rerank_top5", "post_rerank_top5",
    }
    assert bench["channel_candidates"]["raw.fts"] == [
        {"id": 1, "score": 3.0}, {"id": 2, "score": 2.0},
    ]
    assert bench["channel_candidates"]["raw.semantic"] == [{"id": 3, "score": 1.5}]
    assert bench["channel_candidates"]["raw.sparse"] == [{"id": 4, "score": 4.0}]
    assert bench["rrf_fused"] == [1, 2, 3, 4]
    assert bench["rerank_input"] == [1, 2, 3, 4]
    assert bench["pre_rerank_top5"] == [1, 2, 3, 4]
    assert bench["rerank_output"] == [4, 3, 2, 1]
    assert bench["post_rerank_top5"] == [4, 3, 2, 1]


def test_harness_copies_bench_trace_into_per_query(monkeypatch):
    bench_mod = _load(BENCH, "bench_second_brain_trace_harness")
    payload = {"channel_candidates": {}, "rrf_fused": [7], "rerank_input": [7], "rerank_output": [7], "pre_rerank_top5": [7], "post_rerank_top5": [7]}
    monkeypatch.setattr(bench_mod, "call_query", lambda *_a, **_k: {
        "ok": True, "hits": [{"id": 7, "point_id": 70}],
        "retrieval_trace": {"bench": payload}, "elapsed_ms": 1.0,
        "wall_ms": 2.0, "error": None, "http_status": 200,
    })
    row = {"id": 1, "query_text": "q", "qtype": "paraphrase", "source_point_id": 70, "expected_point_ids": "[70]"}
    result = bench_mod.run_pass(sqlite3.connect(":memory:"), [row], {7: 70}, "trace", "http://unused", 5, 10)
    assert result["per_query"][0]["bench_trace"] == payload
