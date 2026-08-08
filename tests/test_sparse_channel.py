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

def test_default_off_never_calls_sparse(monkeypatch):
    mod = _routes(); calls = []
    _stub(monkeypatch, mod, lambda *a,**k:calls.append((a,k)))
    monkeypatch.delenv("CLM_SPARSE", raising=False)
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
