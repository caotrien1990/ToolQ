"""Phase 2 validation: measure the BGE-M3 sparse channel's recall@k on the 85
golden queries, to decide whether a sparse channel raises the retrieval ceiling
past the current union (0.859) / dense (0.482)."""
import sqlite3, json, os, time, collections
from typing import cast
HOME = r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ"
os.environ.setdefault("HF_HUB_DISABLE_SYMLINKS_WARNING", "1")
from FlagEmbedding import BGEM3FlagModel

def main():
    lib = sqlite3.connect("file:%s?mode=ro" % os.path.join(HOME,"librarian.db").replace("\\","/"), uri=True); lib.row_factory = sqlite3.Row
    spx = sqlite3.connect("file:%s?mode=ro" % os.path.join(HOME,"sparse_index.db").replace("\\","/"), uri=True)
    # load sparse index: chunk_id -> {token:weight}
    t0=time.monotonic()
    idx = {}
    for cid, sj in spx.execute("SELECT chunk_id, sparse_json FROM rag_chunks_sparse"):
        idx[int(cid)] = json.loads(sj)
    print("sparse index loaded: %d chunks %.0fs" % (len(idx), time.monotonic()-t0), flush=True)
    # chunk -> point
    c2p = {int(r[0]): int(r[1]) for r in lib.execute("SELECT id, point_id FROM rag_chunks WHERE point_id IS NOT NULL")}
    # golden batch
    lb = lib.execute("SELECT batch_id FROM real_golden_queries ORDER BY built_at DESC, id DESC LIMIT 1").fetchone()[0]
    qs = lib.execute("SELECT query_text, qtype, source_point_id FROM real_golden_queries WHERE batch_id=? ORDER BY id", (lb,)).fetchall()
    m = BGEM3FlagModel('BAAI/bge-m3', use_fp16=False)
    qtexts = [r["query_text"] for r in qs]
    out = m.encode(qtexts, return_dense=False, return_sparse=True, return_colbert_vecs=False, batch_size=16)
    qsp = cast(list[dict[str, float]], out["lexical_weights"])  # encode(list) sparse output
    depths=[5,10,20,50]
    cov={d:0 for d in depths}; byqt=collections.defaultdict(lambda:{"n":0,"h5":0}); N=0; dump={}
    items=list(idx.items())
    for r, qw in zip(qs, qsp):
        src=int(r["source_point_id"]); qt=r["qtype"]; N+=1; byqt[qt]["n"]+=1
        qw={str(k):float(v) for k,v in qw.items()}
        scored=[]
        for cid, cw in items:
            s=0.0
            for tk,wv in qw.items():
                cv=cw.get(tk)
                if cv: s+=wv*cv
            if s>0: scored.append((s,cid))
        scored.sort(reverse=True)
        pts=[]; seen=set()
        for s,cid in scored[:60]:
            p=c2p.get(cid)
            if p and p not in seen: seen.add(p); pts.append(p)
        for d in depths:
            if src in set(pts[:d]): cov[d]+=1
        if src in set(pts[:5]): byqt[qt]["h5"]+=1
        dump[str(src)] = (pts.index(src)+1) if src in pts else 9999
    # dump per-query: source_point -> best sparse rank of gold (or 9999)
    import json as _json
    open(os.path.join(HOME,"sparse_gold.json"),"w").write(_json.dumps(dump))
    n=max(1,N)
    print("=== BGE-M3 SPARSE channel coverage (N=%d) ===" % N)
    for d in depths: print("  point in sparse top-%-3d: %.3f (%d/%d)" % (d, cov[d]/n, cov[d], N))
    for qt in sorted(byqt):
        b=byqt[qt]; print("    %-11s @5=%.3f (%d/%d)" % (qt, b["h5"]/max(1,b["n"]), b["h5"], b["n"]))

if __name__=="__main__":
    main()
