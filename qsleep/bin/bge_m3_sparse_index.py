"""Phase 2: encode BGE-M3 learned-sparse weights for every live rag_chunk into a
side DB (sparse_index.db), so a sparse retrieval channel can complement the
existing dense/fts/hash channels. CPU FlagEmbedding; one-time indexing."""
import sqlite3, json, os, time, sys
from typing import cast
HOME = r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ"
os.environ.setdefault("HF_HUB_DISABLE_SYMLINKS_WARNING", "1")
from FlagEmbedding import BGEM3FlagModel
SRC = os.path.join(HOME, "librarian.db")
DST = os.path.join(HOME, "sparse_index.db")
def main():
    t0 = time.monotonic()
    m = BGEM3FlagModel('BAAI/bge-m3', use_fp16=True)
    src = sqlite3.connect("file:%s?mode=ro" % SRC.replace("\\","/"), uri=True); src.row_factory = sqlite3.Row
    rows = src.execute("SELECT id, chunk_text FROM rag_chunks WHERE COALESCE(deleted_at,'')='' AND LENGTH(TRIM(COALESCE(chunk_text,'')))>0 ORDER BY id").fetchall()
    src.close()
    print("chunks to encode:", len(rows), flush=True)
    dst = sqlite3.connect(DST)
    dst.execute("CREATE TABLE IF NOT EXISTS rag_chunks_sparse(chunk_id INTEGER PRIMARY KEY, sparse_json TEXT NOT NULL, model TEXT, updated_at TEXT)")
    dst.commit()
    done = {r[0] for r in dst.execute("SELECT chunk_id FROM rag_chunks_sparse")}
    todo = [r for r in rows if r["id"] not in done]
    print("already done:", len(done), " todo:", len(todo), flush=True)
    B = 32
    for off in range(0, len(todo), B):
        batch = todo[off:off+B]
        texts = [(r["chunk_text"] or "")[:2000] for r in batch]
        out = m.encode(texts, return_dense=False, return_sparse=True, return_colbert_vecs=False, batch_size=B)
        sp = cast(list[dict[str, float]], out["lexical_weights"])  # encode(list) sparse output
        for r, w in zip(batch, sp):
            wj = {str(k): round(float(v),5) for k,v in w.items() if float(v) > 0.01}
            dst.execute("INSERT OR REPLACE INTO rag_chunks_sparse(chunk_id,sparse_json,model,updated_at) VALUES(?,?,?,?)",
                        (int(r["id"]), json.dumps(wj), "bge-m3", time.strftime("%Y-%m-%dT%H:%M:%S")))
        dst.commit()
        if (off//B) % 20 == 0:
            print("  %d/%d  %.0fs" % (off+len(batch), len(todo), time.monotonic()-t0), flush=True)
    print("DONE %d encoded in %.0fs" % (len(todo), time.monotonic()-t0), flush=True)
    dst.close()
if __name__ == "__main__":
    main()
