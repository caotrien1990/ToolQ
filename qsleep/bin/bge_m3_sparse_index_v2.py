"""Phase A side-by-side sparse index build: identical encoder/settings as
bge_m3_sparse_index.py, but writes to sparse_index_v2.db so the PRODUCTION
sparse_index.db is never touched. Phase B will diff/validate v2 before swap.

Incremental by default (INSERT OR REPLACE on existing chunk_id rows) so a
partially-built v2 can be resumed. Pass --reset to drop the table and re-encode
from zero (use only when v2 is being rebuilt from a clean slate).

Run:  .venv_bge_m3/Scripts/python.exe qsleep/bin/bge_m3_sparse_index_v2.py [--reset]
"""
import argparse, sqlite3, json, os, time
HOME = r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ"
os.environ.setdefault("HF_HUB_DISABLE_SYMLINKS_WARNING", "1")
from FlagEmbedding import BGEM3FlagModel

SRC = os.path.join(HOME, "librarian.db")
DST = os.path.join(HOME, "sparse_index_v2.db")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--reset", action="store_true",
                    help="drop existing rag_chunks_sparse in v2 before rebuilding")
    args = ap.parse_args()

    t0 = time.monotonic()
    m = BGEM3FlagModel("BAAI/bge-m3", use_fp16=True)
    src = sqlite3.connect("file:%s?mode=ro" % SRC.replace("\\", "/"), uri=True)
    src.row_factory = sqlite3.Row
    rows = src.execute(
        "SELECT id, chunk_text FROM rag_chunks "
        "WHERE COALESCE(deleted_at,'')='' AND LENGTH(TRIM(COALESCE(chunk_text,'')))>0 "
        "ORDER BY id"
    ).fetchall()
    src.close()
    print("chunks to encode (live):", len(rows), flush=True)

    dst = sqlite3.connect(DST)
    if args.reset:
        dst.execute("DROP TABLE IF EXISTS rag_chunks_sparse")
        dst.commit()
        print("reset: dropped existing rag_chunks_sparse in v2", flush=True)
    dst.execute(
        "CREATE TABLE IF NOT EXISTS rag_chunks_sparse("
        "chunk_id INTEGER PRIMARY KEY, sparse_json TEXT NOT NULL, model TEXT, updated_at TEXT)"
    )
    dst.commit()

    done = {r[0] for r in dst.execute("SELECT chunk_id FROM rag_chunks_sparse")}
    todo = [r for r in rows if r["id"] not in done]
    print("already done:", len(done), " todo:", len(todo), flush=True)

    B = 32
    for off in range(0, len(todo), B):
        batch = todo[off:off + B]
        texts = [(r["chunk_text"] or "")[:2000] for r in batch]
        out = m.encode(texts, return_dense=False, return_sparse=True,
                       return_colbert_vecs=False, batch_size=B)
        sp = out["lexical_weights"]
        for r, w in zip(batch, sp):
            # FlagEmbedding returns lexical_weights as a list of dicts; cast
            # explicitly so pyright does not assume numpy ndarray.
            wd = dict(w)
            wj = {str(k): round(float(v), 5) for k, v in wd.items() if float(v) > 0.01}
            dst.execute(
                "INSERT OR REPLACE INTO rag_chunks_sparse(chunk_id,sparse_json,model,updated_at) "
                "VALUES(?,?,?,?)",
                (int(r["id"]), json.dumps(wj), "bge-m3", time.strftime("%Y-%m-%dT%H:%M:%S")),
            )
        dst.commit()
        if (off // B) % 20 == 0:
            print("  %d/%d  %.0fs" % (off + len(batch), len(todo), time.monotonic() - t0), flush=True)
    print("DONE %d encoded in %.0fs  -> %s" % (len(todo), time.monotonic() - t0, DST), flush=True)
    dst.close()


if __name__ == "__main__":
    main()
