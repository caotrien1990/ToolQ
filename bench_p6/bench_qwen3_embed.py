# -*- coding: utf-8 -*-
"""
Phase 6 Step 25 - Qwen3-Embedding-0.6B benchmark harness (vs BGE-M3 baseline).
Read-only w.r.t. librarian.db (sqlite mode=ro). Calls only http://127.0.0.1:8093/embedding.
Loads all vector_chunks_semantic (qwen3-embed-06b-q8) into RAM, runs 25 truth-set queries,
computes recall@1/3/5, MRR, latency (mean/p95). Prints JSON summary to stdout.

Usage:
    python bench_qwen3_embed.py [TRUTH_SET_JSON]
Default TRUTH_SET_JSON = D:/BR/A_Q_devineupgrade_breakdown_plan2nd/phase6/S25_TRUTH_SET_25Q.json
"""
import sys, os, json, time, sqlite3, struct
import sys
import urllib.request
import numpy as np

DB_PATH = "D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db"
EMB_URL = "http://127.0.0.1:8093/embedding"
DEFAULT_TRUTH = "D:/BR/A_Q_devineupgrade_breakdown_plan2nd/phase6/S25_TRUTH_SET_25Q.json"
TOP_K = 5


def embed(text, timeout=30):
    """POST {input: text} to /embedding, return 1D float32 numpy vector (dim 1024).

    Returns None on network error (URLError/connection refused) so the caller
    can emit a clean JSON error summary instead of a raw traceback (STT-13).
    """
    payload = json.dumps({"input": text}).encode("utf-8")
    req = urllib.request.Request(
        EMB_URL, data=payload,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = json.loads(r.read())
        # OpenAI-batch style: [{"index":0,"embedding":[[vec]]}] (nested) or [vec]
        item = data[0] if isinstance(data, list) else data
        emb = item["embedding"]
        if isinstance(emb, list) and emb and isinstance(emb[0], list):
            emb = emb[0]
    except (urllib.error.URLError, OSError, ValueError, KeyError, TypeError) as e:
        # STT-13: catch network + malformed-response (non-JSON, missing key, type mismatch)
        print(f"# embed error: {type(e).__name__}: {e}", file=sys.stderr)
        return None
    return np.asarray(emb, dtype=np.float32)


def load_vectors():
    """Read-only load of all BGE-M3 semantic vectors into a normalized matrix."""
    con = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    cur = con.cursor()
    rows = cur.execute(
        "SELECT chunk_id, point_id, embedding, dim, model_version "
        "FROM vector_chunks_semantic").fetchall()
    con.close()

    # Prefer a single model_version; if duplicates per chunk_id, keep bge-m3-q8
    by_chunk = {}
    dim_seen = set()
    mv_counts = {}
    for chunk_id, point_id, blob, dim, mv in rows:
        dim_seen.add(dim)
        mv_counts[mv] = mv_counts.get(mv, 0) + 1
        vec = np.frombuffer(blob, dtype=np.float32).copy()
        if vec.shape[0] != dim:
            raise ValueError(f"dim mismatch chunk_id={chunk_id}: blob={vec.shape[0]} dim={dim}")
        prev = by_chunk.get(chunk_id)
        if prev is None or (mv == "qwen3-embed-06b-q8" and prev[2] != "qwen3-embed-06b-q8"):
            by_chunk[chunk_id] = (point_id, vec, mv)

    chunk_ids = sorted(by_chunk.keys())
    mat = np.stack([by_chunk[c][1] for c in chunk_ids]).astype(np.float32)
    # L2 normalize rows
    norms = np.linalg.norm(mat, axis=1, keepdims=True)
    norms[norms == 0] = 1.0
    mat_norm = mat / norms
    point_map = {c: by_chunk[c][0] for c in chunk_ids}
    return chunk_ids, mat_norm, point_map, dim_seen, mv_counts, len(rows)


def percentile(arr, q):
    return float(np.percentile(np.asarray(arr, dtype=np.float64), q))


def main():
    truth_path = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_TRUTH
    with open(truth_path, "r", encoding="utf-8") as f:
        truth = json.load(f)

    chunk_ids, mat_norm, point_map, dim_seen, mv_counts, raw_rows = load_vectors()
    idx_of = {c: i for i, c in enumerate(chunk_ids)}
    n_vectors = len(chunk_ids)

    print(f"# vectors loaded: {n_vectors} (raw rows={raw_rows}, dim={sorted(dim_seen)}, "
          f"model_versions={mv_counts})", file=sys.stderr)

    # Warmup (excluded from metrics)
    t0 = time.perf_counter()
    warmup = embed("warmup baseline query memory librarian")
    if warmup is None:
        print(json.dumps({"bench": "embedding_qwen3_06b", "error":
            f"embedding server unreachable or malformed response at {EMB_URL}"}))
        sys.exit(1)  # STT-13: non-zero exit so CI can distinguish failure
    print(f"# warmup embed: {(time.perf_counter()-t0)*1000:.1f} ms", file=sys.stderr)

    per_query = []
    recalls = {1: 0, 3: 0, 5: 0}
    mrr_sum = 0.0
    latencies = []
    missing_truth_ids = []
    embed_times = []

    for q in truth:
        text = q["query"]
        truth_cid = q["truth_chunk_id"]

        t_start = time.perf_counter()
        qv = embed(text)
        if qv is None:
            print(json.dumps({"bench": "embedding_qwen3_06b", "error":
                f"embedding server unreachable at {EMB_URL} during query"}))
            return
        t_emb = time.perf_counter()
        qn = qv / (np.linalg.norm(qv) + 1e-12)
        sims = mat_norm @ qn                       # cosine vs all vectors
        order = np.argsort(-sims)                  # descending
        ranked_cids = [chunk_ids[i] for i in order]

        t_end = time.perf_counter()
        lat_ms = (t_end - t_start) * 1000.0
        emb_ms = (t_emb - t_start) * 1000.0
        latencies.append(lat_ms)
        embed_times.append(emb_ms)

        top5 = ranked_cids[:TOP_K]
        # rank of truth in full ranking (1-indexed); 0 if absent
        try:
            rank = ranked_cids.index(truth_cid) + 1
        except ValueError:
            rank = 0
            missing_truth_ids.append(truth_cid)
            print(f"WARNING missing truth_chunk_id in corpus: {truth_cid}",
                  file=sys.stderr)
        hit5 = truth_cid in top5
        for k in (1, 3, 5):
            if truth_cid in ranked_cids[:k]:
                recalls[k] += 1
        if rank > 0:
            mrr_sum += 1.0 / rank

        per_query.append({
            "query": text,
            "truth_chunk_id": truth_cid,
            "truth_point_id": q.get("truth_point_id"),
            "subject": q.get("subject"),
            "rank": rank,
            "hit_at_5": bool(hit5),
            "top5_chunk_ids": top5,
            "top5_scores": [float(sims[i]) for i in order[:TOP_K]],
            "latency_ms": round(lat_ms, 3),
            "embed_ms": round(emb_ms, 3),
        })

    n_q = len(truth)
    result = {
        "bench": "embedding_qwen3_06b",
        "model_version": "qwen3-embed-06b-q8",
        "embedding_endpoint": EMB_URL,
        "db": DB_PATH,
        "truth_set": truth_path,
        "n_vectors": n_vectors,
        "n_query": n_q,
        "missing_truth_ids": missing_truth_ids,
        "recall_at_1": round(recalls[1] / n_q, 4),
        "recall_at_3": round(recalls[3] / n_q, 4),
        "recall_at_5": round(recalls[5] / n_q, 4),
        "mrr": round(mrr_sum / n_q, 4),
        "mean_latency_ms": round(sum(latencies) / n_q, 3),
        "p95_latency_ms": round(percentile(latencies, 95), 3),
        "mean_embed_ms": round(sum(embed_times) / n_q, 3),
        "p95_embed_ms": round(percentile(embed_times, 95), 3),
        "dim": sorted(dim_seen),
        "model_version_counts": mv_counts,
        "per_query": per_query,
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
