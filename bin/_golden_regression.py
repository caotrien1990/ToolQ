import sqlite3, json, math, sys
from pathlib import Path
sys.path.insert(0, r"D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/bin")
from clm_librarian_vector import embed, dot, blob_to_vec

TOOLQ_ROOT = Path(r"D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ")
BASELINE = TOOLQ_ROOT / "golden_recall_baseline.json"

db = sqlite3.connect(str(TOOLQ_ROOT / "librarian.db"))
db.row_factory = sqlite3.Row

queries = db.execute("SELECT id, query_text, expected_point_id FROM golden_queries ORDER BY id").fetchall()

res = {"recall_at_5": 0.0, "recall_at_10": 0.0, "mrr_at_5": 0.0, "ndcg_at_5": 0.0, "n_queries": len(queries)}

for q in queries:
    qvec = embed(q["query_text"])
    rows = db.execute("SELECT v.point_id, v.vector_blob FROM vector_chunks_v2 v").fetchall()
    scored = []
    for r in rows:
        v = blob_to_vec(r["vector_blob"])
        scored.append({"point_id": r["point_id"], "score": dot(qvec, v)})
    scored.sort(key=lambda x: x["score"], reverse=True)
    rids = [s["point_id"] for s in scored]
    relevant = {q["expected_point_id"]}
    if any(p in relevant for p in rids[:5]):
        res["recall_at_5"] += 1.0
    if any(p in relevant for p in rids[:10]):
        res["recall_at_10"] += 1.0
    for rank, p in enumerate(rids[:5], 1):
        if p in relevant:
            res["mrr_at_5"] += 1.0 / rank
            res["ndcg_at_5"] += 1.0 / math.log2(rank + 1)
            break

n = len(queries)
if n > 0:
    res["recall_at_5"] = round(res["recall_at_5"] / n, 4)
    res["recall_at_10"] = round(res["recall_at_10"] / n, 4)
    res["mrr_at_5"] = round(res["mrr_at_5"] / n, 4)
    res["ndcg_at_5"] = round(res["ndcg_at_5"] / n, 4)

bl = json.loads(BASELINE.read_text(encoding="utf-8")) if BASELINE.exists() else None
regression = "PASS" if bl and res["recall_at_5"] >= bl["recall_at_5"] else ("FAIL" if bl else "NO_BASELINE")

print(json.dumps({"now": res, "baseline": bl, "regression": regression}, indent=2, ensure_ascii=False))
db.close()
