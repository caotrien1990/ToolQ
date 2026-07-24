import sqlite3, json, time, re, urllib.request, urllib.error
from pathlib import Path

TOOLQ_ROOT = Path(r"D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ")
API = "http://127.0.0.1:8082"

TE = {
    "opec": "OpeC council worker",
    "comc": "ComC council worker",
    "clauc": "ClauC",
    "codoc": "CodoC leader",
    "hermc": "HermC browser",
    "mcp": "MCP model-context-protocol",
    "rag": "RAG retrieval search",
    "fts": "FTS fulltext-search",
    "qsleep": "QSleep",
    "qnight": "QNight",
    "qwak": "QWake",
    "gemma": "gemma4",
    "qwen": "Qwen",
    "A": "orchestrator [A]",
    "cli": "CLI command-line",
    "api": "API endpoint",
    "kernel": "kernel core",
    "cache": "cache storage",
}

def expand(q):
    w = re.findall(r"\w+", q.lower())
    s = set()
    e = []
    for x in w:
        if x in s:
            continue
        s.add(x)
        e.append(x)
        for k, r in TE.items():
            if k in x and k != x:
                for rw in r.split():
                    if rw.lower() not in s:
                        e.append(rw)
                        s.add(rw.lower())
    return q + " " + " ".join(e)

def search(q, k=5):
    eq = expand(q)
    url = API + "/query"
    try:
        req = urllib.request.Request(
            url,
            data=json.dumps({"query": eq, "top_k": k}).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            d = json.loads(resp.read().decode())
        return d.get("hits", []) if d.get("ok") else []
    except Exception:
        return []

def rk(ret, rel, k):
    return 1.0 if any(p in rel for p in ret[:k]) else 0.0

def mk(ret, rel, k):
    for i, p in enumerate(ret[:k], 1):
        if p in rel:
            return 1.0 / i
    return 0.0

def resolve_ids(hits, db):
    ret = []
    for h in hits:
        pid = h.get("point_id")
        if pid and int(pid) != 0:
            ret.append(int(pid))
        else:
            cid = int(h.get("id", 0))
            rv = db.execute("SELECT point_id FROM rag_chunks WHERE id=?", (cid,)).fetchone()
            if rv:
                ret.append(int(rv["point_id"]))
    return ret

db = sqlite3.connect(str(TOOLQ_ROOT / "librarian.db"))
db.row_factory = sqlite3.Row
rows = db.execute("SELECT * FROM real_golden_queries ORDER BY id").fetchall()

tr = {"recall": 0, "mrr": 0}
pq = {}
res = []
mq = []

for r in rows:
    q = r["query_text"]
    ex = set(json.loads(r["expected_point_ids"]))
    qt = r["qtype"]
    st = int(time.time() * 1000)
    hits = search(q, 5)
    el = int(time.time() * 1000) - st
    ret = resolve_ids(hits, db)
    rec = rk(ret, ex, 5)
    mr = mk(ret, ex, 5)
    res.append({"id": r["id"], "q": q, "qt": qt, "r5": round(rec, 4), "m5": round(mr, 4)})
    tr["recall"] += rec
    tr["mrr"] += mr
    if qt not in pq:
        pq[qt] = {"recall": 0, "mrr": 0, "n": 0, "m": 0}
    pq[qt]["recall"] += rec
    pq[qt]["mrr"] += mr
    pq[qt]["n"] += 1
    if rec == 0:
        pq[qt]["m"] += 1
        mq.append({"q": q, "qt": qt, "exp": sorted(ex), "ret": ret, "hits_preview": [h.get("subject","") for h in hits[:3]]})

n = len(rows)
for qt in pq:
    pq[qt]["recall"] = round(pq[qt]["recall"] / pq[qt]["n"], 4)
    pq[qt]["mrr"] = round(pq[qt]["mrr"] / pq[qt]["n"], 4)

out = {
    "benchmark": "real_query_v2",
    "k": 5, "n": n, "expand": True,
    "overall": {"recall_at_5": round(tr["recall"] / n, 4), "mrr_at_5": round(tr["mrr"] / n, 4)},
    "per_qtype": pq,
    "misses": mq,
}

with open(TOOLQ_ROOT / "real_query_benchmark_v2.json", "w", encoding="utf-8") as f:
    json.dump(out, f, indent=2, ensure_ascii=False)

print("OVERALL:", json.dumps(out["overall"]))
print("PER_QTYPE:", json.dumps({k: {"r": v["recall"], "n": v["n"], "miss": v["m"]} for k, v in pq.items()}, indent=2))
db.close()
