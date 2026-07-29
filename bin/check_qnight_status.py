import io
import sqlite3
import sys
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

db = r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\librarian.db"
conn = sqlite3.connect(db)

print("=== 1. QNIGHT SCHEMA VERSIONS ===")
cur = conn.execute("SELECT version, applied_at FROM schema_versions ORDER BY version DESC LIMIT 5")
for r in cur.fetchall():
    print(f"  v{r[0]} | {r[1]}")

print("\n=== 2. LATEST 10 RAW_TURNS ===")
cur = conn.execute("SELECT id, writer, zone, source_type, session_id, created_at FROM raw_turns ORDER BY id DESC LIMIT 10")
for row in cur:
    print(f"  id={row[0]:5} | {row[1]:8} | zone={row[2]:4} | {row[3]:10} | {row[5]}")

print("\n=== 3. TABLE COUNTS ===")
tables = ['raw_turns', 'zone_index', 'distilled_points', 'rag_chunks', 'vector_chunks', 'rerank_cache', 'filter_events', 'memory_quality_scores', 'review_queue']
for t in tables:
    try:
        cur = conn.execute(f"SELECT COUNT(*) FROM {t}")
        cnt = cur.fetchone()[0]
        print(f"  {t:25} = {cnt}")
    except:
        print(f"  {t:25} = (not found)")

print("\n=== 4. ZONE_INDEX COVERAGE ===")
cur = conn.execute("SELECT COUNT(*) FROM raw_turns")
total = cur.fetchone()[0]
cur = conn.execute("SELECT COUNT(*) FROM zone_index")
zi = cur.fetchone()[0]
pct = (zi/total*100) if total > 0 else 0
print(f"  {zi}/{total} = {pct:.1f}% coverage")

print("\n=== 5. VECTOR vs RAG COVERAGE ===")
cur = conn.execute("SELECT COUNT(*) FROM rag_chunks")
rc = cur.fetchone()[0]
cur = conn.execute("SELECT COUNT(*) FROM vector_chunks")
vc = cur.fetchone()[0]
pct = (vc/rc*100) if rc > 0 else 0
print(f"  {vc}/{rc} = {pct:.1f}% vectorized")

print("\n=== 6. RERANK_CACHE ===")
try:
    cur = conn.execute(
        "SELECT COUNT(*), COUNT(DISTINCT query_sha256), MAX(created_at) FROM rerank_cache"
    )
    entries, queries, latest = cur.fetchone()
    print(f"  entries: {entries} | queries: {queries} | latest: {latest}")
except Exception as e:
    print(f"  {e}")

print("\n=== 7. FILTER_EVENTS (last 5) ===")
try:
    cur = conn.execute(
        "SELECT id, query, created_at, affected_count, action "
        "FROM filter_events ORDER BY id DESC LIMIT 5"
    )
    for row in cur:
        q = (row[1] or "")[:40]
        print(f"  id={row[0]:5} | {q:40} | {row[2]} | affected={row[3]} | {row[4]}")
except Exception as e:
    print(f"  {e}")

conn.close()
