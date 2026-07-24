import io
import sqlite3
import sys
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

db = r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\librarian.db"
conn = sqlite3.connect(db)

print("=== MEMORY QUALITY SCORES ===")
try:
    cur = conn.execute("PRAGMA table_info(memory_quality_scores)")
    cols = [r[1] for r in cur.fetchall()]
    print(f"  Columns: {cols}")
    cur = conn.execute(f"SELECT * FROM memory_quality_scores ORDER BY rowid DESC LIMIT 5")
    for r in cur.fetchall():
        print(f"  {r}")
except Exception as e:
    print(f"  Error: {e}")

print("\n=== GUARDRAIL CANDIDATES ===")
try:
    cur = conn.execute("PRAGMA table_info(guardrail_candidates)")
    cols = [r[1] for r in cur.fetchall()]
    print(f"  Columns: {cols}")
    cur = conn.execute("SELECT status, COUNT(*) as cnt FROM guardrail_candidates GROUP BY status")
    for r in cur.fetchall():
        print(f"  {r[0]}: {r[1]}")
except Exception as e:
    print(f"  Error: {e}")

print("\n=== RAW_TURNS STATS ===")
try:
    cur = conn.execute("SELECT COUNT(*) FROM raw_turns")
    total = cur.fetchone()[0]
    cur = conn.execute("SELECT COUNT(DISTINCT writer) FROM raw_turns")
    writers = cur.fetchone()[0]
    cur = conn.execute("SELECT MIN(created_at), MAX(created_at) FROM raw_turns")
    min_dt, max_dt = cur.fetchone()
    print(f"  Total: {total}")
    print(f"  Writers: {writers}")
    print(f"  Date range: {min_dt} to {max_dt}")
except Exception as e:
    print(f"  Error: {e}")

conn.close()
