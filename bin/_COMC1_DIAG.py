import sys, io
import sqlite3, json, os
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
os.chdir(r"D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ")
conn = sqlite3.connect("librarian.db")
conn.row_factory = sqlite3.Row
rows = conn.execute("SELECT subject, COUNT(*) as cnt, MIN(id) as min_id FROM distilled_points WHERE qwen_verify_status='semantic_verified' AND length(coalesce(point,''))>150 GROUP BY subject HAVING COUNT(*)>=3 ORDER BY cnt DESC LimiT 20").fetchall()
with open("bin/_comc1_out.json", "w", encoding="utf-8") as f:
    json.dump([dict(r) for r in rows], f, indent=2, ensure_ascii=False)
print("written ok, count: 12 + len(rows)")
