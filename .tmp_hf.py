import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
c.execute("SELECT id, raw_turn_id, point FROM distilled_points WHERE id >= 1596000 AND subject='general-session-memory' LIMIT 800")
rows = [r for r in c.fetchall() if 'khong lam gi' in (r[2] or '')]
print('hb=', len(rows))
from collections import Counter
for p, n in Counter(r[2][:55] for r in rows).most_common(5):
    print(n, p)
if rows:
    c.execute("SELECT session_id, source_path FROM raw_turns WHERE id=?", (rows[0][1],))
    print(c.fetchone())
db.close()
