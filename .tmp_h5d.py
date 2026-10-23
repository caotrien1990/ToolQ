import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
# Filter by subject first (more selective), then Python-side LIKE
c.execute("SELECT id, raw_turn_id, subject, point FROM distilled_points WHERE id >= 1589796 AND subject='general-session-memory' LIMIT 2000")
rows = c.fetchall()
hb = [r for r in rows if 'khong lam gi' in (r[3] or '')]
print('scanned=', len(rows), 'heartbeat=', len(hb))
for r in hb[:3]:
    print(r[0], r[1], r[3][:70])
# Get raw_turn for first heartbeat
if hb:
    c.execute("SELECT session_id, source_path, writer FROM raw_turns WHERE id=?", (hb[0][1],))
    print('turn:', c.fetchone())
db.close()
