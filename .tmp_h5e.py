import sqlite3
from collections import Counter
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
c.execute("SELECT id, raw_turn_id, point FROM distilled_points WHERE id >= 1589796 AND subject='general-session-memory' LIMIT 3000")
rows = c.fetchall()
hb = [r for r in rows if 'khong lam gi' in (r[2] or '')]
print('heartbeat in range:', len(hb))
# Distinct point patterns (first 60 chars)
pats = Counter(r[2][:60] for r in hb)
print('--- patterns ---')
for p, n in pats.most_common(8):
    print(n, '|', p)
# Get turn details for 3 samples
print('--- provenance samples ---')
for r in hb[:3]:
    c.execute("SELECT session_id, source_path, writer, user_prompt FROM raw_turns WHERE id=?", (r[1],))
    t = c.fetchone()
    print('point_id=%d raw_turn_id=%d' % (r[0], r[1]))
    print('  point: %s' % r[2][:90])
    if t:
        print('  session: %s' % t[0])
        print('  source: %s' % t[1])
        print('  writer: %s' % t[2])
        print('  raw_prompt: %s' % (t[3][:100] if t[3] else 'NULL'))
db.close()
