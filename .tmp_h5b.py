import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
# Use ID range (faster than LIKE over full table)
c.execute('''SELECT p.id, p.raw_turn_id, p.subject, p.point,
             r.session_id, r.source_path, r.writer
             FROM distilled_points p
             LEFT JOIN raw_turns r ON p.raw_turn_id = r.id
             WHERE p.id >= 1589796 AND p.point LIKE '%khong lam gi%'
             LIMIT 400''')
rows = c.fetchall()
print('count:', len(rows))
from collections import Counter
srcs = Counter((r[5], r[4]) for r in rows)
print('--- distinct source/session ---')
for (src, sess), n in srcs.most_common(10):
    print(n, '|', (src or 'NULL')[:80], '|', (sess or 'NULL')[:40])
print('--- 5 samples ---')
for r in rows[:5]:
    print('point_id=%s raw_turn_id=%s' % (r[0], r[1]))
    print('  subject:', r[2])
    print('  point:', r[3][:100])
    print('  session:', r[4])
    print('  source:', r[5])
    print('  writer:', r[6])
db.close()
