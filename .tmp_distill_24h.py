import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
# Last 24h runs
c.execute('SELECT COUNT(*), SUM(raw_seen), SUM(points_created), SUM(chunks_indexed), SUM(skipped) FROM distill_runs WHERE started_at > datetime("now", "-24 hours")')
r = c.fetchone()
print('24h: runs=%s raw_seen=%s points=%s chunks=%s skipped=%s' % r)
# Recent 5 runs
c.execute('SELECT started_at, raw_seen, points_created, chunks_indexed, skipped, mode FROM distill_runs ORDER BY id DESC LIMIT 5')
for row in c.fetchall():
    print(row)
db.close()
