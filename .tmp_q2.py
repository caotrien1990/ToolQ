import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
c.execute('SELECT id, subject, point, confidence, created_at FROM distilled_points ORDER BY id DESC LIMIT 3')
for r in c.fetchall():
    print(r[0], '|', r[1][:50], '|', r[2][:100], '|', r[3], '|', r[4])
db.close()
