import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
c.execute("SELECT id, raw_turn_id, subject, point FROM distilled_points WHERE id >= 1589796 AND point LIKE '%khong lam gi%' LIMIT 10")
rows = c.fetchall()
print('n=', len(rows))
for r in rows[:5]:
    print(r[0], r[1], r[2], r[3][:60])
db.close()
