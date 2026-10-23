import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
# Distribution by subject in last 24h
c.execute('SELECT subject, COUNT(*) FROM distilled_points WHERE id >= 1589796 GROUP BY subject ORDER BY 2 DESC LIMIT 10')
for r in c.fetchall():
    print(r[0][:50], r[1])
print()
# Non-heartbeat sample
c.execute('SELECT subject, point, confidence FROM distilled_points WHERE id >= 1589796 AND point NOT LIKE "%khong lam gi%" ORDER BY id DESC LIMIT 5')
for r in c.fetchall():
    print('SUBJ:', r[0][:50])
    print('POINT:', r[1][:180])
    print('CONF:', r[2])
    print('---')
db.close()
