import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
# Suspect points sample
c.execute('SELECT subject, point, confidence FROM distilled_points WHERE id >= 1589796 AND verify_status="suspect" LIMIT 3')
for r in c.fetchall():
    print('SUBJ:', r[0][:50])
    print('POINT:', r[1][:150])
    print('CONF:', r[2])
    print('---')
db.close()
