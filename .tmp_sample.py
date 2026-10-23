import sqlite3, json
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
# Sample 5 points from last 24h with evidence
c.execute('SELECT subject, point, evidence_snippet, confidence, verify_status FROM distilled_points WHERE id >= 1589796 ORDER BY id DESC LIMIT 5')
for r in c.fetchall():
    print('SUBJ:', r[0][:60])
    print('POINT:', r[1][:150])
    print('EVID:', (r[2] or 'NONE')[:150])
    print('CONF:', r[3], 'VERIFY:', r[4])
    print('---')
db.close()
