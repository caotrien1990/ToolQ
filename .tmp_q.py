import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
c.execute('SELECT COUNT(*) FROM distilled_points WHERE created_at > datetime("now", "-24 hours")')
print('points_24h:', c.fetchone()[0])
c.execute('SELECT subject, subtopic, point, confidence, verify_status, evidence_snippet FROM distilled_points WHERE created_at > datetime("now", "-24 hours") ORDER BY id DESC LIMIT 3')
for r in c.fetchall():
    print('---')
    print('subject:', r[0][:80])
    print('subtopic:', (r[1] or '')[:60])
    print('point:', r[2][:200])
    print('conf:', r[3], 'verify:', r[4])
    print('evidence:', (r[5] or '')[:200])
db.close()
