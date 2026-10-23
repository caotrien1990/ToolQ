import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
# Heartbeat points: join with raw_turns for provenance
c.execute('''SELECT p.id, p.raw_turn_id, p.subject, p.point, p.created_at,
             r.session_id, r.source_path, r.writer
             FROM distilled_points p
             LEFT JOIN raw_turns r ON p.raw_turn_id = r.id
             WHERE p.point LIKE '%khong lam gi%'
             AND p.created_at > datetime('now', '-24 hours')
             ORDER BY p.id DESC LIMIT 400''')
rows = c.fetchall()
print('count:', len(rows))
# Distinct sources
c.execute('''SELECT r.source_path, r.session_id, COUNT(*)
             FROM distilled_points p
             LEFT JOIN raw_turns r ON p.raw_turn_id = r.id
             WHERE p.point LIKE '%khong lam gi%'
             AND p.created_at > datetime('now', '-24 hours')
             GROUP BY r.source_path, r.session_id''')
print('--- sources ---')
for r in c.fetchall():
    print(r[0], '|', (r[1] or '')[:40], '|', r[2])
# Sample 5 with full detail
print('--- samples ---')
for r in rows[:5]:
    print('PID:', r[0], 'TURN:', r[1])
    print('SUBJ:', r[2])
    print('POINT:', r[3][:120])
    print('SESSION:', r[5])
    print('SOURCE:', r[6])
    print('WRITER:', r[7])
    print()
db.close()
