import sqlite3, os
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
# Points created in last 24h - sample with evidence
c.execute('SELECT id, subject, point, evidence_snippet, confidence FROM distilled_points ORDER BY id DESC LIMIT 1')
r = c.fetchone()
print('max_id:', r[0])
# Get ID from 24h ago (approx)
c.execute('SELECT id FROM distilled_points WHERE created_at > datetime("now", "-24 hours") ORDER BY id ASC LIMIT 1')
r2 = c.fetchone()
print('first_24h_id:', r2[0] if r2 else 'none')
print('points_24h_approx:', r[0] - (r2[0] if r2 else r[0]))
db.close()
# Check vector journals for recent activity
import glob
jdir = 'D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/logs/writer_transactions'
files = glob.glob(jdir + '/*.jsonl')
print('journal_files:', len(files))
