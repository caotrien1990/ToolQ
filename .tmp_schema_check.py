import sqlite3, sys
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
c.execute('SELECT sql FROM sqlite_master WHERE name="distill_runs"')
r = c.fetchone()
sys.stdout.write((r[0][:600] if r else 'missing') + '\n')
db.close()
