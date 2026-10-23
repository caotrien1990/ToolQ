import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
# Check for qnight-related tables
c.execute("SELECT name FROM sqlite_master WHERE type='table' AND (name LIKE '%qnight%' OR name LIKE '%qsleep%' OR name LIKE '%ingest%')")
for r in c.fetchall():
    print(r[0])
db.close()
