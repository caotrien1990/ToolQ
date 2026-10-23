import sqlite3
db = sqlite3.connect('D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db')
c = db.cursor()
c.execute('SELECT sql FROM sqlite_master WHERE name="distilled_points"')
print(c.fetchone()[0][:900])
print()
c.execute('SELECT COUNT(*) FROM distilled_points')
print('total points:', c.fetchone()[0])
db.close()
