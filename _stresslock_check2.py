import sqlite3
DB = r'D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\librarian.db'
uri = 'file:' + DB.replace('\\', '/') + '?mode=ro'
conn = sqlite3.connect(uri, uri=True)
c = conn.cursor()

c.execute('SELECT id, zone, length(user_prompt), length(assistant_response), deleted_at, deleted_by FROM raw_turns WHERE id=2032')
row = c.fetchone()
print('Row 2032:', row)

c.execute("SELECT COUNT(*) FROM raw_turns WHERE id=2032")
print('Count id=2032:', c.fetchone()[0])

c.execute("SELECT COUNT(*) FROM raw_turns WHERE user_prompt='' AND assistant_response='' AND deleted_at IS NULL")
print('Empty+active rows:', c.fetchone()[0])

c.execute("SELECT id FROM raw_turns WHERE user_prompt='' AND assistant_response='' AND deleted_at IS NULL ORDER BY id")
print('Empty active IDs:', [r[0] for r in c.fetchall()])

c.execute('SELECT COUNT(*) FROM rag_chunks WHERE deleted_at IS NOT NULL')
print('Deleted rag_chunks:', c.fetchone()[0])
c.execute('SELECT COUNT(*) FROM rag_chunks')
print('Total rag_chunks:', c.fetchone()[0])

# Check if the 998 stale FTS entries correspond to the deleted rag_chunks count
c.execute("SELECT COUNT(*) FROM rag_chunks_fts f JOIN rag_chunks r ON r.id=f.rowid WHERE r.deleted_at IS NOT NULL")
print('FTS entries pointing to deleted rag_chunks:', c.fetchone()[0])

conn.close()
