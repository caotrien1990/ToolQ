import sqlite3, os, fnmatch

DB = r'D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\librarian.db'
uri = 'file:' + DB.replace('\\', '/') + '?mode=ro'
conn = sqlite3.connect(uri, uri=True)
c = conn.cursor()

results = []

# 1. integrity_check
c.execute('PRAGMA integrity_check')
ic = c.fetchone()[0]
results.append(('1. integrity_check', ic, 'PASS' if ic == 'ok' else 'FAIL'))

# 2. foreign_key_check
c.execute('PRAGMA foreign_key_check')
fkc = c.fetchall()
results.append(('2. foreign_key_check', '0 violations' if len(fkc)==0 else str(fkc), 'PASS' if len(fkc)==0 else 'FAIL'))

# 3. FTS: rag_chunks_fts COUNT vs rag_chunks active COUNT
c.execute('SELECT COUNT(*) FROM rag_chunks_fts')
fts_total = c.fetchone()[0]
c.execute('SELECT COUNT(*) FROM rag_chunks WHERE deleted_at IS NULL')
active_total = c.fetchone()[0]
results.append(('3a. rag_chunks_fts COUNT', str(fts_total), 'PASS' if fts_total == active_total else 'FAIL'))
results.append(('3b. rag_chunks active COUNT', str(active_total), 'PASS' if fts_total == active_total else 'FAIL'))
results.append(('3c. FTS:active 1:1', '{} == {}'.format(fts_total, active_total), 'PASS' if fts_total == active_total else 'FAIL'))

# 3d. FTS entries pointing to deleted_at IS NOT NULL rows
c.execute("SELECT COUNT(*) FROM rag_chunks_fts f JOIN rag_chunks r ON r.id=f.rowid WHERE r.deleted_at IS NOT NULL")
stale_fts = c.fetchone()[0]
results.append(('3d. FTS stale entries (deleted rows)', str(stale_fts), 'PASS' if stale_fts == 0 else 'FAIL'))

# 4. Index existence
c.execute("SELECT name FROM sqlite_master WHERE type='index' AND name IN ('idx_raw_turns_zone','idx_rag_chunks_raw_turn_id')")
idxs = [r[0] for r in c.fetchall()]
results.append(('4a. idx_raw_turns_zone', 'EXISTS' if 'idx_raw_turns_zone' in idxs else 'MISSING', 'PASS' if 'idx_raw_turns_zone' in idxs else 'FAIL'))
results.append(('4b. idx_rag_chunks_raw_turn_id', 'EXISTS' if 'idx_rag_chunks_raw_turn_id' in idxs else 'MISSING', 'PASS' if 'idx_rag_chunks_raw_turn_id' in idxs else 'FAIL'))

# 5. M2 empty rows still active
c.execute("SELECT COUNT(*) FROM raw_turns WHERE user_prompt='' AND assistant_response='' AND deleted_at IS NULL")
empty_active = c.fetchone()[0]
results.append(('5a. empty rows still active (expect 0)', str(empty_active), 'PASS' if empty_active == 0 else 'FAIL'))

# 5b. Verify 13 specified rows have deleted_at IS NOT NULL + deleted_by='clau_stressfix'
c.execute("SELECT id, deleted_at IS NOT NULL as del, deleted_by FROM raw_turns WHERE id IN (2011,2027,2028,2029,2030,2031,2032,2033,2034,2035,2036,2037,2038,2039) ORDER BY id")
rows_del = c.fetchall()
all_ok = all(r[1]==1 and r[2]=='clau_stressfix' for r in rows_del)
results.append(('5b. IDs 2011,2027-2039 soft-deleted by clau_stressfix', '{} rows OK'.format(len(rows_del)) if all_ok else 'MISMATCH: '+str(rows_del), 'PASS' if all_ok else 'FAIL'))

# 6. FTS functional: MATCH 'council'
c.execute("SELECT COUNT(*) FROM rag_chunks_fts f JOIN rag_chunks r ON r.id=f.rowid WHERE rag_chunks_fts MATCH 'council' AND r.deleted_at IS NULL")
council_hits = c.fetchone()[0]
results.append(('6. FTS MATCH council (active only)', '{} hits'.format(council_hits), 'PASS' if council_hits > 0 else 'FAIL'))

# 7. Backup files
backup_dir = r'D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ'
backups = [f for f in os.listdir(backup_dir) if fnmatch.fnmatch(f, 'librarian.db.stressfix-*.bak')]
results.append(('7. Backup files', str(backups) if backups else 'NONE', 'PASS' if backups else 'FAIL'))

# 8. Zone distribution
c.execute("SELECT zone, COUNT(*) FROM raw_turns WHERE deleted_at IS NULL GROUP BY zone")
zone_dist = c.fetchall()
zone_str = ', '.join('{}={}'.format(z,n) for z,n in zone_dist)
results.append(('8. Zone dist (active)', zone_str, 'INFO'))

conn.close()
print()
for label, val, status in results:
    print('| {} | {} | {} |'.format(label, val, status))
