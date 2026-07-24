import sqlite3, json, os, glob

DB = r'D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\librarian.db'
conn = sqlite3.connect(DB)
c = conn.cursor()

# List tables
c.execute("SELECT name FROM sqlite_master WHERE type='table'")
tables = [r[0] for r in c.fetchall()]
print('TABLES:', tables)

for t in tables:
    c.execute(f'SELECT COUNT(*) FROM [{t}]')
    cnt = c.fetchone()[0]
    print(f'  {t}: {cnt} rows')

# Schema for memory_chunks
c.execute('PRAGMA table_info(memory_chunks)')
cols = c.fetchall()
print('\nmemory_chunks columns:')
for col in cols:
    print(f'  {col[1]} ({col[2]}) nullable={not col[3]} default={col[4]}')

# Distinct clusters
c.execute('SELECT DISTINCT cluster_id FROM memory_chunks WHERE cluster_id IS NOT NULL ORDER BY cluster_id')
clusters = [r[0] for r in c.fetchall()]
print('\nclusters:', clusters)

# Cluster distribution
c.execute('SELECT cluster_id, COUNT(*) FROM memory_chunks WHERE cluster_id IS NOT NULL GROUP BY cluster_id ORDER BY cluster_id')
for row in c.fetchall():
    print(f'  cluster {row[0]}: {row[1]} chunks')

# Sample chunks from target clusters [7,11,12,17,18]
target = [7,11,12,17,18,19,24,26,27,29,35,36,37,38,40,41,42,43,44,48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63,64,65,66,67,68,74,75,76,77,78,79,80,81,82,83,84,85,86,87,88,111,112,113,114,115]
placeholders = ','.join(['?'] * len(target))
c.execute(f'SELECT id, cluster_id, subject, subtopic, source_ref, mood, project, writer FROM memory_chunks WHERE cluster_id IN ({placeholders}) LIMIT 20', target)
print('\nSample chunks from target clusters:')
for row in c.fetchall():
    print(f'  id={row[0]} cluster={row[1]} subject={row[2]} subtopic={str(row[3])[:60]} mood={row[5]}')

# Check qsleep runs for cluster_meta
runs_base = r'D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs'
run_dirs = sorted(glob.glob(os.path.join(runs_base, 'qs-*')))
print(f'\nTotal qsleep runs: {len(run_dirs)}')
for rd in run_dirs[-5:]:
    meta_path = os.path.join(rd, 'cluster_meta.json')
    candidate_path = os.path.join(rd, 'candidate.v001.json')
    if os.path.exists(meta_path):
        with open(meta_path, 'r', encoding='utf-8') as f:
            meta = json.load(f)
        print(f'  {os.path.basename(rd)}: cluster={meta.get("cluster_id","?")} status={meta.get("status","?")} ids={meta.get("raw_ids",[])}')

conn.close()
