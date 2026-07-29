import sqlite3, json

db = r'D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\librarian.db'
conn = sqlite3.connect(db)
c = conn.cursor()

print('=== STEP 2a: REVIEW_QUEUE GROUP BY ===')
c.execute('SELECT candidate_type, status, COUNT(*) FROM review_queue GROUP BY candidate_type, status ORDER BY candidate_type, status')
for row in c.fetchall():
    print(f'{row[0]} | {row[1]} | {row[2]}')

print()
print('=== STEP 2b: METADATA_ENRICH SAMPLES (5) ===')
c.execute("SELECT queue_id, payload_json FROM review_queue WHERE candidate_type='metadata_enrich' LIMIT 5")
rows = c.fetchall()
for i, row in enumerate(rows):
    print(f'--- candidate {i+1} qid={row[0][:16]} ---')
    try:
        payload = json.loads(row[1])
        old_subj = payload.get('old_subject', 'N/A')
        new_subj = payload.get('suggested_subjects', payload.get('suggested_subject', 'N/A'))
        old_tags = payload.get('old_tags', 'N/A')
        new_tags = payload.get('suggested_tags', 'N/A')
        print(f'  old_subject: {old_subj}')
        print(f'  new_subject: {new_subj}')
        print(f'  old_tags: {old_tags}')
        print(f'  new_tags: {new_tags}')
        print(f'  keys: {list(payload.keys())[:15]}')
    except Exception as e:
        print(f'  parse error: {e}')
        print(f'  raw: {row[1][:300]}')

print()
print('=== STEP 2c: DEDUP_MERGE SAMPLES (3) ===')
c.execute("SELECT queue_id, payload_json FROM review_queue WHERE candidate_type='dedup_merge' LIMIT 3")
rows = c.fetchall()
for i, row in enumerate(rows):
    print(f'--- dedup {i+1} qid={row[0][:16]} ---')
    try:
        payload = json.loads(row[1])
        print(f'  keys: {list(payload.keys())[:15]}')
        keep_id = payload.get('keep_id', 'N/A')
        drop_id = payload.get('drop_id', 'N/A')
        reason = payload.get('reason', 'N/A')
        print(f'  keep: {keep_id}, drop: {drop_id}, reason: {reason}')
    except Exception as e:
        print(f'  parse error: {e}')

print()
print('=== STEP 2d: RERANK_CACHE ===')
try:
    c.execute('SELECT COUNT(*), COUNT(DISTINCT query_sha256), MAX(created_at) FROM rerank_cache')
    rows, queries, latest = c.fetchone()
    print(f'rerank_rows: {rows}')
    print(f'distinct_queries: {queries}')
    print(f'latest_created_at: {latest}')
    c.execute('SELECT query_sha256, COUNT(*), MAX(created_at) FROM rerank_cache '
              'GROUP BY query_sha256 ORDER BY MAX(created_at) DESC LIMIT 3')
    for sha_value, fragment_count, created_at in c.fetchall():
        sha = sha_value[:16] if sha_value else '?'
        print(f'  sha={sha}, fragments={fragment_count}, latest={created_at}')
except Exception as e:
    print(f'rerank_cache: {e}')

print()
print('=== STEP 2e: APPLIED SAMPLES ===')
c.execute("SELECT queue_id, candidate_type, payload_json FROM review_queue WHERE status='applied' LIMIT 3")
rows = c.fetchall()
for i, row in enumerate(rows):
    print(f'--- applied {i+1} type={row[1]} qid={row[0][:16]} ---')
    try:
        payload = json.loads(row[2])
        print(f'  keys: {list(payload.keys())[:15]}')
    except:
        print(f'  raw: {row[2][:200]}')

conn.close()
