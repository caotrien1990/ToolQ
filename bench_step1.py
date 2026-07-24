import sqlite3, json

db = r'D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\librarian.db'
conn = sqlite3.connect(db)
c = conn.cursor()

print('=== STEP 1: Q BACKEND STATE ===')
c.execute("SELECT COUNT(*) FROM distilled_points WHERE deleted_at IS NULL OR deleted_at = ''")
active = c.fetchone()[0]
print(f'active_total: {active}')

c.execute("SELECT COUNT(*) FROM distilled_points WHERE (deleted_at IS NULL OR deleted_at = '') AND tags IS NOT NULL AND tags != '[]' AND tags != ''")
with_tags = c.fetchone()[0]
print(f'with_tags: {with_tags}')
pct_tags = (with_tags/active*100) if active else 0
print(f'pct_with_tags: {pct_tags:.1f}')

c.execute("SELECT COUNT(*) FROM distilled_points WHERE (deleted_at IS NULL OR deleted_at = '') AND subject NOT IN ('general','general-session-memory')")
non_gen = c.fetchone()[0]
print(f'non_general_subject: {non_gen}')
pct_non_gen = (non_gen/active*100) if active else 0
print(f'pct_non_general: {pct_non_gen:.1f}')

c.execute("SELECT COUNT(*) FROM rag_chunks WHERE deleted_at IS NULL OR deleted_at = ''")
rag = c.fetchone()[0]
print(f'rag_chunks_active: {rag}')

# Also check deleted count for context
c.execute("SELECT COUNT(*) FROM distilled_points WHERE deleted_at IS NOT NULL AND deleted_at != ''")
deleted = c.fetchone()[0]
print(f'deleted_total: {deleted}')
print(f'pct_deleted: {(deleted/(active+deleted)*100) if (active+deleted) else 0:.1f}')

conn.close()
