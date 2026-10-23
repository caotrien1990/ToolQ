import sqlite3
conn = sqlite3.connect('file:librarian.db?mode=ro', uri=True, timeout=30)
def safe(s):
    return (s or '').replace('\n',' ').encode('ascii','replace').decode()[:180]
print('=== SUSPECT samples (raw 2864771-77 = toolcall logs) ===')
for r in conn.execute("SELECT raw_turn_id, id, confidence, point FROM distilled_points WHERE raw_turn_id IN (2864771,2864772) AND verify_status='suspect' LIMIT 4"):
    print('RAW:%d DP:%d CONF:%.3f | %s' % (r[0], r[1], r[2], safe(r[3])))
print('=== PENDING high-conf samples ===')
for r in conn.execute("SELECT raw_turn_id, id, confidence, point FROM distilled_points WHERE id IN (1579232,1578943,1579231,1579191)"):
    print('RAW:%d DP:%d CONF:%.3f | %s' % (r[0], r[1], r[2], safe(r[3])))
print('=== LAYA decision log points (raw 2864768) ===')
for r in conn.execute("SELECT id, confidence, verify_status, point FROM distilled_points WHERE raw_turn_id=2864768 LIMIT 4"):
    print('DP:%d CONF:%.3f VER:%s | %s' % (r[0], r[1], r[2], safe(r[3])))
print('=== LAYA train log points (raw 2864787) ===')
for r in conn.execute("SELECT id, confidence, verify_status, point FROM distilled_points WHERE raw_turn_id=2864787 LIMIT 3"):
    print('DP:%d CONF:%.3f VER:%s | %s' % (r[0], r[1], r[2], safe(r[3])))
conn.close()
