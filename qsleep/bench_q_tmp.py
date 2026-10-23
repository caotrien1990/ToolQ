import sqlite3
conn = sqlite3.connect('file:librarian.db?mode=ro', uri=True, timeout=30)
ids = "2864787,2864786,2864785,2864782,2864779,2864778,2864777,2864776,2864775,2864774,2864773,2864772,2864771,2864770,2864769,2864768,2864767,2864766,2864765,2864764,2864763,2864762,2864761,2864760,2864759,2864758,2864757,2864756,2864755,2864754"
print('SUSPECT_BY_RAW:')
for r in conn.execute("SELECT raw_turn_id, COUNT(*) FROM distilled_points WHERE raw_turn_id IN (" + ids + ") AND verify_status='suspect' GROUP BY raw_turn_id ORDER BY raw_turn_id"):
    print('RAW:%d SUSPECT:%d' % r)
print('PENDING_HIGH:')
for r in conn.execute("SELECT raw_turn_id, id, confidence FROM distilled_points WHERE raw_turn_id IN (" + ids + ") AND verify_status='pending' AND confidence>=0.7 ORDER BY confidence DESC LIMIT 8"):
    print('RAW:%d DP:%d CONF:%.3f' % r)
conn.close()
