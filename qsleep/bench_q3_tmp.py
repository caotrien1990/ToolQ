import sqlite3
conn = sqlite3.connect('file:librarian.db?mode=ro', uri=True, timeout=30)
ids = [2864787,2864786,2864785,2864782,2864779,2864778,2864777,2864776,2864775,2864774,2864773,2864772,2864771,2864770,2864769,2864768,2864767,2864766,2864760,2864759,2864758,2864757,2864756,2864755]
ph = ",".join("?"*len(ids))
# Classify raw types
print('RAW_TYPE_BREAKDOWN:')
laya_dec = conn.execute("SELECT COUNT(*) FROM raw_turns WHERE id IN ("+ph+") AND source_path LIKE ?", ids+["%toolq_v2_decisions%"]).fetchone()[0]
laya_log = conn.execute("SELECT COUNT(*) FROM raw_turns WHERE id IN ("+ph+") AND source_path LIKE ?", ids+["%laya%logs%"]).fetchone()[0]
toolcall = conn.execute("SELECT COUNT(*) FROM raw_turns WHERE id IN ("+ph+") AND source_path LIKE ?", ids+["%distill_queue%"]).fetchone()[0]
doc = conn.execute("SELECT COUNT(*) FROM raw_turns WHERE id IN ("+ph+") AND (source_path LIKE ? OR source_path LIKE ?)", ids+["%PROJECT%","%project-orchestrator%"]).fetchone()[0]
print(' laya_decision_logs:', laya_dec)
print(' laya_other_logs:', laya_log)
print(' toolcall_logs:', toolcall)
print(' doc_files:', doc)
# points per type
print('POINTS_BY_TYPE:')
for name, pat in [("laya_dec","%toolq_v2_decisions%"),("toolcall","%distill_queue%"),("doc","%PROJECT%")]:
    c = conn.execute("SELECT COUNT(*) FROM distilled_points dp JOIN raw_turns rt ON dp.raw_turn_id=rt.id WHERE rt.id IN ("+ph+") AND rt.source_path LIKE ?", ids+[pat]).fetchone()[0]
    s = conn.execute("SELECT COUNT(*) FROM distilled_points dp JOIN raw_turns rt ON dp.raw_turn_id=rt.id WHERE rt.id IN ("+ph+") AND rt.source_path LIKE ? AND dp.verify_status=?", ids+[pat,"suspect"]).fetchone()[0]
    print(' %s: total=%d suspect=%d' % (name, c, s))
conn.close()
