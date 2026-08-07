import json
import os
import sqlite3

os.chdir(r"D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ")
conn = sqlite3.connect("librarian.db")
conn.row_factory = sqlite3.Row
rows = conn.execute(
    """
    SELECT r.id, r.query_text, r.expected_point_ids, r.qtype,
           r.source_point_id, dp.subject, substr(dp.point, 1, 200) AS point_preview
    FROM real_golden_queries r
    JOIN distilled_points dp ON dp.id = r.source_point_id
    WHERE r.qtype = 'ambiguous'
    ORDER BY r.id
    """
).fetchall()
print(json.dumps([dict(row) for row in rows], indent=2, ensure_ascii=False))
