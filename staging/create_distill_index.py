# -*- coding: utf-8 -*-
"""Create idx_distilled_points_raw_turn for fast distill-progress counts."""
import sqlite3, time
conn = sqlite3.connect("librarian.db", timeout=60)
try:
    t0 = time.time()
    conn.execute("CREATE INDEX IF NOT EXISTS idx_distilled_points_raw_turn ON distilled_points(raw_turn_id)")
    conn.commit()
    print("index created in %.1fs" % (time.time() - t0))
    t0 = time.time()
    done = conn.execute(
        "SELECT COUNT(DISTINCT rt.id) FROM raw_turns rt JOIN distilled_points dp ON dp.raw_turn_id=rt.id "
        "WHERE COALESCE(rt.deleted_at,'')='' AND COALESCE(dp.deleted_at,'')=''").fetchone()[0]
    print("JOIN count after index: %d in %.2fs" % (done, time.time() - t0))
finally:
    conn.close()
