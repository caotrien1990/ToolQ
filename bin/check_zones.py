import sqlite3

db = r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\librarian.db"
conn = sqlite3.connect(db)

print("=== RAW_TURNS ZONE/SOURCE_TYPE BREAKDOWN ===")
cur = conn.execute("""
    SELECT 
        writer,
        COALESCE(zone, '(empty)') as zone,
        COALESCE(source_type, '(empty)') as source_type,
        COUNT(*) as count
    FROM raw_turns 
    GROUP BY writer, zone, source_type 
    ORDER BY writer, count DESC
""")
for row in cur:
    print(f"  {row[0]:12} | zone={row[1]:6} | source_type={row[2]:15} | {row[3]:5} turns")

print("\n=== ZONE_INDEX BREAKDOWN ===")
cur = conn.execute("""
    SELECT 
        COALESCE(zone, '(empty)') as zone,
        COALESCE(subzone, '(none)') as subzone,
        COUNT(*) as count
    FROM zone_index 
    GROUP BY zone, subzone 
    ORDER BY zone, count DESC
""")
for row in cur:
    print(f"  zone={row[0]:6} | subzone={row[1]:10} | {row[2]:5} rows")

print("\n=== TOTAL ===")
cur = conn.execute("SELECT COUNT(*) FROM raw_turns")
print(f"  raw_turns: {cur.fetchone()[0]}")
cur = conn.execute("SELECT COUNT(*) FROM zone_index")
print(f"  zone_index: {cur.fetchone()[0]}")
cur = conn.execute("SELECT COUNT(*) FROM distilled_points")
print(f"  distilled_points: {cur.fetchone()[0]}")
cur = conn.execute("SELECT COUNT(*) FROM rag_chunks")
print(f"  rag_chunks: {cur.fetchone()[0]}")

conn.close()
