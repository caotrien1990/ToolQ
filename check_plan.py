#!/usr/bin/env python3
"""Kiểm tra PREDEVINE/DEVINE plan đã được ingest và verify chưa (v2 - Fixed)"""
import sqlite3
from pathlib import Path

DB_PATH = Path(__file__).parent / "librarian.db"

def main():
    con = sqlite3.connect(str(DB_PATH))
    con.row_factory = sqlite3.Row
    
    print("=" * 70)
    print("PREDEVINE / DEVINE PLAN INGEST VERIFICATION (v2)")
    print("=" * 70)
    
    # Lấy danh sách bảng thực tế
    tables = [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
    
    # 1. Kiểm tra distilled_points (plan chunks)
    print("\n[1] DISTILLED_POINTS - Plan Chunks (raw_turn_id 1407-1423)")
    print("-" * 70)
    try:
        rows = con.execute("""
            SELECT id, raw_turn_id, LENGTH(point) as point_len, created_at
            FROM distilled_points
            WHERE raw_turn_id BETWEEN 1407 AND 1423
            ORDER BY raw_turn_id
        """).fetchall()
        
        if not rows:
            print("  ❌ KHÔNG TÌM THẤY plan chunks trong distilled_points!")
        else:
            print(f"  ✓ Tìm thấy {len(rows)} plan chunks")
            for r in rows:
                created = r['created_at'] or 'N/A'
                print(f"    - id={r['id']}, raw_id={r['raw_turn_id']}, len={r['point_len']}, created={created}")
    except Exception as e:
        print(f"  ✗ Lỗi khi query distilled_points: {e}")
    
    # 2. Kiểm tra Qwen verify status
    print("\n[2] QWEN VERIFY STATUS cho Plan Points")
    print("-" * 70)
    try:
        rows = con.execute("""
            SELECT id, raw_turn_id, qwen_verify_status, vector_eligible, 
                   verify_source, qwen_score
            FROM distilled_points
            WHERE raw_turn_id BETWEEN 1407 AND 1423
            ORDER BY raw_turn_id
        """).fetchall()
        
        if rows:
            verified = sum(1 for r in rows if r['qwen_verify_status'] == 'semantic_verified')
            needs_review = sum(1 for r in rows if r['qwen_verify_status'] == 'needs_review')
            null_status = sum(1 for r in rows if r['qwen_verify_status'] is None)
            eligible = sum(1 for r in rows if r['vector_eligible'] == 1)
            
            print(f"  Tổng: {len(rows)} points")
            print(f"  ✓ semantic_verified: {verified}")
            print(f"  ⚠ needs_review: {needs_review}")
            print(f"  ❓ NULL (chưa verify): {null_status}")
            print(f"  🎯 vector_eligible=1: {eligible}")
            
            if null_status == len(rows):
                print("\n  ⚠️  TẤT CẢ plan points chưa được Qwen VERIFY!")
                print("  → Cần chạy clm_qwen_verify_runner.py để verify")
    except Exception as e:
        print(f"  ✗ Lỗi khi query: {e}")
    
    # 3. Kiểm tra vector chunks
    print("\n[3] VECTOR CHUNKS cho Plan Points")
    print("-" * 70)
    
    if 'rag_chunks' not in tables:
        print("  ❌ Bảng rag_chunks chưa tồn tại")
    else:
        if 'vector_chunks_v2' in tables:
            try:
                v2_count = con.execute("""
                    SELECT COUNT(*) FROM vector_chunks_v2
                    WHERE chunk_id IN (
                        SELECT id FROM rag_chunks
                        WHERE point_id IN (
                            SELECT id FROM distilled_points
                            WHERE raw_turn_id BETWEEN 1407 AND 1423
                        )
                    )
                """).fetchone()[0]
                print(f"  ✓ vector_chunks_v2: {v2_count} chunks")
            except Exception as e:
                print(f"  ✗ Lỗi vector_chunks_v2: {e}")
        else:
            print("  ❌ Bảng vector_chunks_v2 chưa tồn tại")
        
        if 'vector_chunks' in tables:
            try:
                legacy_count = con.execute("""
                    SELECT COUNT(*) FROM vector_chunks
                    WHERE chunk_id IN (
                        SELECT id FROM rag_chunks
                        WHERE point_id IN (
                            SELECT id FROM distilled_points
                            WHERE raw_turn_id BETWEEN 1407 AND 1423
                        )
                    )
                """).fetchone()[0]
                print(f"  ✓ vector_chunks (legacy): {legacy_count} chunks")
            except Exception as e:
                print(f"  ✗ Lỗi vector_chunks: {e}")
    
    # 4. Test retrieval
    print("\n[4] RETRIEVAL TEST - Tìm kiếm Plan Content")
    print("-" * 70)
    
    if 'rag_chunks' in tables:
        test_queries = [
            "PREDEVINE plan phases",
            "DEVINE P0 P1 P2 P3 P4",
            "Qwen VERIFY semantic_verified",
            "harness_evidence table"
        ]
        
        for query in test_queries:
            try:
                results = con.execute("""
                    SELECT rc.point_id, LENGTH(rc.chunk_text) as text_len, dp.raw_turn_id
                    FROM rag_chunks rc
                    JOIN distilled_points dp ON rc.point_id = dp.id
                    WHERE rc.chunk_text LIKE ?
                    AND dp.raw_turn_id BETWEEN 1407 AND 1423
                    LIMIT 3
                """, (f"%{query}%",)).fetchall()
                
                if results:
                    print(f"  ✓ Query '{query}': tìm thấy {len(results)} chunks từ plan")
                else:
                    print(f"  ❌ Query '{query}': KHÔNG tìm thấy trong plan chunks")
            except Exception as e:
                print(f"  ✗ Lỗi query '{query}': {e}")
    else:
        print("  ⏭️  Bỏ qua (thiếu bảng rag_chunks)")
    
    # 5. Tổng kết
    print("\n" + "=" * 70)
    print("TỔNG KẾT")
    print("=" * 70)
    
    try:
        total_plan = con.execute("""
            SELECT COUNT(*) FROM distilled_points
            WHERE raw_turn_id BETWEEN 1407 AND 1423
        """).fetchone()[0]
        
        verified_plan = con.execute("""
            SELECT COUNT(*) FROM distilled_points
            WHERE raw_turn_id BETWEEN 1407 AND 1423
            AND qwen_verify_status = 'semantic_verified'
        """).fetchone()[0]
        
        eligible_plan = con.execute("""
            SELECT COUNT(*) FROM distilled_points
            WHERE raw_turn_id BETWEEN 1407 AND 1423
            AND vector_eligible = 1
        """).fetchone()[0]
        
        print(f"Plan chunks trong DB: {total_plan}/17")
        print(f"Đã Qwen verify: {verified_plan}/{total_plan}")
        print(f"Đủ điều kiện vectorize: {eligible_plan}/{total_plan}")
        
        if total_plan == 0:
            print("\n🔴 ACTION: Plan chưa được ingest/distill")
        elif verified_plan == 0:
            print("\n🟡 ACTION: Plan đã ingest nhưng chưa Qwen verify")
            print("   Chạy: python bin\\clm_qwen_verify_runner.py --scorer local_qwen_server --limit 17 --allow-local-llm --apply")
        elif eligible_plan == 0:
            print("\n🟡 ACTION: Plan đã verify nhưng chưa đủ điều kiện vectorize")
            print("   Kiểm tra lại qwen_score hoặc verify_source")
        else:
            print("\n🟢 Plan đã được ingest, verify và sẵn sàng vectorize!")
    except Exception as e:
        print(f"✗ Lỗi khi tổng kết: {e}")
    
    con.close()

if __name__ == "__main__":
    main()