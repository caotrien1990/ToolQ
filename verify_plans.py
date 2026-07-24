import sqlite3
import sys
from pathlib import Path

# Import trực tiếp hàm scoring từ runner để tái sử dụng logic prompt/parse
sys.path.insert(0, str(Path(__file__).parent / "bin"))
from clm_qwen_verify_runner import local_qwen_server_score, vector_eligible_for_verdict, utc_now

DB_PATH = Path(__file__).parent / "librarian.db"

def main():
    con = sqlite3.connect(str(DB_PATH))
    con.row_factory = sqlite3.Row
    
    # Chỉ định đích danh 17 chunks của PREDEVINE/DEVINE
    rows = con.execute("""
        SELECT id, raw_turn_id, subject, subtopic, point, evidence_snippet 
        FROM distilled_points 
        WHERE raw_turn_id BETWEEN 1407 AND 1423
    """).fetchall()
    
    print(f"=== TARGETED PLAN VERIFY ===")
    print(f"Found {len(rows)} plan chunks. Starting Qwen VERIFY via local server...\n")
    
    decisions = []
    for row in rows:
        print(f"[raw_id={row['raw_turn_id']}] Scoring id={row['id']}...", end=" ", flush=True)
        try:
            score, verdict, model_version = local_qwen_server_score(
                row,
                base_url="http://127.0.0.1:8088",
                model_name="qwen-local",
                timeout_sec=120,
                max_tokens=160
            )
            print(f"score={score:.2f} | verdict={verdict}")
            decisions.append({
                "id": row["id"],
                "score": score,
                "verdict": verdict,
                "vector_eligible": vector_eligible_for_verdict(verdict),
                "model_version": model_version
            })
        except Exception as e:
            print(f"ERROR: {e}")
            
    print(f"\n=== APPLYING TO DB ===")
    now = utc_now()
    run_id = "plan_verify_v1"
    
    for d in decisions:
        con.execute("""
            UPDATE distilled_points
            SET qwen_verify_status=?, vector_eligible=?, verify_source='qwen_auto',
                qwen_score=?, qwen_scored_at=?, migration_batch_id=?
            WHERE id=?
        """, (d["verdict"], d["vector_eligible"], d["score"], now, run_id, d["id"]))
        
        con.execute("""
            INSERT INTO qwen_semantic_scores(distilled_point_id, score, verdict, evidence_summary, scored_at, model_version, migration_batch_id)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (d["id"], d["score"], d["verdict"], "Plan VERIFY", now, d["model_version"], run_id))
        
    con.commit()
    print("Done! Run `python check_plan.py` to verify DB state.")
    con.close()

if __name__ == "__main__":
    main()