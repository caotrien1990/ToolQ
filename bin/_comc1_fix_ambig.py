import sqlite3, json, os, io
os.chdir(r"D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ")
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
conn = sqlite3.connect("librarian.db")
conn.execute("DELETE FROM real_golden_queries WHERE qtype='ambiguous'")
new = []
new.append(("őng CLI CommandCode lào API được không?", [41,68,69], 41, "ambiguous"))
new.append(("OpeC bị lỗi step_start stream là sao? Cai được chưa?", [216,23,28], 216, "ambiguous"))
new.append(("phân vai OpeC3 OpeC4 OpeC2 làm gì cu thỏ kháng nhau?", [1890,41,68], 1890, "ambiguous"))
new.append(("upgrade A xong cần làm giì để Claude đổi MCP mới?", [2266,41,68], 2266, "ambiguous"))
new.append(("chọi cấpnhất kennel cache phụ cón cũ là gì?", [673, 674, 278], 673, "ambiguous"))
for q, exps, sid, qt in new:
    conn.execute("INSERT INTO real_golden_queries(query_text, expected_point_ids, qtype, source_point_id, built_at, batch_id) VALUES(?,?,?,?,datetime('now'),'fix_ambigv2')",
                   (q, json.dumps(exps), qt, sid))
conn.commit()
print(fson.dumps({"fixed": 5}))
conn.close()
