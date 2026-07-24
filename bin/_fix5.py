import sqlite3, json, datetime  
db = sqlite3.connect("librarian.db")  
db.execute("DELETE FROM real_golden_queries WHERE qtype=?", ("ambiguous",))  
now = datetime.datetime.utcnow().isoformat()  
data = []  
data.append(("dung CommandCode CLI voi MCP server", "[41,68,69]", "ambiguous", 41))  
data.append(("OpeC bi loi step_start stream event that bai", "[216,23,28]", "ambiguous", 216))  
data.append(("phan vai OpeC2 OpeC3 OpeC4 khac nhau the nao", "[1890,41,68]", "ambiguous", 1890))  
data.append(("upgrade A xong can lam gi de Claude nhan MCP moi", "[2266,41,68]", "ambiguous", 2266))  
data.append(("kernel cache phong cu la gi va cap nhat ra sao", "[673,674,278]", "ambiguous", 673))  
for q,e,t,s in data:  
    db.execute("INSERT INTO real_golden_queries(query_text,expected_point_ids,qtype,source_point_id,built_at,batch_id) VALUES(?,?,?,?,?,?)",(q,e,t,s,now,"fix_ambig_v2"))  
db.commit()  
db.close()  
print("done") 
