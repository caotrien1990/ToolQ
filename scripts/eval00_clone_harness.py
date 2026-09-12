"""Clone-only sqlite-vec evaluation. Never accepts a live database path."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import datetime, timezone
import numpy as np

def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()

def freeze_manifest(root: Path, output: Path, *, seed: int = 42) -> dict:
    labeled = root/"_iso_campaign/st11_isolated/real_golden_queries_v2_labeled.json"
    stats = root/"metrics/benchmark_v1_stats.json"
    split = root/"_iso_campaign/st11_isolated/benchmark_v1_seed_split.json"
    labels = json.loads(labeled.read_text(encoding="utf-8-sig"))
    counts = json.loads(stats.read_text(encoding="utf-8-sig"))
    ids = [row["id"] for row in labels]
    if len(ids) != 500 or len(set(ids)) != 500 or counts["total_rows"] != 500:
        raise ValueError("EVAL00_FROZEN_DENOMINATOR_MISMATCH")
    if counts["alive_rows"] != 380 or counts["dead_rows"] != 120:
        raise ValueError("EVAL00_FROZEN_SPLIT_MISMATCH")
    manifest = {"schema":"eval00.clone.v1","seed":seed,"denominator":500,"alive":380,"dead":120,
                "query_ids":ids,"inputs":{str(p.relative_to(root)):digest(p) for p in (labeled,stats,split)},
                "source_sha256":digest(Path(__file__)), "performance_query_ids":list(range(20)),
                "performance_corpus":"synthetic; not retrieval-quality evidence",
                "sqlite_vec_version":"0.1.6","dimension":1024}
    raw = json.dumps(manifest,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()
    with output.open("xb") as file:
        file.write(raw)
    return {"manifest":manifest,"manifest_sha256":hashlib.sha256(raw).hexdigest()}

def connect(path: Path):
    import sqlite_vec
    conn=sqlite3.connect(path,timeout=60)
    try:
        conn.execute("PRAGMA busy_timeout=60000")
        conn.enable_load_extension(True)
        try:
            sqlite_vec.load(conn)
        finally:
            conn.enable_load_extension(False)
        return conn
    except BaseException:
        conn.close()
        raise

def insert_benchmark(directory: Path, count: int, batch: int, dim: int, seed: int) -> dict:
    if count not in (10000,100000) or not 64 <= batch <= 256 or dim != 1024:
        raise ValueError("EVAL00_BATCH_CONTRACT")
    db=directory/f"vec-{count}-{batch}.db"
    if db.exists():
        raise FileExistsError(str(db))
    conn=connect(db)
    rng=np.random.default_rng(seed)
    commit_ms=[]
    wal_peak=0
    try:
        assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]=="wal"
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA wal_autocheckpoint=0")
        conn.execute(f"CREATE VIRTUAL TABLE v USING vec0(embedding float[{dim}])")
        started=time.perf_counter()
        for start in range(0,count,batch):
            vectors=rng.standard_normal((min(batch,count-start),dim)).astype("<f4")
            conn.executemany("INSERT INTO v(rowid,embedding) VALUES(?,?)",
                             ((start+i+1,v.tobytes()) for i,v in enumerate(vectors)))
            tick=time.perf_counter()
            conn.commit()
            commit_ms.append((time.perf_counter()-tick)*1000)
            wal=Path(str(db)+"-wal")
            wal_peak=max(wal_peak,wal.stat().st_size if wal.exists() else 0)
        elapsed=time.perf_counter()-started
        actual=conn.execute("SELECT COUNT(*) FROM v").fetchone()[0]
        assert actual==count
        assert conn.execute("PRAGMA integrity_check").fetchone()[0]=="ok"
    finally:
        conn.close()
    # A new connection has a cold SQLite page cache. OS/storage cache is unknown.
    queries=np.random.default_rng(seed+1).standard_normal((20,dim)).astype("<f4")
    latencies=[]
    result_ids=[]
    for query in queries:
        conn=connect(db)
        try:
            tick=time.perf_counter()
            rows=conn.execute("SELECT rowid,distance FROM v WHERE embedding MATCH ? AND k=10 ORDER BY distance",(query.tobytes(),)).fetchall()
            latencies.append((time.perf_counter()-tick)*1000)
            assert len(rows)==10 and all(np.isfinite(row[1]) for row in rows)
            result_ids.append([r[0] for r in rows])
        finally:
            conn.close()
    return {"rows":actual,"dimension":dim,"batch":batch,"elapsed_s":elapsed,"rows_per_s":count/elapsed,
            "commit_ms":commit_ms,"wal_peak_bytes":wal_peak,"db_bytes":db.stat().st_size,
            "cold_method":"new_sqlite_connection_per_query","os_cache":"unknown; not flushed",
            "query_ids":list(range(20)),"result_ids":result_ids,"latency_ms":latencies}

def crash_child(db: Path, owner_file: Path, owner: str) -> None:
    db = db.resolve()
    marker = json.loads((db.parent / ".eval-owner.json").read_text(encoding="utf-8"))
    if marker != {"owner": owner, "db": str(db)} or db.name != "crash.db" or owner_file.resolve() != db.parent / "owned-child.json":
        raise ValueError("EVAL00_CHILD_OWNER_MISMATCH")
    conn=connect(db)
    conn.execute("BEGIN IMMEDIATE")
    conn.execute("INSERT INTO receipts VALUES(2,'uncommitted')")
    conn.execute("INSERT INTO v(rowid,embedding) VALUES(2,?)",(np.ones(1024,dtype="<f4").tobytes(),))
    with owner_file.open("x",encoding="utf-8") as file:
        json.dump({"owner":owner,"pid":os.getpid(),"phase":"uncommitted"},file)
        file.flush()
        os.fsync(file.fileno())
    # Only this disposable child exits; no foreign PID is inspected or terminated.
    os._exit(73)

def crash_recovery(directory: Path) -> dict:
    db=directory/"crash.db"
    conn=connect(db)
    try:
        assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]=="wal"
        conn.executescript("CREATE TABLE receipts(id INTEGER PRIMARY KEY,value TEXT); CREATE VIRTUAL TABLE v USING vec0(embedding float[1024]);")
        conn.execute("INSERT INTO receipts VALUES(1,'committed')")
        conn.execute("INSERT INTO v(rowid,embedding) VALUES(1,?)",(np.zeros(1024,dtype="<f4").tobytes(),))
        conn.commit()
        # Keep owner connection open to retain WAL, while child crashes in its transaction.
        owner=uuid.uuid4().hex
        owner_file=directory/"owned-child.json"
        with (directory/".eval-owner.json").open("x",encoding="utf-8") as marker:
            json.dump({"owner":owner,"db":str(db.resolve())},marker)
        child=subprocess.Popen([sys.executable,str(Path(__file__).resolve()),"--crash-child",str(db),str(owner_file),owner],
                               creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
        code=child.wait(timeout=25)
        if code!=73:
            raise AssertionError(f"child_exit={code}")
        flag=json.loads(owner_file.read_text(encoding="utf-8"))
        assert flag["owner"]==owner and flag["pid"]==child.pid
    finally:
        conn.close()
    conn=connect(db)
    try:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0]=="ok"
        assert conn.execute("SELECT id FROM receipts").fetchall()==[(1,)]
        assert conn.execute("SELECT rowid FROM v").fetchall()==[(1,)]
        conn.execute("INSERT INTO receipts VALUES(3,'recovered')")
        conn.commit()
        shadows=[r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE name LIKE 'v_%'")]
        assert shadows
    finally:
        conn.close()
    return {"status":"PASS","child_pid":child.pid,"child_exit":code,"owner":owner,
            "orphan":"classified_exact_child_exit; file_preserved","shadow_tables":shadows,
            "committed_survives":True,"uncommitted_rolled_back":True,"post_recovery_write":True}

def run(root: Path, artifact_dir: Path) -> dict:
    artifact_dir.mkdir(parents=True,exist_ok=True)
    run_id=uuid.uuid4().hex
    evidence=freeze_manifest(root,artifact_dir/f"manifest-{run_id}.json")
    # Fresh synthetic databases on the OS temporary volume; no live librarian clone/copy.
    directory=Path(tempfile.mkdtemp(prefix="toolq-eval00-"))
    results={"run_id":run_id,"ts_utc":datetime.now(timezone.utc).isoformat(),"timezone":"UTC",
             **evidence,"clone_dir":str(directory),
             "e":{"status":"NOT_VERIFIED","reason":"Qwen+BGE+rerank simultaneously loaded not established; no model load performed"},
             "f":{"status":"PARTIAL","method":"cold SQLite connection only; OS cache unknown"},
             "h":crash_recovery(directory),"i":[]}
    for count,batch in ((10000,64),(100000,256)):
        results["i"].append(insert_benchmark(directory,count,batch,1024,42))
    with (artifact_dir/f"result-{run_id}.json").open("x",encoding="utf-8") as file:
        json.dump(results,file,indent=2,allow_nan=False)
    return results

if __name__=="__main__":
    if len(sys.argv)>1 and sys.argv[1]=="--crash-child":
        crash_child(Path(sys.argv[2]),Path(sys.argv[3]),sys.argv[4])
    else:
        parser=argparse.ArgumentParser()
        parser.add_argument("--root",required=True,type=Path)
        parser.add_argument("--artifacts",required=True,type=Path)
        args=parser.parse_args()
        result=run(args.root,args.artifacts)
        print(json.dumps({"run_id":result["run_id"],"manifest_sha256":result["manifest_sha256"],
                          "h":result["h"],"i":[{k:v for k,v in r.items() if k not in ("commit_ms","result_ids","latency_ms")} for r in result["i"]],
                          "e":result["e"],"f":result["f"]},allow_nan=False))
