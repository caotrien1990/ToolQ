#!/usr/bin/env python3
"""Tests for clm_qwen_phase0_backup.py."""
from __future__ import annotations

import json
import importlib.util
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
SCRIPT = HERE / "clm_qwen_phase0_backup.py"
PASS, FAIL = 0, 0


def load_backup_module():
    spec = importlib.util.spec_from_file_location("clm_qwen_phase0_backup", SCRIPT)
    if spec is None or spec.loader is None:
        raise RuntimeError("module_load_failed")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def check(name: str, cond: bool, extra: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {extra}")


def make_db(path: Path) -> None:
    con = sqlite3.connect(path)
    try:
        con.executescript(
            """
            CREATE TABLE raw_turns(
              id INTEGER PRIMARY KEY,
              writer TEXT,
              zone TEXT,
              content TEXT
            );
            CREATE TABLE distilled_points(
              id INTEGER PRIMARY KEY,
              raw_turn_id INTEGER,
              point TEXT,
              verify_status TEXT
            );
            CREATE TABLE rag_chunks(
              id INTEGER PRIMARY KEY,
              point_id INTEGER,
              raw_turn_id INTEGER,
              chunk_text TEXT
            );
            CREATE TABLE vector_chunks(
              id INTEGER PRIMARY KEY,
              chunk_id INTEGER,
              point_id INTEGER,
              vector_blob BLOB
            );
            CREATE TABLE zone_index(raw_turn_id INTEGER PRIMARY KEY, zone TEXT, subzone TEXT, ingested_at TEXT);
            CREATE TABLE review_queue(id INTEGER PRIMARY KEY, payload TEXT);
            CREATE TABLE rerank_cache(id INTEGER PRIMARY KEY, query TEXT);
            INSERT INTO raw_turns(writer, zone, content) VALUES('codex', 'Z1', 'secret raw text');
            INSERT INTO raw_turns(writer, zone, content) VALUES('codex', 'Z3', 'owner private text');
            INSERT INTO distilled_points(raw_turn_id, point, verify_status) VALUES(1, 'p1', 'metadata_reviewed');
            INSERT INTO distilled_points(raw_turn_id, point, verify_status) VALUES(2, 'p2', 'ok');
            INSERT INTO rag_chunks(point_id, raw_turn_id, chunk_text) VALUES(1, 1, 'chunk one');
            INSERT INTO vector_chunks(chunk_id, point_id, vector_blob) VALUES(1, 1, x'000102');
            INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(1, 'Z1', NULL, '2026-01-01');
            INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(2, 'Z3', 'owner', '2026-01-01');
            INSERT INTO review_queue(payload) VALUES('r');
            INSERT INTO rerank_cache(query) VALUES('q');
            """
        )
        con.commit()
    finally:
        con.close()


def make_db_without_optional_tables(path: Path) -> None:
    con = sqlite3.connect(path)
    try:
        con.executescript(
            """
            CREATE TABLE raw_turns(
              id INTEGER PRIMARY KEY,
              writer TEXT,
              zone TEXT,
              content TEXT
            );
            CREATE TABLE distilled_points(
              id INTEGER PRIMARY KEY,
              raw_turn_id INTEGER,
              point TEXT,
              verify_status TEXT
            );
            CREATE TABLE rag_chunks(
              id INTEGER PRIMARY KEY,
              point_id INTEGER,
              raw_turn_id INTEGER,
              chunk_text TEXT
            );
            CREATE TABLE vector_chunks(
              id INTEGER PRIMARY KEY,
              chunk_id INTEGER,
              point_id INTEGER,
              vector_blob BLOB
            );
            INSERT INTO raw_turns(writer, zone, content) VALUES('codex', 'Z1', 'minimal raw');
            INSERT INTO distilled_points(raw_turn_id, point, verify_status) VALUES(1, 'p1', 'metadata_reviewed');
            INSERT INTO rag_chunks(point_id, raw_turn_id, chunk_text) VALUES(1, 1, 'chunk one');
            INSERT INTO vector_chunks(chunk_id, point_id, vector_blob) VALUES(1, 1, x'AA');
            """
        )
        con.commit()
    finally:
        con.close()


def make_db_without_rag_chunks(path: Path) -> None:
    con = sqlite3.connect(path)
    try:
        con.executescript(
            """
            CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, writer TEXT, zone TEXT, content TEXT);
            CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, point TEXT, verify_status TEXT);
            CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY, chunk_id INTEGER, point_id INTEGER, vector_blob BLOB);
            INSERT INTO raw_turns(writer, zone, content) VALUES('codex', 'Z1', 'minimal raw');
            INSERT INTO distilled_points(raw_turn_id, point, verify_status) VALUES(1, 'p1', 'ok');
            INSERT INTO vector_chunks(chunk_id, point_id, vector_blob) VALUES(1, 1, x'AA');
            """
        )
        con.commit()
    finally:
        con.close()


def run_cmd(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, text=True, capture_output=True, timeout=60)


def sqlite_integrity(path: Path) -> str:
    with sqlite3.connect(path) as con:
        return str(con.execute("PRAGMA integrity_check").fetchone()[0])


def test_dry_run() -> None:
    print("[T1] dry-run is read-only")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_dry_"))
    db = tmp / "librarian.db"
    out = tmp / "out"
    make_db(db)
    before = db.stat().st_size
    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--out-dir", str(out), "--dry-run"])
    check("exit 0", cp.returncode == 0, cp.stderr)
    check("db unchanged", db.stat().st_size == before)
    data = json.loads(cp.stdout)
    check("dry-run marker", data["dry_run"] is True)
    check("counts captured", data["row_counts"]["distilled_points"] == 2)
    check("zone counts captured", data["zone_counts"]["Z1"] == 1 and data["zone_counts"]["Z3"] == 1)
    check("source integrity ok", data["source_integrity_check"] == "ok")
    check("no output dir created", not out.exists())


def test_backup_artifacts() -> None:
    print("[T2] backup artifacts and hashes")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_backup_"))
    db = tmp / "librarian.db"
    out = tmp / "out"
    lock = tmp / "phase0.lock"
    make_db(db)
    cp = run_cmd([
        sys.executable, str(SCRIPT),
        "--db", str(db),
        "--out-dir", str(out),
        "--lock-file", str(lock),
        "--run-id", "test-run",
    ])
    check("exit 0", cp.returncode == 0, cp.stderr)
    data = json.loads(cp.stdout)
    run_dir = out / "test-run"
    manifest = json.loads((run_dir / "baseline_manifest_v0.json").read_text(encoding="utf-8"))
    verification = json.loads((run_dir / "sha256_verification_v0.json").read_text(encoding="utf-8"))
    schema = (run_dir / "schema_dump_v0.sql").read_text(encoding="utf-8")
    check("manifest exists", (run_dir / "baseline_manifest_v0.json").exists())
    check("sha verify ok", data["verification"]["ok"] is True and verification["ok"] is True)
    check("row counts include optional tables",
          manifest["row_counts"]["review_queue"] == 1 and manifest["row_counts"]["rerank_cache"] == 1)
    check("verify status counts captured",
          manifest["verify_status_counts"]["metadata_reviewed"] == 1
          and manifest["verify_status_counts"]["ok"] == 1)
    check("manifest counts from backup",
          manifest["source_db"] == str(db)
          and manifest["count_source_db"] == str(run_dir / "librarian_pre_qwen_v0.db"))
    check("target tables exported",
          set(manifest["exported_tables"]) == {"distilled_points", "rag_chunks", "vector_chunks"})
    check("backup db exists", (run_dir / "librarian_pre_qwen_v0.db").stat().st_size > 0)
    check("backup db integrity", sqlite_integrity(run_dir / "librarian_pre_qwen_v0.db") == "ok")
    check("distilled backup exists", (run_dir / "distilled_points_backup_v0.sqlite").stat().st_size > 0)
    check("distilled backup integrity", sqlite_integrity(run_dir / "distilled_points_backup_v0.sqlite") == "ok")
    check("rag backup exists", (run_dir / "rag_chunks_backup_v0.sqlite").stat().st_size > 0)
    check("rag backup integrity", sqlite_integrity(run_dir / "rag_chunks_backup_v0.sqlite") == "ok")
    vector_backup = run_dir / "vector_chunks_backup_v2.sqlite"
    check("vector backup exists", vector_backup.stat().st_size > 0)
    check("vector backup integrity", sqlite_integrity(vector_backup) == "ok")
    with sqlite3.connect(db) as src, sqlite3.connect(vector_backup) as vec:
        src_blob = src.execute("SELECT vector_blob FROM vector_chunks WHERE id=1").fetchone()[0]
        dst_blob = vec.execute("SELECT vector_blob FROM vector_chunks WHERE id=1").fetchone()[0]
    check("vector blob roundtrip", src_blob == dst_blob == b"\x00\x01\x02")
    check("schema dump avoids raw row content", "secret raw text" not in schema and "chunk one" not in schema)
    verify_cp = run_cmd([sys.executable, str(SCRIPT), "--verify-manifest", str(run_dir / "baseline_manifest_v0.json")])
    check("verify-manifest standalone ok", verify_cp.returncode == 0, verify_cp.stderr)
    (run_dir / "schema_dump_v0.sql").write_text(schema + "\n-- tamper\n", encoding="utf-8")
    tamper_cp = run_cmd([sys.executable, str(SCRIPT), "--verify-manifest", str(run_dir / "baseline_manifest_v0.json")])
    check("verify-manifest detects tamper", tamper_cp.returncode != 0 and '"ok": false' in tamper_cp.stderr + tamper_cp.stdout)
    (run_dir / "schema_dump_v0.sql").unlink()
    missing_cp = run_cmd([sys.executable, str(SCRIPT), "--verify-manifest", str(run_dir / "baseline_manifest_v0.json")])
    missing_data = json.loads(missing_cp.stdout)
    check("verify-manifest detects deleted artifact",
          missing_cp.returncode != 0
          and missing_data["ok"] is False
          and any(c["exists"] is False for c in missing_data["checks"]))
    check("lock released", not lock.exists())


def test_lock_blocks() -> None:
    print("[T3] advisory lock blocks")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_lock_"))
    db = tmp / "librarian.db"
    out = tmp / "out"
    lock = tmp / "phase0.lock"
    make_db(db)
    lock.write_text("held", encoding="utf-8")
    cp = run_cmd([
        sys.executable, str(SCRIPT),
        "--db", str(db),
        "--out-dir", str(out),
        "--lock-file", str(lock),
        "--run-id", "blocked",
    ])
    check("exit nonzero", cp.returncode != 0)
    check("lock error visible", "lock_exists" in cp.stderr)
    check("no run dir on lock fail", not (out / "blocked").exists())


def test_force_lock() -> None:
    print("[T4] force lock replaces stale lock")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_force_lock_"))
    db = tmp / "librarian.db"
    out = tmp / "out"
    lock = tmp / "phase0.lock"
    make_db(db)
    lock.write_text("stale", encoding="utf-8")
    cp = run_cmd([
        sys.executable, str(SCRIPT),
        "--db", str(db),
        "--out-dir", str(out),
        "--lock-file", str(lock),
        "--run-id", "forced",
        "--force-lock",
    ])
    check("exit 0", cp.returncode == 0, cp.stderr)
    check("forced run dir exists", (out / "forced" / "baseline_manifest_v0.json").exists())
    check("forced lock released", not lock.exists())


def test_missing_optional_tables() -> None:
    print("[T5] missing optional tables are reported as None")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_optional_"))
    db = tmp / "librarian.db"
    out = tmp / "out"
    lock = tmp / "phase0.lock"
    make_db_without_optional_tables(db)
    dry = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--out-dir", str(out), "--dry-run"])
    check("dry-run exit 0", dry.returncode == 0, dry.stderr)
    dry_data = json.loads(dry.stdout)
    check("optional counts None",
          dry_data["row_counts"]["review_queue"] is None
          and dry_data["row_counts"]["rerank_cache"] is None
          and dry_data["row_counts"]["zone_index"] is None)
    cp = run_cmd([
        sys.executable, str(SCRIPT),
        "--db", str(db),
        "--out-dir", str(out),
        "--lock-file", str(lock),
        "--run-id", "minimal",
    ])
    check("backup exit 0", cp.returncode == 0, cp.stderr)
    manifest = json.loads((out / "minimal" / "baseline_manifest_v0.json").read_text(encoding="utf-8"))
    check("manifest optional counts None",
          manifest["row_counts"]["review_queue"] is None
          and manifest["row_counts"]["rerank_cache"] is None
          and manifest["row_counts"]["zone_index"] is None)
    check("target tables still exported",
          set(manifest["exported_tables"]) == {"distilled_points", "rag_chunks", "vector_chunks"})


def test_missing_target_table() -> None:
    print("[T6] missing target table is skipped")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_missing_target_"))
    db = tmp / "librarian.db"
    out = tmp / "out"
    lock = tmp / "phase0.lock"
    make_db_without_rag_chunks(db)
    cp = run_cmd([
        sys.executable, str(SCRIPT),
        "--db", str(db),
        "--out-dir", str(out),
        "--lock-file", str(lock),
        "--run-id", "missing-rag",
    ])
    check("backup exit 0", cp.returncode == 0, cp.stderr)
    manifest = json.loads((out / "missing-rag" / "baseline_manifest_v0.json").read_text(encoding="utf-8"))
    check("rag omitted from exported tables",
          set(manifest["exported_tables"]) == {"distilled_points", "vector_chunks"})


def test_snapshot_source_for_exports_and_counts() -> None:
    print("[T7] exports and counts come from backup snapshot")
    module = load_backup_module()
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_snapshot_"))
    db = tmp / "librarian.db"
    run_dir = tmp / "run"
    db_backup = run_dir / "librarian_pre_qwen_v0.db"
    make_db(db)
    module.backup_database(db, db_backup)
    with sqlite3.connect(db) as con:
        con.execute(
            "INSERT INTO distilled_points(raw_turn_id, point, verify_status) VALUES(1, 'late', 'ok')"
        )
        con.execute(
            "INSERT INTO vector_chunks(chunk_id, point_id, vector_blob) VALUES(2, 2, x'FF')"
        )
        con.commit()
    exported = module.export_tables(db_backup, run_dir)
    manifest = module.build_manifest(db, db_backup, [], "start", "finish")
    with sqlite3.connect(exported["distilled_points"]) as con:
        exported_points = con.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0]
    with sqlite3.connect(exported["vector_chunks"]) as con:
        exported_vectors = con.execute("SELECT COUNT(*) FROM vector_chunks").fetchone()[0]
    check("late live point excluded from table backup", exported_points == 2)
    check("late live vector excluded from table backup", exported_vectors == 1)
    check("manifest row count matches backup snapshot", manifest["row_counts"]["distilled_points"] == 2)
    check("manifest status count matches backup snapshot", manifest["verify_status_counts"]["ok"] == 1)


def test_unsafe_run_id_rejected() -> None:
    print("[T8] unsafe run-id is rejected")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_runid_"))
    db = tmp / "librarian.db"
    out = tmp / "out"
    make_db(db)
    cp = run_cmd([
        sys.executable, str(SCRIPT),
        "--db", str(db),
        "--out-dir", str(out),
        "--run-id", "..\\escape",
    ])
    check("exit nonzero", cp.returncode != 0)
    check("unsafe_run_id visible", "unsafe_run_id" in cp.stderr)
    check("escaped dir not created", not (tmp / "escape").exists())


def test_duplicate_run_id_rejected() -> None:
    print("[T9] duplicate run-id is rejected")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_duplicate_"))
    db = tmp / "librarian.db"
    out = tmp / "out"
    lock = tmp / "phase0.lock"
    make_db(db)
    args = [
        sys.executable, str(SCRIPT),
        "--db", str(db),
        "--out-dir", str(out),
        "--lock-file", str(lock),
        "--run-id", "same",
    ]
    first = run_cmd(args)
    second = run_cmd(args)
    check("first exit 0", first.returncode == 0, first.stderr)
    check("second exit nonzero", second.returncode != 0)
    check("FileExistsError visible", "FileExistsError" in second.stderr)


def test_malformed_manifest_json() -> None:
    print("[T10] malformed manifest JSON is reported")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_bad_manifest_"))
    manifest = tmp / "baseline_manifest_v0.json"
    manifest.write_text("{bad json", encoding="utf-8")
    cp = run_cmd([sys.executable, str(SCRIPT), "--verify-manifest", str(manifest)])
    check("exit nonzero", cp.returncode != 0)
    check("error emitted", '"ok": false' in cp.stderr and "JSONDecodeError" in cp.stderr)


def test_large_blob_roundtrip() -> None:
    print("[T11] large vector BLOB roundtrip")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_blob_"))
    db = tmp / "librarian.db"
    out = tmp / "out"
    lock = tmp / "phase0.lock"
    make_db(db)
    big_blob = bytes((i % 251 for i in range(1024 * 1024 + 17)))
    with sqlite3.connect(db) as con:
        con.execute("INSERT INTO vector_chunks(chunk_id, point_id, vector_blob) VALUES(2, 2, ?)", (big_blob,))
        con.commit()
    cp = run_cmd([
        sys.executable, str(SCRIPT),
        "--db", str(db),
        "--out-dir", str(out),
        "--lock-file", str(lock),
        "--run-id", "bigblob",
    ])
    check("backup exit 0", cp.returncode == 0, cp.stderr)
    with sqlite3.connect(out / "bigblob" / "vector_chunks_backup_v2.sqlite") as con:
        got = con.execute("SELECT vector_blob FROM vector_chunks WHERE id=2").fetchone()[0]
    check("large blob byte exact", got == big_blob)


def test_schema_dump_views_and_triggers() -> None:
    print("[T12] schema dump includes views and triggers")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_schema_"))
    db = tmp / "librarian.db"
    out = tmp / "out"
    lock = tmp / "phase0.lock"
    make_db(db)
    with sqlite3.connect(db) as con:
        con.executescript(
            """
            CREATE VIEW v_distilled_points AS SELECT id, point FROM distilled_points;
            CREATE TRIGGER trg_distilled_points_ai AFTER INSERT ON distilled_points
            BEGIN
              UPDATE raw_turns SET content = content WHERE id = NEW.raw_turn_id;
            END;
            """
        )
        con.commit()
    cp = run_cmd([
        sys.executable, str(SCRIPT),
        "--db", str(db),
        "--out-dir", str(out),
        "--lock-file", str(lock),
        "--run-id", "schema",
    ])
    check("backup exit 0", cp.returncode == 0, cp.stderr)
    schema = (out / "schema" / "schema_dump_v0.sql").read_text(encoding="utf-8")
    check("view dumped", "CREATE VIEW v_distilled_points" in schema)
    check("trigger dumped", "CREATE TRIGGER trg_distilled_points_ai" in schema)


def test_lock_cleanup_oserror_suppressed() -> None:
    print("[T13] lock cleanup OSError is suppressed")
    module = load_backup_module()
    tmp = Path(tempfile.mkdtemp(prefix="qwen_phase0_unlink_"))
    lock = tmp / "phase0.lock"
    with patch.object(Path, "unlink", side_effect=PermissionError("held")):
        try:
            with module.advisory_lock(lock):
                check("lock exists inside context", lock.exists())
            no_error = True
        except PermissionError:
            no_error = False
    check("PermissionError suppressed", no_error)
    if lock.exists():
        lock.unlink()


def main() -> int:
    test_dry_run()
    test_backup_artifacts()
    test_lock_blocks()
    test_force_lock()
    test_missing_optional_tables()
    test_missing_target_table()
    test_snapshot_source_for_exports_and_counts()
    test_unsafe_run_id_rejected()
    test_duplicate_run_id_rejected()
    test_malformed_manifest_json()
    test_large_blob_roundtrip()
    test_schema_dump_views_and_triggers()
    test_lock_cleanup_oserror_suppressed()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
