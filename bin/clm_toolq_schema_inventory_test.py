#!/usr/bin/env python3
"""Test harness for clm_toolq_schema_inventory.py."""
from __future__ import annotations

import json
import re
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPT = HERE / "clm_toolq_schema_inventory.py"
PASS, FAIL = 0, 0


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
            CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, session_id TEXT, body TEXT, created_at TEXT);
            CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, point TEXT);
            CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, source_table TEXT, source_id INTEGER, text TEXT);
            CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY, rag_chunk_id INTEGER, vector BLOB);
            CREATE INDEX idx_rag_chunks_source ON rag_chunks(source_table, source_id);
            INSERT INTO raw_turns(session_id, body, created_at) VALUES('s1', 'secret raw body', '2026-01-01');
            INSERT INTO distilled_points(raw_turn_id, point) VALUES(1, 'distilled');
            INSERT INTO rag_chunks(source_table, source_id, text) VALUES('raw_turns', 1, 'chunk text');
            INSERT INTO vector_chunks(rag_chunk_id, vector) VALUES(1, x'0001');
            """
        )
        con.commit()
    finally:
        con.close()


def test_inventory() -> None:
    print("[T1] synthetic db inventory")
    tmp = Path(tempfile.mkdtemp(prefix="toolq_inv_"))
    db = tmp / "librarian.db"
    chroma = tmp / "chroma"
    audit = tmp / "gemma-audit"
    out = tmp / "out"
    chroma.mkdir()
    (chroma / "chroma.sqlite3").write_bytes(b"sqlite placeholder")
    for i in range(5):
        run = audit / f"run_{i}"
        run.mkdir(parents=True)
        (run / "librarian.db").write_bytes(b"x" * (i + 1))
    make_db(db)
    before = db.stat().st_size
    cp = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--db", str(db),
            "--chroma-dir", str(chroma),
            "--gemma-audit-dir", str(audit),
            "--out-dir", str(out),
        ],
        text=True,
        capture_output=True,
        timeout=30,
    )
    check("exit 0", cp.returncode == 0, cp.stderr)
    check("db size unchanged", db.stat().st_size == before)
    inv = json.loads((out / "schema-inventory.json").read_text(encoding="utf-8"))
    meta = json.loads((out / "schema-inventory-run_meta.json").read_text(encoding="utf-8"))
    md = (out / "schema-inventory.md").read_text(encoding="utf-8")
    cleanup = (out / "cleanup-audit.jsonl").read_text(encoding="utf-8").strip().splitlines()
    check("read-only mode", inv["mode"] == "read_only_schema_inventory" and inv["mutations"] == 0)
    check("query_only on", inv["sqlite"]["query_only"] == 1)
    check("targets present",
          set(inv["sqlite"]["target_tables"]["present"]) ==
          {"raw_turns", "distilled_points", "rag_chunks", "vector_chunks"})
    check("row counts captured", inv["sqlite"]["target_tables"]["row_counts"]["rag_chunks"] == 1)
    check("cleanup recommendations only", len(cleanup) == 2 and inv["safety"]["cleanup_performed"] is False)
    check("meta mutations 0", meta["mutations"] == 0)
    check("markdown avoids raw content", "secret raw body" not in md and "chunk text" not in md)


def test_missing_db() -> None:
    print("[T2] missing db")
    tmp = Path(tempfile.mkdtemp(prefix="toolq_inv_missing_"))
    out = tmp / "out"
    cp = subprocess.run(
        [sys.executable, str(SCRIPT), "--db", str(tmp / "missing.db"), "--out-dir", str(out)],
        text=True,
        capture_output=True,
        timeout=30,
    )
    check("missing db exit 0", cp.returncode == 0, cp.stderr)
    inv = json.loads((out / "schema-inventory.json").read_text(encoding="utf-8"))
    check("missing db recorded", inv["inputs"]["db"]["exists"] is False)


def test_static_safety() -> None:
    print("[T3] static safety")
    src = SCRIPT.read_text(encoding="utf-8")
    check("no DML write statements",
          not re.search(r"\b(INSERT\s+INTO|REPLACE\s+INTO|UPDATE\s+[A-Za-z_]|DELETE\s+FROM|CREATE\s+TABLE|ALTER\s+TABLE|DROP\s+TABLE)\b", src, re.I))
    check("no delete/move ops",
          not re.search(r"\b(os\.remove|os\.unlink|shutil\.rmtree|Move-Item|Remove-Item)\b", src))
    check("no snapshot/backup call",
          ".backup(" not in src and "VACUUM INTO" not in src)


def main() -> int:
    test_inventory()
    test_missing_db()
    test_static_safety()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
