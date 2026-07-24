from __future__ import annotations

import importlib.util
import sqlite3
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "bin" / "clm_migrate_raw_writer_A.py"


def load_module():
    spec = importlib.util.spec_from_file_location("clm_migrate_raw_writer_a_tested", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def create_fixture(path: Path) -> None:
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.executescript(
            """
            CREATE TABLE raw_turns (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                writer TEXT NOT NULL CHECK(writer IN ('claude','codex')),
                session_id TEXT NOT NULL,
                project TEXT,
                source_path TEXT NOT NULL,
                source_line_start INTEGER NOT NULL,
                source_line_end INTEGER NOT NULL,
                source_user_id TEXT,
                source_assistant_id TEXT,
                turn_index INTEGER NOT NULL,
                user_timestamp TEXT,
                assistant_timestamp TEXT,
                user_prompt TEXT NOT NULL,
                assistant_response TEXT NOT NULL,
                prompt_sha256 TEXT NOT NULL,
                response_sha256 TEXT NOT NULL,
                content_hash TEXT NOT NULL UNIQUE,
                redacted INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'captured',
                created_at TEXT NOT NULL,
                zone TEXT DEFAULT 'Z3',
                source_type TEXT DEFAULT 'manual',
                deleted_at TEXT,
                deleted_by TEXT,
                deleted_reason TEXT
            );
            CREATE INDEX idx_raw_turns_writer_session
                ON raw_turns(writer, session_id);
            CREATE INDEX idx_raw_turns_status
                ON raw_turns(status);
            CREATE INDEX idx_raw_turns_named_partial
                ON raw_turns(zone, source_type) WHERE deleted_at IS NULL;
            CREATE TABLE raw_children (
                id INTEGER PRIMARY KEY,
                raw_turn_id INTEGER NOT NULL REFERENCES raw_turns(id)
            );
            CREATE TABLE raw_turn_audit (
                raw_turn_id INTEGER NOT NULL,
                writer TEXT NOT NULL
            );
            CREATE TRIGGER trg_raw_turns_audit
            AFTER INSERT ON raw_turns
            BEGIN
                INSERT INTO raw_turn_audit(raw_turn_id, writer) VALUES(NEW.id, NEW.writer);
            END;
            """
        )
        rows = [
            (
                "claude", "s1", "p1", "a.jsonl", 1, 2, "u1", "a1", 0,
                "ut1", "at1", "prompt 1", "response 1", "ph1", "rh1", "ch1",
                0, "captured", "2026-07-01", "Z1", "session", None, None, None,
            ),
            (
                "codex", "s2", "p2", "b.jsonl", 3, 4, "u2", "a2", 1,
                "ut2", "at2", "prompt 2", "response 2", "ph2", "rh2", "ch2",
                1, "reviewed", "2026-07-02", "Z4", "file", "gone", "test", "fixture",
            ),
        ]
        conn.executemany(
            """
            INSERT INTO raw_turns(
                writer, session_id, project, source_path, source_line_start,
                source_line_end, source_user_id, source_assistant_id, turn_index,
                user_timestamp, assistant_timestamp, user_prompt,
                assistant_response, prompt_sha256, response_sha256, content_hash,
                redacted, status, created_at, zone, source_type, deleted_at,
                deleted_by, deleted_reason
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            rows,
        )
        conn.execute("INSERT INTO raw_children(id, raw_turn_id) VALUES(1, 1)")
        conn.execute("UPDATE sqlite_sequence SET seq=50 WHERE name='raw_turns'")


def snapshot(path: Path) -> dict:
    with sqlite3.connect(path) as conn:
        columns = [tuple(row) for row in conn.execute("PRAGMA table_info(raw_turns)")]
        data = conn.execute(
            "SELECT * FROM raw_turns ORDER BY id"
        ).fetchall()
        indexes = conn.execute(
            "SELECT name, sql FROM sqlite_master "
            "WHERE type='index' AND tbl_name='raw_turns' AND sql IS NOT NULL ORDER BY name"
        ).fetchall()
        triggers = conn.execute(
            "SELECT name, sql FROM sqlite_master "
            "WHERE type='trigger' AND tbl_name='raw_turns' ORDER BY name"
        ).fetchall()
        table_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='raw_turns'"
        ).fetchone()[0]
        sequence = conn.execute(
            "SELECT seq FROM sqlite_sequence WHERE name='raw_turns'"
        ).fetchone()[0]
        fk = conn.execute("PRAGMA foreign_key_check").fetchall()
        integrity = conn.execute("PRAGMA integrity_check").fetchall()
    return {
        "columns": columns,
        "data": data,
        "indexes": indexes,
        "triggers": triggers,
        "table_sql": table_sql,
        "sequence": sequence,
        "fk": fk,
        "integrity": integrity,
    }


def test_migration_only_adds_a_and_preserves_schema_data_indexes_fk_and_sequence(tmp_path: Path) -> None:
    module = load_module()
    db = tmp_path / "fixture.db"
    backup = tmp_path / "fixture.before.db"
    create_fixture(db)
    before = snapshot(db)
    stages: list[str] = []

    def observe(stage: str, conn: sqlite3.Connection) -> None:
        assert conn.in_transaction is True
        stages.append(stage)

    result = module.migrate(db, backup_path=backup, fault_injector=observe)

    after = snapshot(db)
    assert result == {
        "status": "migrated",
        "changed": True,
        "rows": 2,
        "backup": str(backup),
    }
    assert stages == ["before_backup", "after_copy", "after_rebuild", "before_commit"]
    assert backup.is_file()
    assert snapshot(backup) == before
    assert after["columns"] == before["columns"]
    assert after["data"] == before["data"]
    assert after["indexes"] == before["indexes"]
    assert after["triggers"] == before["triggers"]
    assert after["fk"] == []
    assert after["integrity"] == [("ok",)]
    assert after["sequence"] >= before["sequence"] == 50
    assert "'A'" not in before["table_sql"]
    assert "'A'" in after["table_sql"]
    assert "zone TEXT DEFAULT 'Z3'" in after["table_sql"]
    assert "source_type TEXT DEFAULT 'manual'" in after["table_sql"]

    with sqlite3.connect(db) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute(
            """
            INSERT INTO raw_turns(
                writer, session_id, source_path, source_line_start, source_line_end,
                turn_index, user_prompt, assistant_response, prompt_sha256,
                response_sha256, content_hash, created_at
            ) VALUES('A','s3','memory.md',1,1,0,'p','r','ph3','rh3','ch3','2026-07-03')
            """
        )
        inserted = conn.execute(
            "SELECT id, writer, zone, source_type FROM raw_turns WHERE content_hash='ch3'"
        ).fetchone()
    assert inserted == (51, "A", "Z3", "manual")
    with sqlite3.connect(db) as conn:
        assert conn.execute(
            "SELECT raw_turn_id, writer FROM raw_turn_audit WHERE raw_turn_id=51"
        ).fetchone() == (51, "A")


def test_idempotent_run_is_noop_without_another_backup(tmp_path: Path) -> None:
    module = load_module()
    db = tmp_path / "fixture.db"
    first_backup = tmp_path / "first.bak"
    create_fixture(db)
    module.migrate(db, backup_path=first_backup)
    before = snapshot(db)
    unused_backup = tmp_path / "must-not-exist.bak"

    result = module.migrate(db, backup_path=unused_backup)

    assert result == {"status": "already_migrated", "changed": False, "backup": None}
    assert not unused_backup.exists()
    assert snapshot(db) == before


def test_injected_failure_rolls_back_complete_rebuild(tmp_path: Path) -> None:
    module = load_module()
    db = tmp_path / "fixture.db"
    backup = tmp_path / "fixture.before.db"
    create_fixture(db)
    before = snapshot(db)

    def fail(stage: str, conn: sqlite3.Connection) -> None:
        assert conn.in_transaction is True
        if stage == "after_rebuild":
            raise RuntimeError("injected failure")

    with pytest.raises(RuntimeError, match="injected failure"):
        module.migrate(db, backup_path=backup, fault_injector=fail)

    assert backup.is_file()
    assert snapshot(backup) == before
    assert snapshot(db) == before
    with sqlite3.connect(db) as conn:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO raw_turns(
                    writer,session_id,source_path,source_line_start,source_line_end,
                    turn_index,user_prompt,assistant_response,prompt_sha256,
                    response_sha256,content_hash,created_at
                ) VALUES('A','s','x',1,1,0,'p','r','p','r','new','now')
                """
            )
