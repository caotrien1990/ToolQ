"""Q2_REDACT: prove the HTTP capture route redacts secrets and sets redacted=1."""
from __future__ import annotations

import importlib.util
import sqlite3
import sys
import uuid
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def load_module(name: str, relative: str | Path):
    spec = importlib.util.spec_from_file_location(name, str(BIN / relative))
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_capture_route_redacts_secret_and_sets_redacted_flag(tmp_path):
    """Capture a turn containing a fake secret; assert the stored text is redacted."""
    mod = load_module("routes_write_capture_test", "clm_lib/routes_write.py")

    db_path = str(tmp_path / "test_capture.db")
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(
        """
        CREATE TABLE raw_turns (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            writer TEXT NOT NULL,
            session_id TEXT,
            project TEXT,
            source_path TEXT,
            source_line_start INTEGER,
            source_line_end INTEGER,
            source_user_id TEXT,
            source_assistant_id TEXT,
            turn_index INTEGER,
            user_timestamp TEXT,
            assistant_timestamp TEXT,
            user_prompt TEXT,
            assistant_response TEXT,
            prompt_sha256 TEXT,
            response_sha256 TEXT,
            content_hash TEXT UNIQUE,
            redacted INTEGER DEFAULT 0,
            status TEXT,
            created_at TEXT,
            zone TEXT,
            source_type TEXT,
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT
        );
        CREATE TABLE zone_index (
            raw_turn_id INTEGER NOT NULL,
            zone TEXT NOT NULL,
            subzone TEXT,
            ingested_at TEXT NOT NULL,
            PRIMARY KEY(raw_turn_id, zone)
        );
        """
    )
    conn.commit()
    conn.close()

    def _test_connect():
        return sqlite3.connect(db_path)

    def _test_upsert_zone_index(c, raw_id, zone, subzone, ts):
        c.execute(
            "INSERT OR REPLACE INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,?,?,?)",
            (raw_id, zone, subzone, ts),
        )

    mod._bind_api_globals = lambda: None  # no-op in test context
    mod.connect = _test_connect
    mod._upsert_zone_index = _test_upsert_zone_index

    session_id = uuid.uuid4().hex[:12]
    project = "test_project"

    # Fake secret patterns that match SECRET_PATTERNS in clm_librarian_capture.py:
    #   r"\bsk-or-v1-[A-Za-z0-9_-]{20,}\b"
    #   r"(?i)\b(api[_-]?key|token|secret|password)\b\s*[:=]\s*[^\s,;]+"
    fake_secret_user = (
        "Please use this key: sk-or-v1-ABCDEFGHIJKLMNOPQRSTUVWXYZ123456 "
        "and also my password= hunter2secret"
    )
    fake_secret_assistant = (
        "I have set the token= 1234567890abcdef for you."
    )

    # 1) insert a turn with a secret
    result = mod.handle_capture(
        {
            "writer": "A",
            "session_id": session_id,
            "project": project,
            "turns": [
                {
                    "user_prompt": fake_secret_user,
                    "assistant_response": fake_secret_assistant,
                    "turn_index": 0,
                }
            ],
        }
    )
    assert result["ok"] is True, f"capture failed: {result}"
    assert result["inserted"] == 1
    raw_id = result["inserted_ids"][0]

    # 2) read the row back
    check_conn = sqlite3.connect(db_path)
    check_conn.row_factory = sqlite3.Row
    row = check_conn.execute(
        "SELECT user_prompt, assistant_response, redacted FROM raw_turns WHERE id=?",
        (raw_id,),
    ).fetchone()
    assert row is not None

    stored_up = row["user_prompt"]
    stored_ar = row["assistant_response"]
    redacted_flag = row["redacted"]

    # Assertions
    assert "[REDACTED_SECRET]" in stored_up, (
        f"user_prompt should contain [REDACTED_SECRET], got: {stored_up!r}"
    )
    assert "sk-or-v1-" not in stored_up, (
        f"user_prompt must not contain raw secret, got: {stored_up!r}"
    )
    assert "[REDACTED_SECRET]" in stored_ar, (
        f"assistant_response should contain [REDACTED_SECRET], got: {stored_ar!r}"
    )
    assert redacted_flag == 1, (
        f"redacted flag must be 1, got: {redacted_flag}"
    )

    # 3) insert a turn with NO secrets — assert redacted=0
    clean_result = mod.handle_capture(
        {
            "writer": "A",
            "session_id": session_id,
            "project": project,
            "turns": [
                {
                    "user_prompt": "How does Python work?",
                    "assistant_response": "Python is an interpreted language.",
                    "turn_index": 1,
                }
            ],
        }
    )
    assert clean_result["ok"] is True, f"clean capture failed: {clean_result}"
    clean_id = clean_result["inserted_ids"][0]
    clean_row = check_conn.execute(
        "SELECT user_prompt, assistant_response, redacted FROM raw_turns WHERE id=?",
        (clean_id,),
    ).fetchone()
    assert clean_row is not None
    assert clean_row["redacted"] == 0, (
        f"clean turns must have redacted=0, got: {clean_row['redacted']}"
    )

    check_conn.close()
