"""Q4_CAPTURE_LOSS — regression tests for two data-loss bugs in clm_librarian_capture.

BUG 1 (tail-window prune): When --oversize-policy tail-window is used, live_hashes only
contains turns inside the tail window. prune_stale_turns() then marks every earlier turn
as stale — data loss for turns that still exist in the file before the window.

BUG 2 (multi-message answer loss): For a JSONL sequence
[user_prompt, assistant_pre_tool, tool_result, assistant_final_answer], the first
assistant block consumes last_user (sets it to None), and the final assistant block
has no last_user so it is silently discarded.
"""
import importlib.util
import json
import sqlite3
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest

# ---------------------------------------------------------------------------
# Import the module under test from this checkout, never a fixed live path: a clone gate must test the clone
# ---------------------------------------------------------------------------
_CAPTURE_PATH = Path(__file__).resolve().parents[1] / "bin" / "clm_librarian_capture.py"

# We need clm_text_integrity on sys.path for the import inside the capture module
_bin_dir = str(_CAPTURE_PATH.parent)
if _bin_dir not in sys.path:
    sys.path.insert(0, _bin_dir)

_spec = importlib.util.spec_from_file_location("clm_librarian_capture", str(_CAPTURE_PATH))
assert _spec is not None and _spec.loader is not None
capture = importlib.util.module_from_spec(_spec)
# Register in sys.modules BEFORE exec_module so @dataclass can resolve cls.__module__
sys.modules["clm_librarian_capture"] = capture
_spec.loader.exec_module(capture)

Turn = capture.Turn
DiscoveredFile = capture.DiscoveredFile
parse_claude = capture.parse_claude
parse_codex = capture.parse_codex
content_hash = capture.content_hash
init_db = capture.init_db
scan_writer = capture.scan_writer
insert_turn = capture.insert_turn


# ===================================================================
# BUG 1 — tail-window capture prunes everything outside the window
# ===================================================================

def _write_jsonl(path: Path, events: list[dict]) -> None:
    """Write a list of events as JSONL."""
    with path.open("w", encoding="utf-8") as f:
        for event in events:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")


def _make_claude_events(session_id: str, pairs: list[tuple[str, str]], start_line: int = 1) -> list[dict]:
    """Generate pairs of (user_prompt, assistant_response) events."""
    events = []
    line = start_line
    for i, (user_text, assistant_text) in enumerate(pairs):
        events.append({
            "type": "user",
            "sessionId": session_id,
            "uuid": f"user-{line}",
            "timestamp": f"2026-01-01T00:{i:02d}:00Z",
            "cwd": "/test/project",
            "message": {"role": "user", "content": user_text},
        })
        line += 1
        events.append({
            "type": "assistant",
            "sessionId": session_id,
            "uuid": f"assistant-{line}",
            "timestamp": f"2026-01-01T00:{i:02d}:30Z",
            "message": {"role": "assistant", "content": assistant_text},
        })
        line += 1
    return events


class TestTailWindowPrune:
    """BUG 1: tail-window capture must NOT prune turns outside the window."""

    def test_tail_window_does_not_prune_earlier_turns(self, tmp_path):
        """Ingest a session with 3 turns. Then re-ingest with tail-window
        (which only sees the last 2 turns). The first turn must NOT be
        soft-deleted."""
        db_path = tmp_path / "test.db"
        jsonl_dir = tmp_path / "sessions"
        jsonl_dir.mkdir()
        jsonl_path = jsonl_dir / "session1.jsonl"

        # 3 conversation turns
        events = _make_claude_events("sess1", [
            ("What is Python?", "Python is a programming language."),
            ("What is Rust?", "Rust is a systems language."),
            ("What is Go?", "Go is a compiled language."),
        ])
        _write_jsonl(jsonl_path, events)

        conn = sqlite3.connect(str(db_path))
        conn.execute("PRAGMA foreign_keys=ON")
        init_db(conn)
        # zone_index is created by a separate migration in production;
        # insert_turn() writes to it, so we need it in the test DB.
        conn.execute(
            "CREATE TABLE IF NOT EXISTS zone_index ("
            "  raw_turn_id INTEGER NOT NULL,"
            "  zone TEXT NOT NULL,"
            "  subzone TEXT,"
            "  ingested_at TEXT NOT NULL"
            ")"
        )
        conn.commit()

        # --- Pass 1: full file ingest (no tail-window) ---
        args1 = SimpleNamespace(
            since_days=30, limit_files=0, max_file_mb=100.0,
            oversize_policy="skip", max_text_chars=50000, skip_prune=False,
        )
        scan_writer("claude", jsonl_dir, args1, conn)
        conn.commit()

        # Verify all 3 turns inserted
        count_before = conn.execute(
            "SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NULL"
        ).fetchone()[0]
        assert count_before == 3, f"Expected 3 turns after full ingest, got {count_before}"

        # --- Pass 2: simulate tail-window re-ingest ---
        actual_size = jsonl_path.stat().st_size
        small_mb = (actual_size * 0.4) / (1024 * 1024)

        args2 = SimpleNamespace(
            since_days=30, limit_files=0, max_file_mb=small_mb,
            oversize_policy="tail-window", max_text_chars=50000, skip_prune=False,
        )
        scan_writer("claude", jsonl_dir, args2, conn)
        conn.commit()

        # The first turn must STILL be alive (not soft-deleted)
        alive_count = conn.execute(
            "SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NULL"
        ).fetchone()[0]

        python_alive = conn.execute(
            "SELECT COUNT(*) FROM raw_turns WHERE user_prompt LIKE '%Python%' AND deleted_at IS NULL"
        ).fetchone()[0]

        conn.close()

        assert python_alive >= 1, (
            f"BUG 1 REGRESSION: First turn (Python) was pruned by tail-window capture. "
            f"Alive turns: {alive_count}/3, python_alive={python_alive}"
        )
        assert alive_count >= 3, (
            f"BUG 1 REGRESSION: Expected >=3 alive turns after tail-window re-ingest, "
            f"got {alive_count}"
        )


# ===================================================================
# BUG 2 — multi-message Claude answers silently lose the final answer
# ===================================================================

class TestMultiMessageAnswer:
    """BUG 2: Multi-block assistant responses (with tool-use in between)
    must capture the FINAL answer, not just the pre-tool preamble."""

    def test_claude_tool_loop_captures_final_answer(self, tmp_path):
        """JSONL: [user, assistant(pre-tool text), tool_result, assistant(final answer)]
        The final answer must NOT be lost."""
        jsonl_path = tmp_path / "tool_loop.jsonl"
        events = [
            {
                "type": "user",
                "sessionId": "sess-tl",
                "uuid": "u1",
                "timestamp": "2026-01-01T00:00:00Z",
                "cwd": "/test/project",
                "message": {"role": "user", "content": "Read the file and tell me what it says"},
            },
            {
                "type": "assistant",
                "sessionId": "sess-tl",
                "uuid": "a1",
                "timestamp": "2026-01-01T00:00:05Z",
                "message": {
                    "role": "assistant",
                    "content": [
                        {"type": "text", "text": "Let me read that file for you."},
                        {"type": "tool_use", "id": "tool1", "name": "read_file", "input": {"path": "test.txt"}},
                    ],
                },
            },
            {
                "type": "user",
                "sessionId": "sess-tl",
                "uuid": "tr1",
                "timestamp": "2026-01-01T00:00:06Z",
                "message": {
                    "role": "user",
                    "content": [
                        {"type": "tool_result", "tool_use_id": "tool1", "content": "Hello World from test.txt"},
                    ],
                },
            },
            {
                "type": "assistant",
                "sessionId": "sess-tl",
                "uuid": "a2",
                "timestamp": "2026-01-01T00:00:10Z",
                "message": {
                    "role": "assistant",
                    "content": [
                        {"type": "text", "text": "The file says: Hello World from test.txt"},
                    ],
                },
            },
        ]
        _write_jsonl(jsonl_path, events)

        turns, errors = parse_claude(jsonl_path, max_chars=50000)

        assert errors == 0, f"Unexpected parse errors: {errors}"
        assert len(turns) >= 1, f"Expected at least 1 turn, got {len(turns)}"

        # The critical assertion: the final answer must be captured
        all_responses = " ".join(t.assistant_response for t in turns)
        assert "Hello World from test.txt" in all_responses, (
            f"BUG 2 REGRESSION: Final assistant answer lost. "
            f"Captured responses: {[t.assistant_response for t in turns]}"
        )

    def test_claude_multi_tool_loop_captures_all_blocks(self, tmp_path):
        """Two tool-use cycles before the final answer. All assistant text
        blocks must be accumulated into the turn."""
        jsonl_path = tmp_path / "multi_tool.jsonl"
        events = [
            {
                "type": "user",
                "sessionId": "sess-mt",
                "uuid": "u1",
                "timestamp": "2026-01-01T00:00:00Z",
                "cwd": "/test",
                "message": {"role": "user", "content": "Check both files"},
            },
            {
                "type": "assistant",
                "sessionId": "sess-mt",
                "uuid": "a1",
                "timestamp": "2026-01-01T00:00:01Z",
                "message": {
                    "role": "assistant",
                    "content": [
                        {"type": "text", "text": "Let me check the first file."},
                        {"type": "tool_use", "id": "t1", "name": "read", "input": {}},
                    ],
                },
            },
            {
                "type": "user",
                "sessionId": "sess-mt",
                "uuid": "tr1",
                "timestamp": "2026-01-01T00:00:02Z",
                "message": {
                    "role": "user",
                    "content": [{"type": "tool_result", "tool_use_id": "t1", "content": "file1 content"}],
                },
            },
            {
                "type": "assistant",
                "sessionId": "sess-mt",
                "uuid": "a2",
                "timestamp": "2026-01-01T00:00:03Z",
                "message": {
                    "role": "assistant",
                    "content": [
                        {"type": "text", "text": "Now checking the second file."},
                        {"type": "tool_use", "id": "t2", "name": "read", "input": {}},
                    ],
                },
            },
            {
                "type": "user",
                "sessionId": "sess-mt",
                "uuid": "tr2",
                "timestamp": "2026-01-01T00:00:04Z",
                "message": {
                    "role": "user",
                    "content": [{"type": "tool_result", "tool_use_id": "t2", "content": "file2 content"}],
                },
            },
            {
                "type": "assistant",
                "sessionId": "sess-mt",
                "uuid": "a3",
                "timestamp": "2026-01-01T00:00:05Z",
                "message": {
                    "role": "assistant",
                    "content": "FINAL_SYNTHESIS: Both files checked successfully.",
                },
            },
        ]
        _write_jsonl(jsonl_path, events)

        turns, errors = parse_claude(jsonl_path, max_chars=50000)

        assert errors == 0
        assert len(turns) >= 1, f"Expected at least 1 turn, got {len(turns)}"

        all_responses = " ".join(t.assistant_response for t in turns)
        assert "FINAL_SYNTHESIS" in all_responses, (
            f"BUG 2 REGRESSION: Final synthesis lost in multi-tool loop. "
            f"Responses: {[t.assistant_response for t in turns]}"
        )

    def test_simple_user_assistant_still_works(self, tmp_path):
        """Regression guard: simple user->assistant pairs must still work."""
        jsonl_path = tmp_path / "simple.jsonl"
        events = [
            {
                "type": "user",
                "sessionId": "sess-simple",
                "uuid": "u1",
                "timestamp": "2026-01-01T00:00:00Z",
                "cwd": "/test",
                "message": {"role": "user", "content": "Hello"},
            },
            {
                "type": "assistant",
                "sessionId": "sess-simple",
                "uuid": "a1",
                "timestamp": "2026-01-01T00:00:01Z",
                "message": {"role": "assistant", "content": "Hi there!"},
            },
            {
                "type": "user",
                "sessionId": "sess-simple",
                "uuid": "u2",
                "timestamp": "2026-01-01T00:01:00Z",
                "cwd": "/test",
                "message": {"role": "user", "content": "How are you?"},
            },
            {
                "type": "assistant",
                "sessionId": "sess-simple",
                "uuid": "a2",
                "timestamp": "2026-01-01T00:01:01Z",
                "message": {"role": "assistant", "content": "I'm doing well."},
            },
        ]
        _write_jsonl(jsonl_path, events)

        turns, errors = parse_claude(jsonl_path, max_chars=50000)

        assert errors == 0
        assert len(turns) == 2, f"Expected 2 turns for simple exchange, got {len(turns)}"
        assert "Hi there!" in turns[0].assistant_response
        assert "doing well" in turns[1].assistant_response

    def test_codex_tool_loop_captures_final_answer(self, tmp_path):
        """Same bug exists in parse_codex — verify it's fixed there too."""
        jsonl_path = tmp_path / "codex_tool.jsonl"
        events = [
            {
                "type": "response_item",
                "timestamp": "2026-01-01T00:00:00Z",
                "payload": {
                    "role": "user",
                    "id": "cu1",
                    "session_id": "codex-sess",
                    "cwd": "/test",
                    "content": "Run the command and tell me the output",
                },
            },
            {
                "type": "response_item",
                "timestamp": "2026-01-01T00:00:01Z",
                "payload": {
                    "role": "assistant",
                    "id": "ca1",
                    "content": [
                        {"type": "text", "text": "Let me run that command."},
                        {"type": "function_call", "id": "fc1", "name": "run_cmd", "arguments": "{}"},
                    ],
                },
            },
            {
                "type": "response_item",
                "timestamp": "2026-01-01T00:00:02Z",
                "payload": {
                    "role": "user",
                    "id": "fco1",
                    "content": [
                        {"type": "function_call_output", "call_id": "fc1", "output": "Command output: 42"},
                    ],
                },
            },
            {
                "type": "response_item",
                "timestamp": "2026-01-01T00:00:03Z",
                "payload": {
                    "role": "assistant",
                    "id": "ca2",
                    "content": "FINAL_CODEX_ANSWER: The output is 42.",
                },
            },
        ]
        _write_jsonl(jsonl_path, events)

        turns, errors = parse_codex(jsonl_path, max_chars=50000)

        assert errors == 0
        assert len(turns) >= 1, f"Expected at least 1 turn, got {len(turns)}"

        all_responses = " ".join(t.assistant_response for t in turns)
        assert "FINAL_CODEX_ANSWER" in all_responses, (
            f"BUG 2 REGRESSION (codex): Final answer lost. "
            f"Responses: {[t.assistant_response for t in turns]}"
        )
