#!/usr/bin/env python3
"""Tests for librarian capture source discovery and oversize tail windows."""

from __future__ import annotations

import argparse
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

import clm_librarian_capture as cap


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.write_text("\n".join(json.dumps(row, ensure_ascii=False) for row in rows) + "\n", encoding="utf-8")


def codex_user(text: str) -> dict:
    return {
        "type": "response_item",
        "payload": {
            "role": "user",
            "id": f"user-{text}",
            "content": [{"type": "input_text", "text": text}],
        },
    }


def codex_assistant(text: str) -> dict:
    return {
        "type": "response_item",
        "payload": {
            "role": "assistant",
            "id": f"assistant-{text}",
            "content": [{"type": "output_text", "text": text}],
        },
    }


def claude_user(text: str) -> dict:
    return {
        "type": "user",
        "sessionId": "claude-session",
        "cwd": "claude-project",
        "uuid": f"cu-{text}",
        "message": {"role": "user", "content": [{"type": "text", "text": text}]},
    }


def claude_assistant(text: str) -> dict:
    return {
        "type": "assistant",
        "sessionId": "claude-session",
        "uuid": f"ca-{text}",
        "message": {"role": "assistant", "content": [{"type": "text", "text": text}]},
    }


class CaptureOversizeWindowTest(unittest.TestCase):
    def test_discover_files_can_tail_window_or_skip_oversize(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            small = root / "small.jsonl"
            large = root / "large.jsonl"
            small.write_text("{}\n", encoding="utf-8")
            large.write_text(("x" * 2048) + "\n", encoding="utf-8")

            files, skipped = cap.discover_files(root, since_days=1, limit_files=10, max_file_mb=0.001, oversize_policy="tail-window")
            by_name = {item.path.name: item for item in files}
            self.assertEqual(skipped, 0)
            self.assertFalse(by_name["small.jsonl"].tail_window)
            self.assertTrue(by_name["large.jsonl"].tail_window)

            files2, skipped2 = cap.discover_files(root, since_days=1, limit_files=10, max_file_mb=0.001, oversize_policy="skip")
            self.assertEqual(skipped2, 1)
            self.assertEqual([item.path.name for item in files2], ["small.jsonl"])

    def test_parse_jsonl_tail_offset_skips_partial_first_line(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "tail.jsonl"
            p.write_bytes(b'{"old": true}\n' + (b"x" * 200) + b'\n{"new": true}\n')

            rows = list(cap.parse_jsonl(p, start_offset=30))
            self.assertEqual([row for _line, row in rows], [{"new": True}])

    def test_parse_jsonl_reports_invalid_utf8_without_silent_replacement(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "corrupt.jsonl"
            p.write_bytes(b'{"text":"bad \xff byte"}\n')
            findings: list[dict] = []

            rows = list(cap.parse_jsonl(p, findings=findings))

            self.assertEqual(rows, [])
            self.assertTrue(any(item["reason_code"] == "invalid_utf8_source_bytes" for item in findings))
            self.assertTrue(all(item["disposition"] == "quarantine" for item in findings))

    def test_valid_unicode_source_is_preserved_exactly(self) -> None:
        source = "chưa chính xác 😀 PowerShell C:\\Dữ liệu\\run.ps1"
        decoded, findings = cap.decode_source_line(source.encode("utf-8"))
        self.assertEqual(decoded, source)
        self.assertEqual(findings, [])

    def test_scan_writer_tail_window_captures_recent_codex_turn(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            source = root / "session.jsonl"
            filler = [{"type": "noop", "payload": {"text": "x" * 400}} for _ in range(8)]
            write_jsonl(source, filler + [codex_user("new prompt"), codex_assistant("new response")])

            args = argparse.Namespace(
                since_days=1,
                limit_files=10,
                max_file_mb=0.001,
                oversize_policy="tail-window",
                max_text_chars=50000,
            )
            conn = sqlite3.connect(":memory:")
            try:
                cap.init_db(conn)
                summary = cap.scan_writer("codex", root, args, conn)
                row = conn.execute("SELECT user_prompt, assistant_response FROM raw_turns").fetchone()
            finally:
                conn.close()

            self.assertEqual(summary["tail_windowed_files"], 1)
            self.assertEqual(summary["skipped_oversize"], 0)
            self.assertEqual(summary["turns_inserted"], 1)
            self.assertEqual(row, ("new prompt", "new response"))

    def test_scan_writer_tail_window_captures_recent_claude_turn(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            source = root / "claude.jsonl"
            filler = [{"type": "noop", "message": {"content": "x" * 400}} for _ in range(8)]
            write_jsonl(source, filler + [claude_user("claude prompt"), claude_assistant("claude response")])

            args = argparse.Namespace(
                since_days=1,
                limit_files=10,
                max_file_mb=0.001,
                oversize_policy="tail-window",
                max_text_chars=50000,
            )
            conn = sqlite3.connect(":memory:")
            try:
                cap.init_db(conn)
                summary = cap.scan_writer("claude", root, args, conn)
                row = conn.execute("SELECT writer, user_prompt, assistant_response FROM raw_turns").fetchone()
            finally:
                conn.close()

            self.assertEqual(summary["tail_windowed_files"], 1)
            self.assertEqual(summary["turns_inserted"], 1)
            self.assertEqual(row, ("claude", "claude prompt", "claude response"))

    def test_scan_writer_dedup_skips_existing_content_hash(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            source = root / "session.jsonl"
            write_jsonl(source, [codex_user("same prompt"), codex_assistant("same response")])
            args = argparse.Namespace(
                since_days=1,
                limit_files=10,
                max_file_mb=1,
                oversize_policy="skip",
                max_text_chars=50000,
            )
            conn = sqlite3.connect(":memory:")
            try:
                cap.init_db(conn)
                first = cap.scan_writer("codex", root, args, conn)
                second = cap.scan_writer("codex", root, args, conn)
                count = conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0]
            finally:
                conn.close()

            self.assertEqual(first["turns_inserted"], 1)
            # An unchanged durable checkpoint now skips I/O before hash dedup.
            self.assertEqual(second["files_scanned"], 0)
            self.assertEqual(second["turns_inserted"], 0)
            self.assertEqual(count, 1)

    def test_scan_writer_dry_run_path_finds_turns_without_db_writes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            write_jsonl(root / "session.jsonl", [codex_user("dry prompt"), codex_assistant("dry response")])
            args = argparse.Namespace(
                since_days=1,
                limit_files=10,
                max_file_mb=1,
                oversize_policy="skip",
                max_text_chars=50000,
            )

            summary = cap.scan_writer("codex", root, args, conn=None)

            self.assertEqual(summary["turns_found"], 1)
            self.assertEqual(summary["turns_inserted"], 0)

    def test_codex_project_uses_root_payload_workdir_when_present(self) -> None:
        event = {"payload": {"workdir": "D:\\project"}}

        self.assertEqual(cap.codex_project(event, "fallback"), "D:\\project")


if __name__ == "__main__":
    unittest.main()
