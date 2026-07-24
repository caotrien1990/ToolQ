#!/usr/bin/env python3
"""Tests for literal error capture in clm_librarian_api."""

from __future__ import annotations

import json
import tempfile
import unittest
from io import BytesIO
from pathlib import Path

import clm_librarian_api as api


class LiteralErrorCaptureTest(unittest.TestCase):
    def test_exception_event_captures_name_traceback_and_hash(self) -> None:
        try:
            json.loads(None)  # type: ignore[arg-type]
        except Exception as exc:
            event = api.exception_event("synthetic_error", exc, endpoint="/pre_search")

        self.assertEqual(event["kind"], "synthetic_error")
        self.assertEqual(event["error_name"], "TypeError")
        self.assertIn("the JSON object must be str, bytes or bytearray", event["error"])
        self.assertIn("Traceback", event["traceback"])
        self.assertEqual(len(event["traceback_sha256"]), 64)
        self.assertEqual(event["context"]["endpoint"], "/pre_search")

    def test_read_json_rejects_null_body_as_shape_error(self) -> None:
        handler = api.Handler.__new__(api.Handler)
        handler.headers = {"Content-Length": "4"}
        handler.rfile = BytesIO(b"null")

        with self.assertRaisesRegex(ValueError, "JSON body must be an object, got NoneType"):
            api.Handler._read_json(handler)

    # STT-15: traceback truncation boundary (clm_librarian_api.py exception_event
    # truncates to last 12000 chars). Use a synthetic oversized exception message
    # so the formatted traceback exceeds the boundary without deep recursion.
    def test_exception_event_truncates_oversized_traceback_to_12000(self) -> None:
        long_msg = "Z" * 20000
        try:
            raise RuntimeError(long_msg)
        except Exception as exc:  # noqa: BLE001
            event = api.exception_event("synthetic_oversize", exc)

        self.assertGreater(len(long_msg), 12000)
        self.assertLessEqual(len(event["traceback"]), 12000)
        self.assertEqual(len(event["traceback"]), 12000)
        self.assertEqual(len(event["traceback_sha256"]), 64)
        self.assertEqual(event["error_name"], "RuntimeError")


class HandlerDbFailurePathTest(unittest.TestCase):
    """STT-16: handler exception paths must log an *_error event and return ok=False."""

    def test_handle_query_db_failure_logs_query_error(self) -> None:
        captured: list = []
        orig_connect = api.connect
        orig_log = api.log_event
        try:
            def boom(*_a, **_k):
                raise RuntimeError("db connect failed")

            api.connect = boom
            api.log_event = lambda ev: captured.append(ev)
            resp = api.handle_query({"q": "anything searchable", "agent_id": "test"})
        finally:
            api.connect = orig_connect
            api.log_event = orig_log

        self.assertFalse(resp["ok"])
        self.assertEqual(resp["error_name"], "RuntimeError")
        err = [e for e in captured if e.get("kind") == "query_error"]
        self.assertTrue(err, "expected a query_error event to be logged")
        self.assertEqual(err[0]["error_name"], "RuntimeError")
        self.assertIn("traceback", err[0])
        self.assertEqual(len(err[0]["traceback_sha256"]), 64)

    def test_handle_pre_search_db_failure_logs_pre_search_error(self) -> None:
        captured: list = []
        orig_connect = api.connect
        orig_log = api.log_event
        orig_should = api.should_pre_search
        try:
            def boom(*_a, **_k):
                raise RuntimeError("db connect failed")

            # Force the gatekeeper to "needed" so the connect() path is exercised.
            api.should_pre_search = lambda body: (
                True, "synthetic query", "test_forced", ["synthetic query"], {"mode": "test"}
            )
            api.connect = boom
            api.log_event = lambda ev: captured.append(ev)
            resp = api.handle_pre_search({"agent_id": "test"})
        finally:
            api.connect = orig_connect
            api.log_event = orig_log
            api.should_pre_search = orig_should

        self.assertFalse(resp["ok"])
        self.assertEqual(resp["error_name"], "RuntimeError")
        err = [e for e in captured if e.get("kind") == "pre_search_error"]
        self.assertTrue(err, "expected a pre_search_error event to be logged")
        self.assertEqual(err[0]["error_name"], "RuntimeError")
        self.assertIn("traceback", err[0])


class LogEventFailOpenObservabilityTest(unittest.TestCase):
    """STT-18: log_event stays fail-open but records an observable signal."""

    def test_log_event_failure_does_not_raise_and_records_signal(self) -> None:
        orig_failures = api.LOG_EVENT_FAILURES
        orig_last = api.LAST_LOG_EVENT_ERROR
        orig_log_path = api.LOG_PATH
        try:
            api.LOG_EVENT_FAILURES = 0
            api.LAST_LOG_EVENT_ERROR = None

            with tempfile.TemporaryDirectory() as tmp:
                blocked_parent = Path(tmp) / "not_a_dir"
                blocked_parent.write_text("blocks mkdir", encoding="utf-8")
                api.LOG_PATH = blocked_parent / "log.jsonl"

                # Must NOT raise (fail-open contract).
                api.log_event({"kind": "synthetic_log_event"})

                self.assertEqual(api.LOG_EVENT_FAILURES, 1)
                self.assertIsNotNone(api.LAST_LOG_EVENT_ERROR)
                self.assertIn("FileExistsError", api.LAST_LOG_EVENT_ERROR)

                # Second failure increments the counter.
                api.log_event({"kind": "synthetic_log_event_2"})
                self.assertEqual(api.LOG_EVENT_FAILURES, 2)
        finally:
            api.LOG_PATH = orig_log_path
            api.LOG_EVENT_FAILURES = orig_failures
            api.LAST_LOG_EVENT_ERROR = orig_last


class ReadJsonMediaTypeStatusTest(unittest.TestCase):
    """STT-23: unsupported Content-Type -> UnsupportedMediaTypeError (maps to HTTP 415)."""

    def test_unsupported_content_type_raises_dedicated_error(self) -> None:
        handler = api.Handler.__new__(api.Handler)
        handler.headers = {"Content-Type": "text/plain", "Content-Length": "3"}
        handler.rfile = BytesIO(b"q=1")

        with self.assertRaises(api.UnsupportedMediaTypeError):
            api.Handler._read_json(handler)

    def test_unsupported_media_type_error_is_value_error_subclass(self) -> None:
        # Legacy callers / existing tests only catch ValueError; keep that contract.
        self.assertTrue(issubclass(api.UnsupportedMediaTypeError, ValueError))
        self.assertFalse(issubclass(api.UnsupportedMediaTypeError, api.PayloadTooLargeError))


if __name__ == "__main__":
    unittest.main()
