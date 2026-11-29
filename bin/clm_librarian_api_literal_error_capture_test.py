#!/usr/bin/env python3
"""Tests for literal error capture in clm_librarian_api."""

from __future__ import annotations

import json
import tempfile
import unittest
from email.message import Message
from io import BytesIO
from pathlib import Path

import clm_librarian_api as api


def _restore_bound(module, name: str, original) -> None:
    """Undo a late-bound-global patch: delete when the name was not yet bound.

    routes_read._bind_api_globals() only copies api globals that are NOT already
    present, so a test that leaves its fake behind would poison every later bind.
    """
    if original is None:
        if hasattr(module, name):
            delattr(module, name)
    else:
        setattr(module, name, original)


def _patch_bound(module, name: str, value):
    """Patch a late-bound global on its owning module; return the prior value.

    routes_read late-binds connect_readonly / log_event / should_pre_search from
    the active api module, so pyright cannot see them as module attributes; the
    setattr/getattr indirection is the runtime contract, not a type error.
    """
    original = getattr(module, name, None)
    setattr(module, name, value)
    return original


class LiteralErrorCaptureTest(unittest.TestCase):
    def test_exception_event_captures_name_traceback_and_hash(self) -> None:
        try:
            json.loads(None)  # type: ignore[arg-type]
        except Exception as exc:
            event = api.exception_event("synthetic_error", exc, endpoint="/pre_search")
        else:
            self.fail("json.loads(None) must raise so the error event is captured")

        self.assertEqual(event["kind"], "synthetic_error")
        self.assertEqual(event["error_name"], "TypeError")
        self.assertIn("the JSON object must be str, bytes or bytearray", event["error"])
        self.assertIn("Traceback", event["traceback"])
        self.assertEqual(len(event["traceback_sha256"]), 64)
        self.assertEqual(event["context"]["endpoint"], "/pre_search")

    def test_read_json_rejects_null_body_as_shape_error(self) -> None:
        handler = api.Handler.__new__(api.Handler)
        handler.headers = Message()
        handler.headers["Content-Length"] = "4"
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
        # STT-16 pins the HANDLER error path. handle_query is wrapped by
        # bounded_route (subprocess hard wall); the handler body under test is
        # __wrapped__. Its connect/log_event are late-bound into routes_read by
        # _bind_api_globals, so patch THAT namespace (patching api.* alone is
        # skipped by the bind when the name already exists in routes_read).
        # The read route opens connect_readonly, not connect.
        from clm_lib import routes_read
        handler = getattr(api.handle_query, "__wrapped__", api.handle_query)
        orig_connect = getattr(routes_read, "connect_readonly", None)
        orig_log = getattr(routes_read, "log_event", None)
        try:
            def boom(*_a, **_k):
                raise RuntimeError("db connect failed")

            _patch_bound(routes_read, "connect_readonly", boom)
            _patch_bound(routes_read, "log_event", lambda ev: captured.append(ev))
            resp = handler({"q": "anything searchable", "agent_id": "test"})
        finally:
            _restore_bound(routes_read, "connect_readonly", orig_connect)
            _restore_bound(routes_read, "log_event", orig_log)

        self.assertFalse(resp["ok"])
        self.assertEqual(resp["error_name"], "RuntimeError")
        err = [e for e in captured if e.get("kind") == "query_error"]
        self.assertTrue(err, "expected a query_error event to be logged")
        self.assertEqual(err[0]["error_name"], "RuntimeError")
        self.assertIn("traceback", err[0])
        self.assertEqual(len(err[0]["traceback_sha256"]), 64)

    def test_handle_pre_search_db_failure_logs_pre_search_error(self) -> None:
        captured: list = []
        # STT-16 pins the HANDLER error path. handle_pre_search is wrapped by
        # bounded_route (subprocess hard wall); the handler body under test is
        # __wrapped__. Its connect/log_event/should_pre_search are late-bound into
        # routes_read by _bind_api_globals, so patch THAT namespace (patching api.*
        # alone is skipped by the bind when the name already exists in routes_read).
        # The read route opens connect_readonly, not connect.
        from clm_lib import routes_read
        handler = getattr(api.handle_pre_search, "__wrapped__", api.handle_pre_search)
        orig_connect = getattr(routes_read, "connect_readonly", None)
        orig_log = getattr(routes_read, "log_event", None)
        orig_should = getattr(routes_read, "should_pre_search", None)
        try:
            def boom(*_a, **_k):
                raise RuntimeError("db connect failed")

            # Force the gatekeeper to "needed" so the connect() path is exercised.
            _patch_bound(routes_read, "should_pre_search", lambda body: (
                True, "synthetic query", "test_forced", ["synthetic query"], {"mode": "test"}
            ))
            _patch_bound(routes_read, "connect_readonly", boom)
            _patch_bound(routes_read, "log_event", lambda ev: captured.append(ev))
            resp = handler({"agent_id": "test"})
        finally:
            _restore_bound(routes_read, "connect_readonly", orig_connect)
            _restore_bound(routes_read, "log_event", orig_log)
            _restore_bound(routes_read, "should_pre_search", orig_should)

        self.assertFalse(resp["ok"])
        self.assertEqual(resp["error_name"], "RuntimeError")
        err = [e for e in captured if e.get("kind") == "pre_search_error"]
        self.assertTrue(err, "expected a pre_search_error event to be logged")
        self.assertEqual(err[0]["error_name"], "RuntimeError")
        self.assertIn("traceback", err[0])


class LogEventFailOpenObservabilityTest(unittest.TestCase):
    """STT-18: log_event stays fail-open but records an observable signal."""

    def test_log_event_failure_does_not_raise_and_records_signal(self) -> None:
        # LOG_EVENT_FAILURES / LAST_LOG_EVENT_ERROR are runtime shims on
        # clm_librarian_api (_CacheShimModule.__getattr__/__setattr__ delegating to
        # clm_lib.cache), not static module attributes; getattr/setattr is the
        # runtime contract pyright cannot see, so reach them dynamically.
        orig_failures = getattr(api, "LOG_EVENT_FAILURES")
        orig_last = getattr(api, "LAST_LOG_EVENT_ERROR")
        orig_log_path = api.LOG_PATH
        try:
            setattr(api, "LOG_EVENT_FAILURES", 0)
            setattr(api, "LAST_LOG_EVENT_ERROR", None)

            with tempfile.TemporaryDirectory() as tmp:
                blocked_parent = Path(tmp) / "not_a_dir"
                blocked_parent.write_text("blocks mkdir", encoding="utf-8")
                api.LOG_PATH = blocked_parent / "log.jsonl"

                # Must NOT raise (fail-open contract).
                api.log_event({"kind": "synthetic_log_event"})

                self.assertEqual(getattr(api, "LOG_EVENT_FAILURES"), 1)
                last_error = getattr(api, "LAST_LOG_EVENT_ERROR")
                self.assertIsNotNone(last_error)
                self.assertIn("FileExistsError", last_error)

                # Second failure increments the counter.
                api.log_event({"kind": "synthetic_log_event_2"})
                self.assertEqual(getattr(api, "LOG_EVENT_FAILURES"), 2)
        finally:
            api.LOG_PATH = orig_log_path
            setattr(api, "LOG_EVENT_FAILURES", orig_failures)
            setattr(api, "LAST_LOG_EVENT_ERROR", orig_last)


class ReadJsonMediaTypeStatusTest(unittest.TestCase):
    """STT-23: unsupported Content-Type -> UnsupportedMediaTypeError (maps to HTTP 415)."""

    def test_unsupported_content_type_raises_dedicated_error(self) -> None:
        handler = api.Handler.__new__(api.Handler)
        handler.headers = Message()
        handler.headers["Content-Type"] = "text/plain"
        handler.headers["Content-Length"] = "3"
        handler.rfile = BytesIO(b"q=1")

        with self.assertRaises(api.UnsupportedMediaTypeError):
            api.Handler._read_json(handler)

    def test_unsupported_media_type_error_is_value_error_subclass(self) -> None:
        # Legacy callers / existing tests only catch ValueError; keep that contract.
        self.assertTrue(issubclass(api.UnsupportedMediaTypeError, ValueError))
        self.assertFalse(issubclass(api.UnsupportedMediaTypeError, api.PayloadTooLargeError))


if __name__ == "__main__":
    unittest.main()
