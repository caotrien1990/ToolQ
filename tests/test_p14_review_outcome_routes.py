"""WHY: exercise real ingest transactions and HTTP dispatch, with fixture DB only."""
from __future__ import annotations
import ast
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlparse
import uuid

import pytest

from test_review_ingest_incremental import incremental, publish  # noqa: F401
from test_room_0309_review_ingest import queue, item  # noqa: F401
from tests.helpers.filter_events import env, inspect  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
KEY = "ck_1123456789abcdef0123456789abcdef"


def test_real_ingest_disconnect_replay_keeps_first_result(incremental):
    mod, db, qdir = incremental
    publish(qdir, "first.jsonl", item("first"))
    first = mod.handle_review_ingest({"client_key": KEY})
    assert first["state"] == "commit" and first["committed_batches"] == 1
    publish(qdir, "second.jsonl", item("second"))
    replay = mod.handle_review_ingest({"client_key": KEY})
    assert replay["replayed"] and replay["ingested"] == 1
    assert inspect(db, "SELECT queue_id FROM review_queue") == [("first",)]


def test_real_partial_commit_survives_second_batch_rollback(incremental, monkeypatch):
    from clm_lib import review_ingest, review_outcomes
    mod, db, qdir = incremental
    paths = [publish(qdir, f"{i}.jsonl", item(str(i))) for i in range(2)]
    monkeypatch.setattr(review_ingest, "_BATCH_FILES", 1)
    monkeypatch.setattr(review_ingest.glob, "iglob", lambda _: iter(map(str, paths)))
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TRIGGER reject_second BEFORE INSERT ON review_queue "
                     "WHEN NEW.queue_id='1' BEGIN SELECT RAISE(ABORT,'fixture rejection'); END")
    reply = mod.handle_review_ingest({"client_key": KEY})
    assert not reply["ok"] and reply["state"] == "commit"
    assert reply["committed_batches"] == 1
    assert review_outcomes.OutcomeStore(db.parent).get(client_key=KEY)["state"] == "commit"


def test_commit_ack_lost_is_indeterminate_even_if_rollback_returns(incremental, monkeypatch):
    mod, db, qdir = incremental
    publish(qdir, "first.jsonl", item("first"))
    class AckLost(sqlite3.Connection):
        def commit(self):
            super().commit()
            raise sqlite3.OperationalError("simulated lost commit acknowledgement")
    monkeypatch.setattr(mod, "connect", lambda: sqlite3.connect(db, factory=AckLost))
    reply = mod.handle_review_ingest({"client_key": KEY})
    assert inspect(db, "SELECT queue_id FROM review_queue") == [("first",)]
    assert reply["state"] == "indeterminate" and reply["outcome_uncertain"]


def wire(mod, home, method, path, body=None, allowed=True):
    tree = ast.parse((ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    node = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == method)
    ns = {"Any": Any, "urlparse": urlparse, "HOME": home, "json": json, "uuid": uuid,
          "MAX_BODY_BYTES": 1_000_000, "MAX_ASK_BODY_BYTES": 1_000_000,
          "_log_event_with_timeout": lambda *a, **kw: "written",
          "handle_review_ingest": mod.handle_review_ingest,
          "log_event": lambda *a, **kw: None,
          "exception_event": lambda *a, **kw: {},
          "err_type_and_tail": lambda e, n: str(e)}
    exec(compile(ast.Module(body=[node], type_ignores=[]), "<real Handler>", "exec"), ns)
    captured = []
    def write(status, raw, content_type, headers=None):
        captured.append((status, json.loads(raw), headers or {}))
        return True
    request = SimpleNamespace(path=path, headers={}, _host_ok=lambda: allowed,
                              _read_json=lambda *a: body or {},
                              _send=lambda status, data: captured.append((status, data, {})),
                              _write_response=write, client_address=("127.0.0.1", 9999))
    ns[method](request)
    assert len(captured) == 1
    return captured[0]


def test_http_submit_then_get_recovers_after_lost_response(incremental):
    mod, db, qdir = incremental
    publish(qdir, "first.jsonl", item("first"))
    status, reply, headers = wire(mod, db.parent, "do_POST", "/review_ingest", {"client_key": KEY})
    assert status == 200 and reply["state"] == "commit"
    assert headers["Location"].startswith("/review_ingest/outcome?")
    status, recovered, _ = wire(mod, db.parent, "do_GET",
                                "/review_ingest/outcome?client_key=" + KEY)
    assert status == 200 and recovered["defer_id"] == reply["defer_id"]
    assert recovered["outcome"]["ingested"] == 1


@pytest.mark.parametrize("path", ["/review_ingest/outcome", "/api/review_ingest/outcome"])
def test_http_outcome_guard_precedes_lookup(incremental, path):
    mod, db, _ = incremental
    status, reply, _ = wire(mod, db.parent, "do_GET", path + "?client_key=" + KEY, allowed=False)
    assert status == 403 and reply["error_name"] == "HOST_NOT_ALLOWED"


def test_http_unknown_expired_and_poll_headers(incremental, monkeypatch):
    from clm_lib import review_outcomes as outcomes
    mod, db, _ = incremental
    status, _, _ = wire(mod, db.parent, "do_GET", "/review_ingest/outcome?client_key=" + KEY)
    assert status == 404
    monkeypatch.setattr(outcomes, "_utc_now", lambda: 100.)
    row, _ = outcomes.OutcomeStore(db.parent).reserve(KEY, {})
    status, reply, headers = wire(mod, db.parent, "do_GET",
                                 "/review_ingest/outcome?defer_id=" + row["defer_id"])
    assert status == 200 and reply["state"] == "pending" and headers["Retry-After"] == "2"
    monkeypatch.setattr(outcomes, "_utc_now", lambda: 100. + outcomes.RETENTION_S)
    status, reply, _ = wire(mod, db.parent, "do_GET", "/review_ingest/outcome?client_key=" + KEY)
    assert status == 410 and reply["error_name"] == "OUTCOME_EXPIRED"


def test_http_rejects_duplicate_handle_query_parameters(incremental):
    mod, db, _ = incremental
    status, _, _ = wire(mod, db.parent, "do_GET",
                         "/review_ingest/outcome?client_key=" + KEY + "&client_key=" + KEY)
    assert status == 400


def test_close_failure_after_commit_is_not_reported_as_rollback(incremental, monkeypatch):
    mod, db, qdir = incremental
    publish(qdir, "first.jsonl", item("first"))
    class CloseLost(sqlite3.Connection):
        def close(self):
            super().close()
            raise sqlite3.OperationalError("close error after commit")
    monkeypatch.setattr(mod, "connect", lambda: sqlite3.connect(db, factory=CloseLost))
    reply = mod.handle_review_ingest({"client_key": KEY})
    assert inspect(db, "SELECT queue_id FROM review_queue") == [("first",)]
    assert reply["state"] == "indeterminate"
