"""Durable intent receipts; never infer a rollback across two databases.

The sidecar remains writable when librarian.db admission is busy. A crash between
the main commit and receipt finalization is deliberately indeterminate, not replay.
"""
from __future__ import annotations

from collections.abc import Callable
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import time
import threading
from typing import Any
import uuid

import psutil

from clm_lib.writer_admission import connect_writer

RETENTION_S = 7 * 24 * 60 * 60
_ACTIVE: set[tuple[str, str]] = set()
_ACTIVE_LOCK = threading.Lock()
_SCHEMA = """CREATE TABLE IF NOT EXISTS ingest_outcomes (
    defer_id TEXT PRIMARY KEY, client_key TEXT UNIQUE, request_hash TEXT NOT NULL,
    state TEXT NOT NULL, owner_pid INTEGER NOT NULL, owner_birth REAL NOT NULL,
    created_at REAL NOT NULL, expires_at REAL NOT NULL, outcome_json TEXT
)"""
_KEY = re.compile(r"ck_[A-Za-z0-9_-]{16,128}")
_ID = re.compile(r"di_[0-9a-f]{32}")


def _utc_now() -> float:
    # Persisted cross-process expiry, not an in-process elapsed-time clock.
    return time.time()


def _owner_identity() -> tuple[int, float]:
    return os.getpid(), psutil.Process().create_time()


def _owner_alive(pid: int, birth: float) -> bool:
    try:
        process = psutil.Process(pid)
        return process.create_time() == birth and process.status() != psutil.STATUS_ZOMBIE
    except (psutil.Error, OSError):
        return False  # Unknown ownership cannot prove a safe replay.


def _error(name: str, status: int, **extra: Any) -> dict[str, Any]:
    return {"ok": False, "result": "review_ingest_outcome", "error_name": name,
            "retryable": False, "_http_status": status, **extra}


def _check_key(key: Any) -> None:
    if key is not None and (not isinstance(key, str) or _KEY.fullmatch(key) is None):
        raise ValueError("client_key requires ck_ plus 16-128 token characters")


class OutcomeStore:
    def __init__(self, home: Path | str):
        self.home = Path(home)
        self.database = self.home / "qsleep" / "ledger" / "review_ingest_outcomes.sqlite3"

    def _local_key(self, row: dict[str, Any]) -> tuple[str, str]:
        return os.path.normcase(str(self.database.resolve())), row["defer_id"]

    def release_local(self, row: dict[str, Any]) -> None:
        # PID liveness alone cannot prove a request survived a finalization error.
        with _ACTIVE_LOCK:
            _ACTIVE.discard(self._local_key(row))
    def reserve(self, client_key: str | None, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        _check_key(client_key)
        encoded = json.dumps({"version": 1, "request": request}, sort_keys=True,
                             separators=(",", ":"), ensure_ascii=False, allow_nan=False)
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        self.database.parent.mkdir(parents=True, exist_ok=True)
        active_row = None
        try:
            with closing(connect_writer(self.database, timeout=2., writer="review_ingest_outcome")) as conn:
                conn.row_factory = sqlite3.Row
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    conn.execute(_SCHEMA)
                    prior = conn.execute("SELECT * FROM ingest_outcomes WHERE client_key=?",
                                         (client_key,)).fetchone() if client_key is not None else None
                    if prior is not None:
                        conn.rollback()
                        row = dict(prior)
                        if row["request_hash"] != digest:
                            raise ValueError("KEY_REUSE_MISMATCH")
                        return row, False
                    pid, birth = _owner_identity()
                    now = _utc_now()
                    row = dict(defer_id="di_" + uuid.uuid4().hex, client_key=client_key,
                               request_hash=digest, state="pending", owner_pid=pid,
                               owner_birth=birth, created_at=now, expires_at=now + RETENTION_S,
                               outcome_json=None)
                    conn.execute("INSERT INTO ingest_outcomes VALUES (?,?,?,?,?,?,?,?,?)",
                                 tuple(row.values()))
                    active_row = row
                    with _ACTIVE_LOCK:
                        _ACTIVE.add(self._local_key(row))
                    try:
                        conn.commit()
                    except BaseException:
                        self.release_local(row)
                        raise
                    return row, True
                except BaseException:
                    conn.rollback()
                    raise
        except BaseException:
            if active_row is not None:
                self.release_local(active_row)
            raise

    def finish(self, row: dict[str, Any], state: str, outcome: dict[str, Any]) -> dict[str, Any]:
        encoded = json.dumps(outcome, ensure_ascii=False, allow_nan=False)
        with closing(connect_writer(self.database, timeout=2., writer="review_ingest_outcome")) as conn:
            try:
                conn.execute("BEGIN IMMEDIATE")
                count = conn.execute(
                    "UPDATE ingest_outcomes SET state=?,outcome_json=? "
                    "WHERE defer_id=? AND state='pending' AND owner_pid=? AND owner_birth=?",
                    (state, encoded, row["defer_id"], row["owner_pid"], row["owner_birth"])).rowcount
                if count != 1:
                    raise RuntimeError("OUTCOME_OWNERSHIP_LOST")
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
        return dict(row, state=state, outcome_json=encoded)

    def view(self, row: dict[str, Any]) -> dict[str, Any]:
        handles = {"client_key": row["client_key"], "defer_id": row["defer_id"],
                   "expires_at": row["expires_at"],
                   "outcome_url": "/review_ingest/outcome?defer_id=" + row["defer_id"],
                   "disconnect_recovery": ("client_key" if row["client_key"] is not None
                                           else "defer_id_only_if_received")}
        if _utc_now() >= row["expires_at"]:
            return _error("OUTCOME_EXPIRED", 410, **handles)
        state = row["state"]
        outcome = json.loads(row["outcome_json"]) if row["outcome_json"] is not None else None
        owner_active = _owner_alive(row["owner_pid"], row["owner_birth"])
        if owner_active and row["owner_pid"] == os.getpid():
            with _ACTIVE_LOCK:
                owner_active = self._local_key(row) in _ACTIVE
        if state == "pending" and not owner_active:
            return _error("OUTCOME_OWNER_LOST", 200, state="indeterminate",
                          outcome=None, **handles)
        reply = dict(outcome or {})
        reply.update(handles, state=state, outcome=outcome, retryable=False, _http_status=200)
        if state == "pending":
            reply.update(ok=False, result="review_ingest_outcome", deferred=True,
                         retry_after_s=2, poll_required=True)
        elif state == "indeterminate":
            reply.update(ok=False, error_name=reply.get("error_name", "OUTCOME_INDETERMINATE"))
        return reply

    def get(self, *, client_key: str | None = None, defer_id: str | None = None) -> dict[str, Any]:
        if (client_key is None) == (defer_id is None):
            return _error("INVALID_OUTCOME_HANDLE", 400)
        try:
            _check_key(client_key)
            if defer_id is not None and (not isinstance(defer_id, str) or _ID.fullmatch(defer_id) is None):
                return _error("INVALID_OUTCOME_HANDLE", 400)
        except ValueError:
            return _error("INVALID_OUTCOME_HANDLE", 400)
        if not self.database.exists():
            return _error("OUTCOME_NOT_FOUND", 404)
        column, value = ("client_key", client_key) if client_key is not None else ("defer_id", defer_id)
        try:
            with closing(sqlite3.connect(self.database.as_uri() + "?mode=ro", uri=True, timeout=2.)) as conn:
                conn.row_factory = sqlite3.Row
                row = conn.execute("SELECT * FROM ingest_outcomes WHERE " + column + "=?", (value,)).fetchone()
            return self.view(dict(row)) if row is not None else _error("OUTCOME_NOT_FOUND", 404)
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError):
            return _error("OUTCOME_STORE_UNAVAILABLE", 503, state="indeterminate")


def execute_ingest(store: OutcomeStore, client_key: str | None, request: dict[str, Any],
                   callback: Callable[[], dict[str, Any]]) -> dict[str, Any]:
    try:
        row, fresh = store.reserve(client_key, request)
    except ValueError as exc:
        return _error("KEY_REUSE_MISMATCH" if str(exc) == "KEY_REUSE_MISMATCH"
                      else "INVALID_CLIENT_KEY", 409 if str(exc) == "KEY_REUSE_MISMATCH" else 400)
    except Exception:
        # No accepted durable intent: the mutation has not been invoked.
        return _error("OUTCOME_STORE_UNAVAILABLE", 503, state="indeterminate")
    if not fresh:
        reply = store.view(row)
        if reply.get("state") == "pending":
            reply["_http_status"] = 409
        reply["replayed"] = True
        return reply
    try:
        try:
            result = dict(callback(), retryable=False)
            if result.get("outcome_uncertain"):
                state = "indeterminate"
            elif result.get("committed_batches", 0) or result.get("ok"):
                state = "commit"
            else:
                state = "rollback"
        except Exception as exc:
            result = {"ok": False, "error_name": "INGEST_OUTCOME_UNKNOWN",
                      "error_type": type(exc).__name__}
            state = "indeterminate"
        try:
            finished = store.finish(row, state, result)
        except Exception:
            return _error("OUTCOME_PERSIST_FAILED", 503, state="indeterminate",
                          client_key=client_key, defer_id=row["defer_id"],
                          outcome_url="/review_ingest/outcome?defer_id=" + row["defer_id"])
        reply = store.view(finished)
        reply["replayed"] = False
        return reply
    finally:
        store.release_local(row)


def send_outcome(handler: Any, payload: dict[str, Any]) -> bool:
    """Wire adapter retains API response headers and client-disconnect handling."""
    body = dict(payload)
    status = int(body.pop("_http_status", 200))
    headers = {}
    if body.get("outcome_url"):
        headers["Location"] = body["outcome_url"]
    if body.get("retry_after_s"):
        headers["Retry-After"] = str(body["retry_after_s"])
    raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
    return handler._write_response(status, raw, "application/json; charset=utf-8", headers)
