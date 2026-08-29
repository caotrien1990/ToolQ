"""P2A MEDIUM: acquire_lease compares naive ISO as UTC, never TypeError-steals."""
from __future__ import annotations

import datetime
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from q_agent.errors import QAgentError
from q_agent.jobs import JobStore, _parse_lease_expires, _utc_now


def _store(tmp_path: Path) -> JobStore:
    return JobStore(tmp_path)


def _set_lease(store: JobStore, job_id: str, owner: str, expires: str) -> None:
    conn = sqlite3.connect(store.db_path)
    try:
        conn.execute(
            "UPDATE jobs SET lease_owner=?, lease_expires_utc=? WHERE id=?",
            (owner, expires, job_id),
        )
        conn.commit()
    finally:
        conn.close()


def test_parse_naive_is_utc() -> None:
    now = datetime.datetime(2026, 8, 29, 12, 0, tzinfo=datetime.timezone.utc)
    got = _parse_lease_expires("2026-08-29T13:00:00", now)
    assert got.tzinfo is not None
    assert got == datetime.datetime(2026, 8, 29, 13, 0, tzinfo=datetime.timezone.utc)


def test_parse_aware_keeps_instant() -> None:
    now = datetime.datetime(2026, 8, 29, 12, 0, tzinfo=datetime.timezone.utc)
    got = _parse_lease_expires("2026-08-29T13:00:00+00:00", now)
    assert got == datetime.datetime(2026, 8, 29, 13, 0, tzinfo=datetime.timezone.utc)


def test_parse_bad_iso_falls_back_to_now() -> None:
    now = datetime.datetime(2026, 8, 29, 12, 0, tzinfo=datetime.timezone.utc)
    assert _parse_lease_expires("not-a-date", now) == now


def test_naive_future_lease_is_not_stolen(tmp_path) -> None:
    store = _store(tmp_path)
    job = store.submit(kind="distill", idempotency_key="k1", input_ids=[1], input_hash="h")
    future = (_utc_now() + datetime.timedelta(hours=1)).replace(tzinfo=None).isoformat(timespec="seconds")
    _set_lease(store, job["id"], "owner-a", future)
    with pytest.raises(QAgentError) as exc:
        store.acquire_lease(job["id"], "owner-b")
    assert exc.value.code == "STATE_CONFLICT"
    assert store.get(job["id"])["lease_owner"] == "owner-a"


def test_naive_expired_lease_can_be_taken(tmp_path) -> None:
    store = _store(tmp_path)
    job = store.submit(kind="distill", idempotency_key="k2", input_ids=[1], input_hash="h")
    past = (_utc_now() - datetime.timedelta(hours=1)).replace(tzinfo=None).isoformat(timespec="seconds")
    _set_lease(store, job["id"], "owner-a", past)
    got = store.acquire_lease(job["id"], "owner-b")
    assert got["lease_owner"] == "owner-b"
