"""Tests for the :8082 snapshot fix plan — Sprint 1 (T-RC3).

File test cua plan fix :8082 (ISSUE_8082_SNAPSHOT_20261108), Stage 3.
Sprint 1: T-RC3 — semantic_capability() must not label a stale snapshot
(current=False, status="ready") as "snapshot_ready"; the correct label
is "snapshot_stale". Cac sprint sau them test vao cung file nay.
"""
from __future__ import annotations

import pytest

from clm_lib import routes_read, semantic_snapshot


class _FakeConn:
    def close(self) -> None:
        pass


class _FakeOwner:
    def __init__(self, state):
        self._state = state

    def readiness(self, conn, model):
        return dict(self._state)


def _state(current, status):
    return {
        "current": current,
        "status": status,
        "contract_present": True,
        "last_error": "",
        "failures": 0,
        "revision_aborts": 0,
        "retry_after_s": 0.0,
        "rows": 1,
        "last_build": {},
    }


@pytest.mark.parametrize(
    "current,status,expected",
    [
        (True, "ready", None),
        (False, "ready", "snapshot_stale"),
        (False, "cold", "snapshot_cold"),
        (False, "loading", "snapshot_loading"),
    ],
)
def test_semantic_capability_last_semantic_error(monkeypatch, current, status, expected):
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_ENABLED", "1")
    state = _state(current, status)
    monkeypatch.setattr(semantic_snapshot, "OWNER", _FakeOwner(state))
    monkeypatch.setattr(routes_read, "connect_readonly", lambda: _FakeConn(), raising=False)
    result = routes_read.semantic_capability()
    assert result["semantic_ready"] is current
    assert result["semantic_available"] is True
    assert result["semantic_snapshot"] == state
    assert result["last_semantic_error"] == expected
