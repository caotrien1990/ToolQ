"""WHY: a new confirmation must never reauthorize an old, consumed token."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import pytest

from q_agent import guard


def frozen_clock(monkeypatch):
    monkeypatch.setattr(guard, "_utc_now", lambda: datetime(2026, 10, 28, tzinfo=timezone.utc))


def consume(service, reply):
    return service.validate_and_consume(token=reply["confirmation_token"], action="fixture",
                                        plan=reply["plan"], current_state_version=1)


def test_reissuing_identical_plan_cannot_resurrect_consumed_token(monkeypatch):
    frozen_clock(monkeypatch)
    service = guard.OperationGuard()
    first = service.dry_run("fixture", {}, 1, {})
    consume(service, first)
    second = service.dry_run("fixture", {}, 1, {})
    assert first["plan_hash"] == second["plan_hash"]
    with pytest.raises(guard.QAgentError, match="already used"):
        consume(service, first)
    assert consume(service, second)["validated"]


def test_independent_confirmations_in_same_second_remain_independent(monkeypatch):
    frozen_clock(monkeypatch)
    service = guard.OperationGuard()
    with ThreadPoolExecutor(max_workers=4) as pool:
        replies = list(pool.map(lambda _: service.dry_run("fixture", {}, 1, {}), range(12)))
    assert len({reply["confirmation_token"] for reply in replies}) == len(replies)
    for reply in replies:
        assert consume(service, reply)["validated"]
        with pytest.raises(guard.QAgentError, match="already used"):
            consume(service, reply)


def test_reissue_does_not_refresh_expired_token(monkeypatch):
    frozen_clock(monkeypatch)
    from types import SimpleNamespace
    elapsed = [0.0]
    monkeypatch.setattr(guard, "time", SimpleNamespace(monotonic=lambda: elapsed[0]))
    service = guard.OperationGuard(ttl_sec=1)
    first = service.dry_run("fixture", {}, 1, {})
    elapsed[0] = 2.0
    second = service.dry_run("fixture", {}, 1, {})
    with pytest.raises(guard.QAgentError, match="expired"):
        consume(service, first)
    assert consume(service, second)["validated"]
