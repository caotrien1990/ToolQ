"""WHY: UTC clock changes must not hide a stale upstream probe."""
from unittest.mock import MagicMock

import pytest

from q_agent import provider
from test_p26_runtime_clocks import Clock


@pytest.mark.parametrize("jump", [-100_000.0, 100_000.0])
@pytest.mark.parametrize("result", ["ok", "failure", "exception"])
def test_upstream_probe_freshness_uses_monotonic_after_every_outcome(monkeypatch, jump, result):
    clock = Clock()
    monkeypatch.setattr(provider, "time", clock)
    config = MagicMock()
    config.load.return_value = {"base_url": "https://fixture.invalid/v1", "model": "fixture"}
    service = provider.ProviderService(config, MagicMock())
    client = MagicMock()
    if result == "exception":
        client.list_models.side_effect = OSError("fixture offline")
    else:
        client.list_models.return_value = provider.ProviderResult(
            ok=result == "ok", kind="ok" if result == "ok" else "auth")
    monkeypatch.setattr(provider, "LTNAIClient", lambda *args, **kw: client)
    service._run_upstream_probe_once()
    initial = service._upstream_snapshot()
    assert initial["upstream_last_check_ts"] == clock.wall
    assert not initial["upstream_stale"]
    clock.wall += jump
    clock.mono += 1
    fresh = service._upstream_snapshot()
    assert not fresh["upstream_stale"]
    assert fresh["upstream_last_check_ts"] == initial["upstream_last_check_ts"]
    clock.mono += service.UPSTREAM_PROBE_STALE_SEC
    assert service._upstream_snapshot()["upstream_stale"]
