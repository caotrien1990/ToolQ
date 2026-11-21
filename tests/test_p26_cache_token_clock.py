"""WHY: process-local cache/token lifetimes must survive UTC corrections."""
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from clm_lib import dashboard_publisher as dashboard
from q_agent import guard
from test_p26_runtime_clocks import Clock


@pytest.mark.parametrize("jump", [-100_000.0, 100_000.0])
def test_dashboard_age_includes_collection_and_survives_wall_jump(monkeypatch, jump):
    clock = Clock()
    monkeypatch.setattr(dashboard, "time", clock)
    stamp = clock.wall
    def collect(*_):
        clock.mono += 3
        return {"published_at": stamp, "counts_observed_at": None}
    monkeypatch.setattr(dashboard, "collect", collect)
    publisher = dashboard.Publisher("unused.db", "unused.json", interval=10)
    value = publisher.refresh()
    assert value["published_at"] == stamp
    clock.wall += jump
    clock.mono += 2
    snapshot = publisher.read("zone_list")["snapshot"]
    assert snapshot["age_s"] == 5
    assert not snapshot["stale"]
    clock.mono += 16
    assert publisher.read("zone_list")["snapshot"]["stale"]


def test_failed_refresh_does_not_rejuvenate_previous_snapshot(monkeypatch):
    clock = Clock()
    monkeypatch.setattr(dashboard, "time", clock)
    monkeypatch.setattr(dashboard, "collect", lambda *_: {"published_at": clock.wall})
    publisher = dashboard.Publisher("unused.db", "unused.json", interval=10)
    publisher.refresh()
    clock.mono += 30
    def broken(*_):
        raise OSError("fixture")
    monkeypatch.setattr(dashboard, "collect", broken)
    with pytest.raises(OSError, match="fixture"):
        publisher.refresh()
    assert publisher.read("zone_list")["snapshot"]["age_s"] == 30
    assert publisher.read("zone_list")["snapshot"]["stale"]


@pytest.mark.parametrize("jump", [-100_000.0, 100_000.0])
@pytest.mark.parametrize("operation", ["consume", "sweep"])
def test_confirmation_token_uses_elapsed_ttl_without_changing_display(monkeypatch, jump, operation):
    clock = Clock()
    monkeypatch.setattr(guard, "time", clock, raising=False)
    monkeypatch.setattr(guard, "_utc_now", lambda: datetime.fromtimestamp(clock.wall, timezone.utc))
    service = guard.OperationGuard(ttl_sec=10)
    first = service.dry_run("fixture", {}, 1, {})
    assert first["expires_at"] == datetime.fromtimestamp(clock.wall + 10, timezone.utc).isoformat(timespec="seconds")
    clock.wall += jump
    clock.mono += 1
    assert service.sweep_expired() == 0
    if operation == "consume":
        assert service.validate_and_consume(token=first["confirmation_token"], action="fixture",
                                            plan=first["plan"], current_state_version=1)["validated"]
        first = service.dry_run("fixture", {}, 1, {})
    clock.mono += 11
    clock.wall -= jump
    if operation == "consume":
        with pytest.raises(guard.QAgentError, match="expired"):
            service.validate_and_consume(token=first["confirmation_token"], action="fixture",
                                         plan=first["plan"], current_state_version=1)
    else:
        assert service.sweep_expired() == 1


def test_first_idle_cycle_has_no_previous_switch_cooldown():
    # An absolute monotonic origin can be zero; no prior switch must remain eligible.
    import ast
    from pathlib import Path
    path = Path(__file__).resolve().parents[1] / "qsleep/bin/idle_watcher.py"
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    loop = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "loop")
    init = next(n for n in loop.body if isinstance(n, ast.Assign)
                and any(isinstance(t, ast.Name) and t.id == "last_switch" for t in n.targets))
    ns = {"time": SimpleNamespace(monotonic=lambda: 0.0), "COOLDOWN": 60}
    exec(compile(ast.Module(body=[init], type_ignores=[]), str(path), "exec"), ns)
    check = next(n for n in ast.walk(loop) if isinstance(n, ast.Compare)
                 and "last_switch" in ast.unparse(n))
    assert not eval(compile(ast.Expression(check), str(path), "eval"), ns)
