"""WHY: wall-clock corrections and slow gate I/O must not mint runtime budget."""
import ast
import logging
from pathlib import Path
from typing import Any

import pytest

from clm_lib import interactive_hold as hold
import clm_semantic_embed as embed

ROOT = Path(__file__).resolve().parents[1]


class Clock:
    def __init__(self):
        self.mono = 100.0
        self.wall = 1_000_000.0
        self.sleeps = []

    def monotonic(self):
        return self.mono

    def time(self):
        return self.wall

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.mono += seconds


def test_slow_gate_read_consumes_wait_budget_before_sleep(monkeypatch):
    clock = Clock()
    monkeypatch.setattr(hold, "time", clock)
    def active(_path):
        clock.mono += .3
        return True
    monkeypatch.setattr(hold, "active", active)
    waited = hold.wait_clear(max_wait=.2, sleep_fn=clock.sleep)
    assert clock.sleeps == []
    assert waited == pytest.approx(.3)


def test_wait_reports_oversleep_and_does_not_probe_again_past_deadline(monkeypatch):
    clock = Clock()
    reads = []
    monkeypatch.setattr(hold, "time", clock)
    monkeypatch.setattr(hold, "active", lambda path: reads.append(path) or True)
    def late_sleep(seconds):
        clock.sleeps.append(seconds)
        clock.mono += .45
    waited = hold.wait_clear(max_wait=.2, sleep_fn=late_sleep)
    assert waited == pytest.approx(.45)
    assert len(clock.sleeps) == len(reads) == 1


@pytest.mark.parametrize("wall_jump", [-100_000.0, 100_000.0])
def test_gate_wait_ignores_wall_jump_and_preserves_unbounded_release(monkeypatch, wall_jump):
    clock = Clock()
    monkeypatch.setattr(hold, "time", clock)
    monkeypatch.setattr(hold, "active", lambda _: len(clock.sleeps) < 2)
    monkeypatch.setattr(hold, "recently_released", lambda *a, **kw: False)
    monkeypatch.setattr(hold, "_poll", lambda: .1)
    def sleep(seconds):
        clock.sleep(seconds)
        clock.wall += wall_jump
    assert hold.wait_clear(max_wait=0, sleep_fn=sleep) == pytest.approx(.2)
    assert len(clock.sleeps) == 2


def test_wait_failure_logs_actual_elapsed_before_reraising(monkeypatch, caplog):
    clock = Clock()
    monkeypatch.setattr(hold, "time", clock)
    def fail(_):
        clock.mono += .75
        raise OSError("gate cannot be read")
    monkeypatch.setattr(hold, "active", fail)
    with caplog.at_level(logging.WARNING), pytest.raises(OSError, match="cannot be read"):
        hold.wait_clear(max_wait=1, sleep_fn=clock.sleep)
    assert "waited_seconds=0.75" in caplog.text


@pytest.mark.parametrize("wall_jump", [-100_000.0, 100_000.0])
def test_embed_uptime_uses_monotonic_but_stamps_remain_utc(monkeypatch, wall_jump):
    clock = Clock()
    monkeypatch.setattr(embed, "time", clock)
    monkeypatch.setattr(embed, "_EMBED_STARTED_MONO", clock.mono, raising=False)
    stats = dict(requests=0, segments=0, errors=0, latency_ms_total=0.0,
                 started_at=clock.wall, last_at=None)
    monkeypatch.setattr(embed, "_EMBED_STATS", stats)
    clock.wall += wall_jump
    clock.mono += 3
    embed._record_embed_stats(2, 4.0, False)
    snap = embed.embed_stats_snapshot()
    assert snap["uptime_s"] == 3
    assert snap["started_at"] == 1_000_000
    assert snap["last_at"] == clock.wall
    assert snap["avg_latency_ms"] == 4


@pytest.mark.parametrize("wall_jump", [-100_000.0, 100_000.0])
def test_watcher_budget_survives_clock_adjustment(monkeypatch, wall_jump):
    clock = Clock()
    tree = ast.parse((ROOT / "bin/clm_folder_watcher.py").read_text(encoding="utf-8-sig"))
    nodes: list[ast.stmt] = [n for n in tree.body if
             isinstance(n, ast.FunctionDef) and n.name == "_budget_exhausted"
             or isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "_RUN_T0" for t in n.targets)]
    ns: dict[str, Any] = {"time": clock, "RUN_MAX_SEC": 5}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "watcher-clock", "exec"), ns)
    clock.wall += wall_jump
    clock.mono += 4
    assert not ns["_budget_exhausted"]()
    clock.mono += 2
    assert ns["_budget_exhausted"]()


@pytest.mark.parametrize("wall_jump", [-100_000.0, 100_000.0])
def test_qnight_remaining_phase_budgets_ignore_wall_adjustment(wall_jump):
    clock = Clock()
    started = clock.wall
    started_mono = clock.mono
    clock.wall += wall_jump
    clock.mono += 500
    tree = ast.parse((ROOT / "qsleep/bin/clm_qnight_runner.py").read_text(encoding="utf-8-sig"))
    main = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "main")
    expressions = []
    for n in ast.walk(main):
        if isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "_left" for t in n.targets):
            expressions.append(n.value)
        if isinstance(n, ast.keyword) and n.arg == "budget_left_cb" and isinstance(n.value, ast.Lambda):
            expressions.append(n.value.body)
    assert len(expressions) == 3
    from clm_lib.qnight_pass import Frame
    env = {"QNIGHT_PASS_SPAWNED_AT": str(started), "QNIGHT_PASS_SPAWNED_MONO": str(started_mono),
           "QNIGHT_PASS_BUDGET_SEC": "1400"}
    frame = Frame(env, clock.wall, clock.mono)
    ns = dict(time=clock, _PASS_FRAME=frame, budget=frame.budget)
    for expression in expressions:
        assert eval(compile(ast.Expression(expression), "runner-budget", "eval"), ns) == 900
    assert frame.spawn_epoch == started


def test_watcher_all_in_process_budget_uses_are_monotonic():
    tree = ast.parse((ROOT / "bin/clm_folder_watcher.py").read_text(encoding="utf-8-sig"))
    durations = [n for n in ast.walk(tree) if isinstance(n, ast.BinOp) and isinstance(n.op, ast.Sub)
                 and isinstance(n.right, ast.Name) and n.right.id == "_RUN_T0"]
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    owners = []
    for duration in durations:
        parent = parents[duration]
        while not isinstance(parent, ast.FunctionDef):
            parent = parents[parent]
        owners.append(parent.name)
    # Fair folder slicing added main.remaining; every duration still needs a monotonic origin.
    assert sorted(owners) == ["_budget_exhausted", "_vision_describe", "main", "remaining", "watch_folder"]
    assert all(ast.unparse(n.left) == "time.monotonic()" for n in durations)
