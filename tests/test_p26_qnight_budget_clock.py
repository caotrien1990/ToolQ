"""WHY: model and phase caps share one monotonic origin, including pre-loop time."""
import ast
import importlib
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from test_p26_runtime_clocks import Clock

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def budget(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "qsleep/bin"))
    return importlib.import_module("_qnight_budget")


@pytest.mark.parametrize("wall_jump", [-100_000.0, 100_000.0])
def test_call_budget_and_cap_spent_ignore_wall_clock(budget, monkeypatch, wall_jump):
    clock = Clock()
    monkeypatch.setattr(budget, "time", clock)
    job = SimpleNamespace(_max_sec=10, _cap_started=clock.mono)
    clock.wall += wall_jump
    clock.mono += 9.75
    seconds, from_cap = budget.call_budget(job, 120)
    assert seconds == .25 and from_cap
    assert not budget.cap_spent(job)
    clock.mono += .25
    assert budget.call_budget(job, 120) == (None, True)
    assert budget.cap_spent(job)


def test_cap_boundary_zero_is_a_valid_monotonic_origin(monkeypatch, budget):
    from test_qnight_p2_p4_regressions import common
    clock = Clock()
    clock.mono = 10
    monkeypatch.setattr(common, "time", clock)
    monkeypatch.setattr(budget, "time", clock)
    job = object.__new__(common.QNightJob)
    job._max_sec = 10
    job._cap_started = 0.0
    assert job.cap_reached()


@pytest.mark.parametrize("wall_jump", [-100_000.0, 100_000.0])
def test_spawn_epoch_converts_once_and_preloop_work_is_charged(tmp_path, monkeypatch, wall_jump, budget):
    from test_qnight_p2_p4_regressions import common
    clock = Clock()
    monkeypatch.setattr(common, "time", clock)
    monkeypatch.setattr(budget, "time", clock)
    monkeypatch.setenv("QNIGHT_PHASE_MAX_SEC", "60")
    monkeypatch.setenv("QNIGHT_PHASE_SPAWNED_AT", str(clock.wall - 20))
    job = common.QNightJob("metadata", db=tmp_path / "disposable.sqlite",
                          ledger=tmp_path / "qsleep/ledger", queue=tmp_path / "queue",
                          lock_dir=tmp_path / "locks")
    assert job._spawned_at == clock.wall - 20  # Display/protocol epoch remains unchanged.
    assert job._spawned_mono == 80
    clock.wall += wall_jump
    clock.mono += 39
    # Execute actual cap-origin statements only; no writer/model is started.
    tree = ast.parse((ROOT / "qsleep/bin/clm_qnight_common.py").read_text(encoding="utf-8-sig"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "QNightJob")
    run = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "run_clusters")
    selected = []
    for n in run.body:
        if not isinstance(n, ast.Assign):
            continue
        names = {ast.unparse(t) for t in n.targets}
        if names & {"started", "started_mono", "_spawned", "self._cap_started"}:
            selected.append(n)
    ns: dict[str, Any] = {"self": job, "time": clock}
    exec(compile(ast.Module(body=selected, type_ignores=[]), "cap-origin", "exec"), ns)
    assert job._cap_started == 80
    assert not job.cap_reached()
    clock.mono += 1
    assert job.cap_reached()


def test_qnight_phase_consumer_keeps_spawn_epoch_out_of_runtime_arithmetic():
    tree = ast.parse((ROOT / "qsleep/bin/clm_qnight_common.py").read_text(encoding="utf-8-sig"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "QNightJob")
    run = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "run_clusters")
    for n in ast.walk(run):
        if isinstance(n, ast.BinOp) and isinstance(n.op, ast.Sub):
            right = ast.unparse(n.right)
            if right in {"started", "self._cap_started"}:
                assert right != "started", "persisted/display epoch cannot be an elapsed origin"
