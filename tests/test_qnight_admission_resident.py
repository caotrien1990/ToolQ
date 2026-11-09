# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""A deferred pass must never trigger post-dedup or open a watcher DB."""
import ast
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def resident(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT / "qsleep/bin"))
    spec = importlib.util.spec_from_file_location("admission_resident", ROOT / "qsleep/bin/clm_qnight_resident.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "HOME", tmp_path)
    monkeypatch.setattr(mod, "LED", tmp_path / "qsleep/ledger")
    monkeypatch.setattr(mod, "STATE", mod.LED / "qnight_state.json")
    monkeypatch.setattr(mod, "SESSION_PAUSE", mod.LED / "session_pause.json")
    monkeypatch.setattr(mod, "require_local", lambda _: None)
    monkeypatch.setattr(mod, "_log", lambda _: None)
    return mod

@pytest.mark.parametrize("code,payload,expected", [
    (75, {"ok": True, "incomplete": True, "deferred_phases": ["p1_metadata"]}, None),
    (0, {"ok": True, "incomplete": True, "deferred_phases": ["p2_dedup"]}, True),
    (75, {"ok": True}, False),
    (75, {"incomplete": True, "deferred_phases": "invalid"}, False),
    (1, {"error": "MODEL_REQUEST_FAILURES"}, False),
    (0, {"ok": True, "done": ["p1_metadata"]}, True),
])
def test_resident_classifies_exit_and_summary(resident, monkeypatch, code, payload, expected):
    monkeypatch.setattr(resident, "_run_capture_tree", lambda *a, **k: (code, json.dumps(payload), "", None))
    assert resident.run_qnight_low() is expected


@pytest.mark.parametrize("distill", [0, 1])
def test_deferred_cycle_never_runs_post_dedup(resident, monkeypatch, distill):
    import clm_qnight_common as common
    monkeypatch.setattr(common, "interactive_gate_active", lambda: False)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "distill_pending", lambda: distill)
    monkeypatch.setattr(resident, "resume_pending", lambda: True)
    monkeypatch.setattr(resident, "has_work", lambda: True)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: False)
    monkeypatch.setattr(resident, "_recover_gen_circuit", lambda: None)
    monkeypatch.setattr(resident, "run_qnight_low", lambda **k: None)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: pytest.fail("post-dedup after incomplete pass"))
    assert resident.cycle() == "deferred(writer)"


@pytest.mark.parametrize("blocker", ["embed(pid=47996)", "probe_unknown", None])
def test_watcher_purge_admission_precedes_database_open(blocker, capsys, monkeypatch):
    # Execute the actual admission prefix, ending at sqlite.connect. No live DB.
    path = ROOT / "bin/clm_folder_watcher.py"
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    main = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "main")
    slot = next(n for n in ast.walk(main)
                if isinstance(n, ast.If) and ast.unparse(n.test) == "_plock is not None")
    index = next(i for i, n in enumerate(slot.body)
                 if isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "purge_conn" for t in n.targets))
    fn = ast.FunctionDef(name="probe", args=ast.arguments(posonlyargs=[], args=[], kwonlyargs=[], kw_defaults=[], defaults=[]),
                         body=slot.body[:index + 1], decorator_list=[])
    compiled = ast.fix_missing_locations(ast.Module(body=[fn], type_ignores=[]))
    calls = []
    def connect(*a, **k):
        calls.append("connect")
        return object()
    from clm_lib import writer_admission
    monkeypatch.setattr(writer_admission, "connect_writer", connect)
    ns = {"foreign_writer_running": lambda job: calls.append(job) or blocker,
          "sqlite3": SimpleNamespace(connect=connect), "args": SimpleNamespace(db="isolated"),
          # WHY: this admission test assumes an active (not expired) yield.
          "_yield_lock_dir": None,
          "_yield_expiry_state": lambda _: (True, {}),
          "json": json}
    exec(compile(compiled, str(path), "exec"), ns)
    result = ns["probe"]()
    assert calls[0] == "folder_watcher_purge"
    if blocker is not None:
        assert result == 0 and calls == ["folder_watcher_purge"]
        assert json.loads(capsys.readouterr().out)["blocked_by"] == blocker
    else:
        assert calls == ["folder_watcher_purge", "connect"]
