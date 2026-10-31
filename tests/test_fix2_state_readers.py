"""WHY: UI poll handles must allow DELETE sharing while the writer publishes."""
import ast
from contextlib import contextmanager
import importlib.util
import json
import os
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def routes(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "bin"))
    spec = importlib.util.spec_from_file_location("fix2_pb_routes", ROOT / "bin/clm_lib/routes_read.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "Path", Path, raising=False)  # API-bound global.
    return module


def caller(routes, site, led):
    # Execute each real reader expression, isolated from unrelated API/model probes.
    tree = ast.parse((ROOT / "bin/clm_lib/routes_read.py").read_text(encoding="utf-8"))
    name = site if isinstance(site, str) else "handle_ops_diagnose"
    handler = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    ns = dict(vars(routes), led=led)
    if isinstance(site, str):
        rj = next(n for n in handler.body if isinstance(n, ast.FunctionDef) and n.name == "rj")
        exec(compile(ast.Module(body=[rj], type_ignores=[]), "real-reader", "exec"), ns)
        return lambda: ns["rj"]("qnight_state.json")
    reads = [n for n in ast.walk(handler) if isinstance(n, ast.Assign)
             and any(isinstance(t, ast.Name) and t.id == "qn_raw" for t in n.targets)]
    expr = compile(ast.Expression(body=reads[site].value), "real-reader", "eval")
    return lambda: eval(expr, ns)


@pytest.mark.skipif(os.name != "nt", reason="Windows DELETE sharing")
@pytest.mark.parametrize("site", ["handle_ops_progress", "handle_qjobs_status", 0, 1])
def test_status_observer_allows_atomic_replace_with_open_snapshot(routes, tmp_path, monkeypatch, site):
    path = tmp_path / "qnight_state.json"
    state = routes._load_state_io()
    state.atomic_write_json(path, {"generation": "old"})
    opening = state._open_json_reader
    held = []
    @contextmanager
    def observed(p):
        with opening(p) as stream:
            held.append(str(p))
            # This happens while the reader handle is open, not after close.
            state.atomic_write_json(path, {"generation": "new"})
            yield stream
    original_open = Path.open
    @contextmanager
    def ordinary_open(p, *a, **k):
        with original_open(p, *a, **k) as stream:
            if p == path and (not a or "r" in a[0]):
                state.atomic_write_json(path, {"generation": "new"})
            yield stream
    monkeypatch.setattr(state, "_open_json_reader", observed)
    monkeypatch.setattr(Path, "open", ordinary_open)
    assert caller(routes, site, tmp_path)() == {"generation": "old"}
    assert held == [str(path)]
    with original_open(path, encoding="utf-8") as stream:
        assert json.load(stream) == {"generation": "new"}


@pytest.mark.parametrize("site", ["handle_ops_progress", "handle_qjobs_status"])
def test_missing_state_stays_unknown_in_poll_reader(routes, tmp_path, site):
    assert caller(routes, site, tmp_path)() is None


@pytest.mark.parametrize("site", [0, 1])
def test_diagnostic_missing_state_stays_an_error_not_idle(routes, tmp_path, site):
    with pytest.raises((OSError, ValueError)):
        caller(routes, site, tmp_path)()
