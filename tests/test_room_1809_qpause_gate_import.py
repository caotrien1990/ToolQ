# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""Room 1809 audit of point 66: the QPause drain gate must load in the LIVE API.

The API runs with bin/ on sys.path and nothing above it, so qsleep/ is not an
importable package there. "from qsleep.controller.qwake import" resolved only
under pytest's pythonpath=".", which is why the point-66 suite passed while
every live /ops_qpause stopped the model and then answered WRITER_NOT_QUIESCENT
without rolling back a lease. These tests import in a child interpreter whose
sys.path matches production, so pytest's own path cannot mask the defect again.
"""
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"

# Production sys.path: the API is launched as a script from bin/ (runner
# -WorkingDirectory <home>/bin), so sys.path[0] is bin/ and neither '' nor the
# ToolQ root is on it.
_PRELUDE = (
    "import os, sys\n"
    "root = os.path.normcase(os.path.abspath(%r))\n"
    "sys.path[:] = [p for p in sys.path if p not in ('', '.') and\n"
    "               os.path.normcase(os.path.abspath(p)) != root]\n"
    "sys.path.insert(0, %r)\n"
) % (str(ROOT), str(BIN))


def _child(body, tmp_path):
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    env["PYTHONIOENCODING"] = "utf-8"
    proc = subprocess.run([sys.executable, "-c", _PRELUDE + body], cwd=str(BIN),
                          env=env, capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, proc.stderr[-2000:]
    return json.loads(proc.stdout.strip().splitlines()[-1])


def test_package_import_is_dead_under_the_production_path(tmp_path):
    """Positive control: if this ever imports, the child no longer matches
    production and the test below proves nothing."""
    out = _child(
        "import json\n"
        "try:\n"
        "    import qsleep.controller.qwake\n"
        "    print(json.dumps({'imported': True}))\n"
        "except ImportError as exc:\n"
        "    print(json.dumps({'imported': False, 'error': type(exc).__name__}))\n",
        tmp_path)
    assert out == {"imported": False, "error": "ModuleNotFoundError"}


def test_loader_runs_the_real_qwake_drain_under_the_production_path(tmp_path):
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    out = _child(
        "import inspect, json\n"
        "from pathlib import Path\n"
        "import clm_lib.routes_write as rw\n"
        "gate = rw._load_quiescence_gate(Path(%r))\n"
        "ledger = Path(%r)\n"
        "(ledger / 'qnight_pause.json').write_text('{}', encoding='utf-8')\n"
        "quiet = gate(ledger, timeout_seconds=1.0)\n"
        "(ledger / 'qnight_pause.json').unlink()\n"
        "try:\n"
        "    gate(ledger, timeout_seconds=1.0)\n"
        "    lost = None\n"
        "except RuntimeError as exc:\n"
        "    lost = str(exc)\n"
        "print(json.dumps({'file': inspect.getsourcefile(gate), 'quiet': quiet,\n"
        "                  'lost': lost}))\n" % (str(ROOT), str(ledger)),
        tmp_path)
    assert Path(out["file"]).resolve() == (ROOT / "qsleep" / "controller" / "qwake.py").resolve()
    assert out["quiet"] is None
    assert out["lost"] == "QNight pause disappeared before QWake teardown"


def _point66_handler():
    spec = importlib.util.spec_from_file_location(
        "_room1809_qpause66", ROOT / "tests" / "test_qpause_rollback_66.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod._handler


def test_unloadable_gate_fails_before_the_model_stop(tmp_path, monkeypatch):
    """A gate that cannot load must not cost the model: before the fix the
    import sat after kill_llama_checked(), so the model died for nothing."""
    handle, events = _point66_handler()(tmp_path, monkeypatch)

    def unloadable(_home):
        raise ModuleNotFoundError("No module named 'qwake'")
    handle.__globals__["_load_quiescence_gate"] = unloadable
    out = handle({})
    assert out["ok"] is False
    assert out["error_name"] == "QUIESCENCE_GATE_UNAVAILABLE"
    assert out["model_killed"] is False
    assert out["pause_applied"] is True
    assert "retryable" not in out
    assert events == ["pause"]
