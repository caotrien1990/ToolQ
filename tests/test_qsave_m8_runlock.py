# -*- coding: utf-8 -*-
"""QSAVE S6 - M8 negative import-hook (draft 11.2).

Child with bin-only sys.path + recording sys.meta_path finder that RAISES on
clm_lib.runlock. Step A imports routes_write; Step B calls the three
provider-used state_io functions. The recorded attempt set MUST be empty.
"""
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"

_PRELUDE = (
    "import os, sys, json\n"
    "root = os.path.normcase(os.path.abspath(%r))\n"
    "sys.path[:] = [p for p in sys.path if p not in ('', '.') and\n"
    "               os.path.normcase(os.path.abspath(p)) != root]\n"
    "sys.path.insert(0, %r)\n"
) % (str(ROOT), str(BIN))

_BODY = r'''
import clm_librarian_api
import clm_lib.routes_write as rw
rw._bind_api_globals()
state_io = rw._load_qsleep_module("qsleep/state_io.py", "_qn_state_io")
import tempfile
from pathlib import Path
d = Path(tempfile.mkdtemp())
p = d / "s.json"
state_io.atomic_write_json(p, {"a": 1})
with state_io._open_json_reader(p) as f:
    assert json.load(f) == {"a": 1}
assert state_io.read_json(p) == {"a": 1}
print(json.dumps({"ok": True, "recorded": RECORDED}))
'''

_FINDER = r'''
import sys
RECORDED = []
class _Block:
    def find_spec(self, fullname, path=None, target=None):
        if fullname == "clm_lib.runlock" or fullname.startswith("clm_lib.runlock."):
            RECORDED.append(fullname)
            raise ImportError("runlock import blocked by M8 test")
sys.modules.pop("clm_lib.runlock", None)
assert "clm_lib.runlock" not in sys.modules
sys.meta_path.insert(0, _Block())
'''


def test_runlock_never_imported_on_provider_path(tmp_path):
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    env["PYTHONIOENCODING"] = "utf-8"
    proc = subprocess.run(
        [sys.executable, "-c", _PRELUDE + _FINDER + _BODY],
        cwd=str(BIN), env=env, capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, proc.stderr[-2000:]
    out = json.loads(proc.stdout.strip().splitlines()[-1])
    assert out["ok"] is True
    assert out["recorded"] == [], "M8: runlock import attempted: %s" % out["recorded"]
