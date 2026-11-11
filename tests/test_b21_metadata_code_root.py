"""B21(2): the metadata bootstrap resolves code from install, data from HOME."""
from __future__ import annotations
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("home_kind", ["empty", "different", "hostile"])
def test_b21_metadata_code_root_survives_data_home(tmp_path, home_kind):
    install = tmp_path / "install"
    qbin = install / "qsleep/bin"
    bbin = install / "bin"
    qbin.mkdir(parents=True)
    bbin.mkdir()
    source = ROOT / "qsleep/bin/clm_qtask_metadata.py"
    target = qbin / source.name
    target.write_bytes(source.read_bytes())
    # Each fixture dependency requires an install-only bin module. A missing
    # bin bootstrap or HOME/bin precedence must fail before metadata is loaded.
    (bbin / "_b21_code_origin.py").write_text("MARKER = 'installed-code'\n")
    (qbin / "_qbackend_shim.py").write_text(
        "from _b21_code_origin import MARKER\ndef require_local(*a, **k): pass\nclass CloudNotAllowedForPipeline(Exception): pass\n")
    (qbin / "clm_qnight_common.py").write_text(
        "import os\nfrom pathlib import Path\n"
        "from _b21_code_origin import MARKER\n"
        "DEFAULT_DB = Path(os.environ.get('CLAUDE_MEM_HOME') or Path(__file__).resolve().parents[2]) / 'librarian.db'\n"
        "DEFAULT_URL = 'http://127.0.0.1:8088'\n"
        "class QNightJob: pass\nclass QNightYielded(Exception): pass\n"
        "def other_job_running(*a, **k): pass\ndef qpause_requested(): return False\n")
    (qbin / "_qnight_budget.py").write_text(
        "def call_budget(*a, **k): pass\ndef stopped_by_cap(*a, **k): pass\n")
    home = tmp_path / "data"
    home.mkdir()
    if home_kind == "hostile":
        poison = home / "bin"
        poison.mkdir()
        (poison / "_b21_code_origin.py").write_text("raise AssertionError('DATA_PATH_EXECUTED')\n")
    env = dict(os.environ)
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__",
                "PYVENV_LAUNCHER", "__PYVENV_LAUNCHER"):
        env.pop(key, None)
    env.update(CLAUDE_MEM_HOME="" if home_kind == "empty" else str(home),
               PYTHONDONTWRITEBYTECODE="1")
    probe = (
        "import importlib.util,json,sys;from pathlib import Path;"
        "p=Path(sys.argv[1]);s=importlib.util.spec_from_file_location('metadata_probe',p);"
        "m=importlib.util.module_from_spec(s);s.loader.exec_module(m);"
        "import _b21_code_origin as o;"
        "print(json.dumps({'home':str(m.HOME),'db':str(m.DEFAULT_DB),"
        "'origin':str(Path(o.__file__).resolve()),'path':sys.path}))"
    )
    child = subprocess.run([sys.executable, "-I", "-B", "-c", probe, str(target)],
                           env=env, cwd=tmp_path, capture_output=True, text=True, timeout=20)
    assert child.returncode == 0, child.stdout + child.stderr
    got = json.loads(child.stdout.strip().splitlines()[-1])
    wanted = install if home_kind == "empty" else home
    assert Path(got["home"]) == wanted
    assert Path(got["db"]) == wanted / "librarian.db"
    assert Path(got["origin"]) == bbin / "_b21_code_origin.py"
    assert str(home / "bin") not in got["path"]
