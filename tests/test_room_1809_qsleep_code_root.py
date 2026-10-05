"""W2b (FIX_TOOLQ_1809): CLAUDE_MEM_HOME is the DATA root, never the CODE root.

In production HOME == the install, which hid the bug: under any other HOME these
modules put HOME on sys.path, imported code from there, and launched the runner,
dedup, embed and QSleep controller from it -- a data-only HOME broke them and a
HOME holding other code ran THAT code. Each test runs against a HOME that holds
no code (or only hostile code) and asserts that code comes from this checkout
while every data path stays on HOME.

No test may spawn a process or reach a live service: the real kill_llama kills
the live :8088 by port, and the runner, dedup and embed scripts write the live
store. Every spawner and model call below is faked or forbidden.
"""
import ast
import typing
import importlib.util
import json
import os
import socket
import sqlite3
import subprocess
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
QBIN = ROOT / "qsleep" / "bin"

# Every install directory whose modules these files could import through HOME.
CODE_DIRS = ("", "bin", "bin/clm_lib", "qsleep", "qsleep/bin", "qsleep/controller", "qsleep/ledger", "q_agent")
# A HOME copy of an install module. Importing it leaves a marker and fails loud, so
# an import that a caller's try/except swallows is still seen.
HOSTILE = (
    "import os\n"
    "with open(os.environ['W2B_MARKERS'], 'a', encoding='utf-8') as _f:\n"
    "    _f.write(__file__ + '\\n')\n"
    "raise ImportError('W2b: code resolved from CLAUDE_MEM_HOME: ' + __file__)\n"
)
CHILD = """
import importlib, json, os, sys
qbin, home, name = sys.argv[1:4]
sys.path.insert(0, qbin)
module = importlib.import_module(name)
root = os.path.normcase(os.path.abspath(home))
entries = [p for p in sys.path if isinstance(p, str)
           and (os.path.normcase(os.path.abspath(p or os.curdir)) + os.sep).startswith(root + os.sep)]
print(json.dumps({"home_entries": entries, "runner": str(getattr(module, "RUNNER", "")),
                  "lease_manager": getattr(sys.modules.get("lease_manager"), "__file__", None),
                  "mm": getattr(getattr(module, "mm", None), "__file__", None)}))
"""
IMPORTED = ("clm_qnight_common", "clm_qnight_resident", "clm_qnight_runner", "clm_qsleep_session",
            "clm_wedge_watchdog", "idle_watcher", "model_sync_watchdog")
SPAWNERS = ("run", "Popen", "call", "check_call", "check_output", "getoutput", "getstatusoutput")


def _exec_module(monkeypatch, name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, module)
    spec.loader.exec_module(module)
    return module


def _fake_module(name, **attrs):
    module = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    return module


def _home_entries(home):
    root = os.path.normcase(os.path.abspath(home))
    return [p for p in sys.path if isinstance(p, str)
            and (os.path.normcase(os.path.abspath(p or os.curdir)) + os.sep).startswith(root + os.sep)]


def _is_install_bin(p):
    target = os.path.normcase(str(ROOT / "bin"))
    return isinstance(p, str) and os.path.normcase(os.path.abspath(p or os.curdir)) == target


def _fake_kill_llama(monkeypatch, kills):
    # mode_manager is pre-seeded, so the import inside the release never shows WHICH bin/ it
    # put on sys.path: start without the install bin/ and let kill_llama record whether it is back.
    monkeypatch.setattr(sys, "path", [p for p in sys.path if not _is_install_bin(p)])
    monkeypatch.setitem(sys.modules, "mode_manager", _fake_module(
        "mode_manager", kill_llama=lambda: kills.append(any(_is_install_bin(p) for p in sys.path))))


def _forbidden(*args, **kwargs):
    raise AssertionError("W2b: a test must not spawn a process or reach a live service: %r" % (args,))


def _fake_subprocess(**recorders):
    fake = types.SimpleNamespace(**{k: getattr(subprocess, k) for k in dir(subprocess) if not k.startswith("_")})
    for name in SPAWNERS:
        setattr(fake, name, recorders.pop(name, _forbidden))
    assert not recorders, recorders
    return fake


def _fake_ka_post(url, *args, **kwargs):
    if url.endswith("/review_ingest"):
        return b'{"ok":true,"result":"review_ingest","ingested":0}'
    if url.endswith("/qjobs/apply_all"):
        return b'{"ok":true,"applied":0,"rejected":0,"failed":0}'
    raise AssertionError("W2b: unexpected HTTP call: %s" % url)


def _selection(groups, pending_total):
    # Same shape as tests/test_qnight_runner_p5_regressions.py::_selection.
    return {"groups": groups, "eligible_groups_total": pending_total, "eligible_raw_total": pending_total * 5,
            "eligible_by_zone": {"Z4": pending_total * 5}, "selected_by_zone": {"Z4": len(groups) * 5},
            "zone_quota_default": 1, "zone_quotas": {"Z4": 1}, "group_size": 5}


@pytest.fixture(scope="module")
def hostile_home(tmp_path_factory):
    home = tmp_path_factory.mktemp("w2b_hostile_home")
    for rel in CODE_DIRS:
        target = home / rel
        target.mkdir(parents=True, exist_ok=True)
        for source in (ROOT / rel).glob("*.py"):
            (target / source.name).write_text(HOSTILE, encoding="utf-8")
    return home


@pytest.fixture
def isolated(monkeypatch):
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(socket, "create_connection", _forbidden)
    before = set(sys.modules)
    yield
    # Drop the install modules a test imported for the first time, so the next test
    # (and the next file) imports them fresh; never touch anything that was loaded.
    root = os.path.normcase(str(ROOT)) + os.sep
    for name in [n for n in sys.modules if n not in before]:
        path = getattr(sys.modules.get(name), "__file__", None)
        if isinstance(path, str) and os.path.normcase(os.path.abspath(path)).startswith(root):
            sys.modules.pop(name, None)


@pytest.mark.parametrize("name", IMPORTED)
def test_import_resolves_code_from_install_not_home(name, hostile_home, tmp_path):
    """Importing the module under a HOME full of hostile copies must neither put HOME
    on sys.path nor import anything from it. A child interpreter, so every
    import-time sys.path insert runs for real and none of it leaks into pytest."""
    markers = tmp_path / "markers.txt"
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("PYTHON")}
    env.update(CLAUDE_MEM_HOME=str(hostile_home), W2B_MARKERS=str(markers), PYTHONDONTWRITEBYTECODE="1")
    proc = subprocess.run(
        [sys.executable, "-s", "-B", "-c", CHILD, str(QBIN), str(hostile_home), name],
        cwd=str(tmp_path), env=env, capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=180)
    imported = markers.read_text(encoding="utf-8").splitlines() if markers.exists() else []
    assert imported == [], imported
    assert proc.returncode == 0, proc.stderr[-2000:]
    report = json.loads(proc.stdout.strip().splitlines()[-1])
    assert report["home_entries"] == [], report
    if name == "clm_qnight_resident":   # its mode_manager import is swallowed too: pin where it resolved
        assert report["runner"] == str(QBIN / "clm_qnight_runner.py")
        assert report["mm"] == str(ROOT / "bin" / "mode_manager.py"), report
    if name == "clm_qnight_common":   # its lease_manager import is swallowed on failure: pin where it resolved
        assert report["lease_manager"] == str(ROOT / "qsleep" / "ledger" / "lease_manager.py"), report


def test_common_release_kills_through_install_mode_manager(monkeypatch, isolated, tmp_path):
    """QNightJob.cleanup(release_after=True) imports mode_manager to release the model.
    It must put the install bin/ on sys.path, never HOME/bin. kill_llama is faked."""
    home = tmp_path / "home"
    (home / "qsleep" / "ledger").mkdir(parents=True)
    kills = []
    _fake_kill_llama(monkeypatch, kills)
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(home))
    common = _exec_module(monkeypatch, "w2b_common", QBIN / "clm_qnight_common.py")
    flag = home / "qsleep" / "ledger" / "w2b.running"
    flag.write_text(json.dumps({"pid": os.getpid(), "owner_token": "w2b"}), encoding="utf-8")
    logs = []
    job = common.QNightJob.__new__(common.QNightJob)
    job.flag, job.job, job.log, job._flag_token = flag, "w2b", logs.append, "w2b"
    job.cleanup(release_after=True)
    assert kills == [True], logs
    assert _home_entries(home) == []


def test_rerank_release_kills_through_install_mode_manager(monkeypatch, isolated, tmp_path):
    """clm_assist_rerank --release-after releases the model through the install bin/,
    never HOME/bin. The model probe, the scorer and kill_llama are all faked."""
    home = tmp_path / "home"
    home.mkdir()
    kills = []

    def flag_pid(path):
        try:
            return json.loads(Path(path).read_text(encoding="utf-8")).get("pid")
        except (OSError, ValueError):
            return None

    monkeypatch.setitem(sys.modules, "clm_qnight_common", _fake_module(
        "clm_qnight_common", _flag_pid=flag_pid, _proc_alive=lambda pid: False,
        _flag_owner=lambda path: (flag_pid(path), {}), _flag_holder_gone=lambda record: True,
        other_job_running=lambda *a, **k: None, qpause_requested=lambda *a, **k: False))
    monkeypatch.setitem(sys.modules, "_qbackend_shim", _fake_module("_qbackend_shim", require_local=_forbidden))
    _fake_kill_llama(monkeypatch, kills)
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(home))
    rerank = _exec_module(monkeypatch, "w2b_rerank", QBIN / "clm_assist_rerank.py")
    monkeypatch.setattr(rerank, "_model_ready", lambda *a, **k: (True, ""))
    db = tmp_path / "librarian.db"
    con = sqlite3.connect(str(db))
    con.execute("CREATE TABLE distilled_points (id INTEGER PRIMARY KEY, subject TEXT, point TEXT, "
                "evidence_snippet TEXT, assist_score REAL, deleted_at TEXT)")
    con.commit()
    con.close()
    monkeypatch.setattr(sys, "argv", ["clm_assist_rerank.py", "--limit", "1", "--db", str(db), "--release-after"])
    rerank.main()
    assert kills == [True]
    assert _home_entries(home) == []


def _load_resident(monkeypatch, home):
    monkeypatch.setitem(sys.modules, "mode_manager", _fake_module("mode_manager", job_running_snapshot=lambda: False))
    monkeypatch.setitem(sys.modules, "clm_qnight_runner", _fake_module("clm_qnight_runner", _run_capture_tree=_forbidden))
    monkeypatch.setitem(sys.modules, "_qbackend_shim", _fake_module("_qbackend_shim", require_local=lambda *a, **k: None))
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(home))
    resident = _exec_module(monkeypatch, "w2b_resident", QBIN / "clm_qnight_resident.py")
    resident.LED.mkdir(parents=True, exist_ok=True)
    return resident


def test_resident_post_dedup_runs_install_dedup(monkeypatch, isolated, tmp_path):
    """The post-distill dedup runs THIS install's clm_qtask_dedup.py, and the resident's
    RUNNER is this install's runner -- never a HOME copy. The dedup process is faked
    to fail, so the live :8082 apply_all is never reached."""
    home = tmp_path / "home"
    resident = _load_resident(monkeypatch, home)
    calls = []

    def run(cmd, **kwargs):
        calls.append((list(cmd), kwargs))
        raise subprocess.CalledProcessError(1, cmd)

    logs = []
    monkeypatch.setattr(resident, "subprocess", _fake_subprocess(run=run))
    monkeypatch.setattr(resident, "_log", logs.append)
    monkeypatch.setitem(sys.modules, "_http_deadline", _fake_module(
        "_http_deadline", read_bounded=_forbidden, urlopen_deadline=_forbidden))
    resident._run_post_dedup()   # None at HEAD, False with the check=True hunk: pin the failure log instead
    assert [c[0][1] for c in calls] == [str(QBIN / "clm_qtask_dedup.py")], logs
    assert calls[0][1]["cwd"] == str(QBIN)
    error_format = _exec_module(
        monkeypatch, "clm_lib.error_format_b13b",
        ROOT / "bin" / "clm_lib" / "error_format.py",
    )
    expected = "post-dedup err: " + error_format.err_type_and_tail(
        subprocess.CalledProcessError(1, calls[0][0]), 80)
    assert logs == [expected]
    assert resident.RUNNER == QBIN / "clm_qnight_runner.py"
    assert _home_entries(home) == []


def _load_runner(monkeypatch, home):
    # No setenv: main() is never driven here, so HOME is patched instead. STATE is fixed
    # to the ledger at import -- patch it with HOME, or a write lands in the live ledger.
    runner = _exec_module(monkeypatch, "w2b_runner", QBIN / "clm_qnight_runner.py")
    monkeypatch.setattr(runner, "HOME", home)
    monkeypatch.setattr(runner, "LEDGER", home / "ledger")
    monkeypatch.setattr(runner, "STATE", home / "ledger" / "qnight_state.json")
    return runner


def test_runner_embed_runs_install_script(monkeypatch, isolated, tmp_path):
    """p5_embed runs THIS install's bin/clm_semantic_embed.py. Under a data-only HOME
    the old HOME/bin lookup answered 'not found' and p5 never embedded. Faked process."""
    runner = _load_runner(monkeypatch, tmp_path / "home")
    calls = []

    def run(cmd, **kwargs):
        calls.append(list(cmd))
        return types.SimpleNamespace(returncode=0, stderr="", stdout=json.dumps(
            {"errors": 0, "pending_total": 0, "remaining": 0, "incomplete": False, "drained": True}))

    monkeypatch.setattr(runner, "subprocess", _fake_subprocess(run=run))
    monkeypatch.setattr(runner, "_semantic_python", lambda *a, **k: "semantic-python")
    result = runner._embed_pending(str(tmp_path / "librarian.db"), budget_sec=600)
    assert [c[1] for c in calls] == [str(ROOT / "bin" / "clm_semantic_embed.py")], result
    assert result["ok"] is True, result


def test_runner_qsleep_kicks_install_controller_on_home_data(monkeypatch, isolated, tmp_path):
    """run_qsleep_loop kicks THIS install's qsleep/controller/kick_qsleep.py, while the
    qsleep root, skills and queue it hands the kick stay on HOME. The kick, the
    librarian API and the interactive hold are all faked."""
    home = tmp_path / "home"
    runner = _load_runner(monkeypatch, home)
    post = _selection([], 4)
    selections = iter([_selection([{"raw_ids": [11, 12, 13, 14, 15], "zone": "Z4"}], 5), post])
    kicks = []

    def run_capture_tree(cmd, timeout, env=None):
        kicks.append(list(cmd))
        return 0, '{"ok": true, "cluster_id": "cluster-1", "approved": 5}', "", None

    monkeypatch.setattr(runner, "subprocess", _fake_subprocess())
    monkeypatch.setattr(runner, "_load_processed_raw_ids", lambda path: set())
    monkeypatch.setattr(runner, "_load_deferred_raw", lambda path: set())
    monkeypatch.setattr(runner, "_select_qsleep_groups", lambda *a, **k: next(selections, post))
    monkeypatch.setattr(runner, "_resolve_distill_env", lambda: ({}, "api", "deepseek-v4-flash"))
    monkeypatch.setattr(runner, "_ka_post", _fake_ka_post)
    monkeypatch.setattr(runner, "qpause_requested", lambda *a, **k: False)
    monkeypatch.setattr(runner, "wait_interactive_hold", lambda *a, **k: None)
    monkeypatch.setattr(runner, "_run_capture_tree", run_capture_tree)
    runner.run_qsleep_loop(max_clusters=1)
    assert [k[1] for k in kicks] == [str(ROOT / "qsleep" / "controller" / "kick_qsleep.py")]
    assert kicks[0][3:6] == [str(home / "qsleep"), str(home / "qsleep" / "skills"), str(home / "qsleep" / "queue")]


def test_idle_watcher_launches_install_runner(monkeypatch, isolated, tmp_path):
    """The idle watcher launches THIS install's QNight runner with cwd = its bin/,
    never HOME/qsleep/bin/clm_qnight_runner.py. Popen is faked."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setitem(sys.modules, "mode_manager", _fake_module("mode_manager"))
    monkeypatch.setitem(sys.modules, "qsleep_core", _fake_module("qsleep_core", get_idle_seconds=lambda *a, **k: 0))
    monkeypatch.setitem(sys.modules, "_qbackend_shim", _fake_module("_qbackend_shim", require_local=lambda *a, **k: None))
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(home))
    watcher = _exec_module(monkeypatch, "w2b_idle_watcher", QBIN / "idle_watcher.py")
    launches = []

    def popen(argv, **kwargs):
        launches.append((list(argv), kwargs.get("cwd")))
        return types.SimpleNamespace(pid=0)

    monkeypatch.setattr(watcher, "subprocess", _fake_subprocess(Popen=popen))
    watcher._launch_qnight()
    assert launches == [([sys.executable, str(QBIN / "clm_qnight_runner.py")], str(QBIN))]
    assert _home_entries(home) == []


def test_precision_job_script_comes_from_code_root(monkeypatch, isolated, tmp_path):
    """p4_precision runs the install's bin/clm_qsleep_precision.py; db and queue stay on HOME."""
    home = tmp_path / "home"
    runner = _load_runner(monkeypatch, home)
    assert runner._precision_job({"CLM_QS_PRECISION": "1"}, home, "py", ROOT) == [
        ("p4_precision", ["py", str(ROOT / "bin" / "clm_qsleep_precision.py"),
                          "--db", str(home / "librarian.db"),
                          "--queue", str(home / "qsleep" / "ledger" / "qs_precision.sqlite"),
                          "--limit", "512"])]


def test_main_passes_the_install_root_to_precision_job():
    """main() takes the qnight singleton lock, which may taskkill a live holder, so it is
    never driven here: its one _precision_job call is pinned by source instead."""
    tree = ast.parse((QBIN / "clm_qnight_runner.py").read_text(encoding="utf-8"))
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
             and isinstance(n.func, ast.Name) and n.func.id == "_precision_job"]
    assert len(calls) == 1
    assert [ast.unparse(a) for a in calls[0].args] == ["os.environ", "HOME", "PY", "Path(__file__).resolve().parents[2]"]

# W5a (FIX_TOOLQ_1809): bin-side CODE-from-HOME sites.  Same concern as W2b above; every
# spawn is faked, sockets are forbidden, no real .bat/.ps1/.cmd ever launches.
#
# The routes_write handlers are AST-extracted (the module body never runs), exactly like
# tests/test_bm25_launch_guard_65.py, with ``_CODE_ROOT`` injected as ROOT and ``HOME`` =
# a tmp data root.  The launch-argument assertions now pin the INSTALL path, never HOME.

RW_SRC = ROOT / "bin" / "clm_lib" / "routes_write.py"
RR_SRC = ROOT / "bin" / "clm_lib" / "routes_read.py"
API_SRC = ROOT / "bin" / "clm_librarian_api.py"
MM_SRC = ROOT / "bin" / "mode_manager.py"
CFG_SRC = ROOT / "bin" / "clm_lib" / "config.py"


def _rw_ns(tmp_path, *names):
    """AST-exec the named routes_write handlers + module globals; HOME=tmp data root,
    _CODE_ROOT=ROOT (the install).  _bind_api_globals / ensure_bin_path / spawn env faked."""
    tree = ast.parse(RW_SRC.read_text(encoding="utf-8-sig"))
    globals_wanted = {"_QSLEEP_MODULES", "_QSLEEP_MODULE_LOCK", "_CODE_ROOT"}
    nodes = [n for n in tree.body
             if (isinstance(n, ast.FunctionDef) and n.name in names)
             or (isinstance(n, (ast.Assign, ast.AnnAssign))
                 and any(isinstance(t, ast.Name) and t.id in globals_wanted
                         for t in (n.targets if isinstance(n, ast.Assign) else [n.target])))]
    ns = {"__file__": str(RW_SRC), "HOME": tmp_path, "Path": Path,
          "Any": __import__("typing").Any, "os": os, "sys": sys, "json": json,
          "threading": __import__("threading"), "DB_PATH": tmp_path / "librarian.db",
          "_bind_api_globals": lambda: None, "ensure_bin_path": lambda: None,
          "_qnight_spawn_env": lambda: ("local", {}, False),
          "_local_model_required_error": lambda _mm: None}
    exec(compile(ast.Module(body=typing.cast("list[ast.stmt]", nodes), type_ignores=[]), str(RW_SRC), "exec"), ns)
    return ns


def _rr_ns(tmp_path, *names):
    """AST-exec the named routes_read functions + the state_io cache globals; HOME=tmp
    data root, Path seeded.  The handlers' other globals are faked."""
    tree = ast.parse(RR_SRC.read_text(encoding="utf-8-sig"))
    globals_wanted = {"_STATE_IO_MOD", "_STATE_IO_LOCK"}
    nodes = [n for n in tree.body
             if (isinstance(n, ast.FunctionDef) and n.name in names)
             or (isinstance(n, (ast.Assign, ast.AnnAssign))
                 and any(isinstance(t, ast.Name) and t.id in globals_wanted
                         for t in (n.targets if isinstance(n, ast.Assign) else [n.target])))]
    ns = {"__file__": str(RR_SRC), "HOME": tmp_path, "Path": Path,
          "Any": __import__("typing").Any, "os": os, "sys": sys, "json": json,
          "threading": __import__("threading")}
    exec(compile(ast.Module(body=typing.cast("list[ast.stmt]", nodes), type_ignores=[]), str(RR_SRC), "exec"), ns)
    return ns


def _api_ns(tmp_path, *names):
    """AST-exec the named clm_librarian_api functions; HOME=tmp, Path/datetime seeded,
    a recording ``subprocess`` stub so the local `import subprocess as _sp` is inert."""
    tree = ast.parse(API_SRC.read_text(encoding="utf-8-sig"))
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    from datetime import datetime, timezone
    ns = {"__file__": str(API_SRC), "HOME": tmp_path, "Path": Path,
          "Any": __import__("typing").Any, "os": os, "sys": sys, "json": json,
          "datetime": datetime, "timezone": timezone, "subprocess": _fake_subprocess()}
    exec(compile(ast.Module(body=typing.cast("list[ast.stmt]", nodes), type_ignores=[]), str(API_SRC), "exec"), ns)
    return ns


def test_qjobs_script_comes_from_install_not_home(monkeypatch, isolated, tmp_path):
    """handle_qjobs_run spawns THIS install's qsleep/bin/clm_qtask_<job>.py with cwd =
    the install qsleep/bin, never HOME.  Popen is faked; admission sees no conflict."""
    home = tmp_path / "home"
    home.mkdir()
    ns = _rw_ns(home, "handle_qjobs_run")
    monkeypatch.setitem(sys.modules, "mode_manager", _fake_module("mode_manager", job_running=lambda: False))
    ns["_writer_launch_conflict"] = lambda *a, **k: None
    calls = []

    def popen(argv, **kwargs):
        calls.append((list(argv), kwargs))
        return types.SimpleNamespace(pid=0)

    monkeypatch.setattr(subprocess, "Popen", popen)
    out = ns["handle_qjobs_run"]({"job": "metadata"})
    assert out == {"ok": True, "result": "qjobs_run", "job": "metadata", "started": True}
    assert [c[0] for c in calls] == [[sys.executable, str(ROOT / "qsleep" / "bin" / "clm_qtask_metadata.py")]]
    assert calls[0][1]["cwd"] == str(ROOT / "qsleep" / "bin")


def test_qnight_runner_script_comes_from_install_not_home(monkeypatch, isolated, tmp_path):
    """handle_qjobs_run_qnight spawns THIS install's clm_qnight_runner.py, never HOME."""
    home = tmp_path / "home"
    home.mkdir()
    ns = _rw_ns(home, "handle_qjobs_run_qnight")
    ns["_clear_qnight_pause"] = lambda: False
    calls = []

    def popen(argv, **kwargs):
        calls.append((list(argv), kwargs))
        return types.SimpleNamespace(pid=0)

    monkeypatch.setattr(subprocess, "Popen", popen)
    out = ns["handle_qjobs_run_qnight"]({})
    assert out["started"] is True and out["result"] == "qnight"
    assert [c[0] for c in calls] == [[sys.executable, str(ROOT / "qsleep" / "bin" / "clm_qnight_runner.py")]]
    assert calls[0][1]["cwd"] == str(ROOT / "qsleep" / "bin")


def test_bm25_scorer_comes_from_install_not_home(monkeypatch, isolated, tmp_path):
    """handle_ops_bm25 spawns THIS install's clm_assist_rerank.py, never HOME."""
    home = tmp_path / "home"
    home.mkdir()
    ns = _rw_ns(home, "handle_ops_bm25")
    ns["_writer_launch_conflict"] = lambda *a, **k: None
    calls = []

    def popen(argv, **kwargs):
        calls.append((list(argv), kwargs))
        return types.SimpleNamespace(pid=0)

    monkeypatch.setattr(subprocess, "Popen", popen)
    out = ns["handle_ops_bm25"]({"limit": 5})
    assert out["started"] is True and out["result"] == "bm25"
    assert [c[0] for c in calls] == [[sys.executable, str(ROOT / "qsleep" / "bin" / "clm_assist_rerank.py"),
                                      "--limit", "5", "--db", str(home / "librarian.db")]]
    assert calls[0][1]["cwd"] == str(ROOT / "qsleep" / "bin")


def test_state_io_loads_from_install_not_home(monkeypatch, isolated, tmp_path):
    """routes_read._load_state_io resolves qsleep/state_io.py from the install, never HOME.
    Under a data-only HOME the HOME path has no state_io.py, so a HOME lookup raises
    FileNotFoundError while the install path loads the real module."""
    home = tmp_path / "home"
    home.mkdir()   # data-only: NO qsleep/state_io.py under HOME
    ns = _rr_ns(home, "_load_state_io")
    mod = ns["_load_state_io"]()
    assert Path(mod.__file__).resolve() == (ROOT / "qsleep" / "state_io.py").resolve()


def test_ops_bat_comes_from_install_not_home(monkeypatch, isolated, tmp_path):
    """_run_ops_bat anchors THIS install's qsleep/<name>.bat (cwd = install qsleep), never
    HOME; the ops_bat.log stays on HOME.  The cmd /c spawn is faked: a fresh ``subprocess``
    stub module (Popen = recorder) is registered in sys.modules for the call, so the
    handler's local ``import subprocess as _sp`` binds the FAKE (never the real,
    guard-wrapped module) -- the bat spawn is recorded, never launched, never seen by the
    w5a bat-guard.  On a tree where the bat exists the launch path is asserted; on one
    where it does not, the NOT_FOUND path still pins the install anchor."""
    import subprocess as _real_sp
    home = tmp_path / "home"
    (home / "qsleep" / "ledger").mkdir(parents=True)
    ns = _api_ns(home, "_run_ops_bat")
    calls = []
    install_bat = str(ROOT / "qsleep" / "QSleep.bat")
    home_bat = str(home / "qsleep" / "QSleep.bat")

    def popen(argv, **kwargs):
        calls.append((list(argv), kwargs))
        return types.SimpleNamespace(pid=0)

    fake = types.ModuleType("subprocess")
    setattr(fake, "Popen", popen)
    setattr(fake, "CREATE_NO_WINDOW", getattr(_real_sp, "CREATE_NO_WINDOW", 0))
    monkeypatch.setitem(sys.modules, "subprocess", fake)
    out = ns["_run_ops_bat"]("QSleep.bat")
    if "launched" in out:
        # Spawn stub reached: the launch argument IS the install bat, cwd is the install qsleep.
        assert out["launched"] == "QSleep.bat"
        assert calls[0][0] == ["cmd", "/c", install_bat]
        assert calls[0][1]["cwd"] == str(ROOT / "qsleep")
        assert out["log"] == str(home / "qsleep" / "ledger" / "ops_bat.log")
        return
    # Bat absent from this tree: NOT_FOUND names the install bat path, never the HOME bat.
    assert out["error_name"] == "NOT_FOUND"
    err_ns = out["error"].replace("\\", "")
    assert install_bat.replace("\\", "") in err_ns
    assert home_bat.replace("\\", "") not in err_ns


def test_mode_manager_start_bat_comes_from_install_not_home(monkeypatch, isolated, tmp_path):
    """mode_manager START_BAT is the install qsleep/bin/start_llama.bat, never HOME."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(home))
    mm = _exec_module(monkeypatch, "w5a_mode_manager", MM_SRC)
    assert mm.START_BAT == ROOT / "qsleep" / "bin" / "start_llama.bat"
    assert mm.LEDGER == home / "qsleep" / "ledger"


def test_bin_path_is_the_install_bin_not_home(monkeypatch, isolated, tmp_path):
    """config.BIN_PATH (inserted by ensure_bin_path) is the install bin/, never HOME/bin."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(home))
    cfg = _exec_module(monkeypatch, "w5a_config", CFG_SRC)
    assert cfg.BIN_PATH == str(ROOT / "bin")
    assert cfg.SOURCE_BIN_PATH == str(ROOT / "bin")


# W8: evaluate only the HOME assignment; importing a writer could touch live data.
_W8_HOME_ASSIGNMENTS = [
    ("bin/clm_lib/interactive_hold.py", "HOME"),
    ("bin/clm_llm_backfill.py", "HOME"),
    ("qsleep/bin/clm_assist_rerank.py", "HOME"),
    ("qsleep/bin/clm_qnight_common.py", "HOME"),
    ("qsleep/bin/clm_qnight_resident.py", "HOME"),
    ("qsleep/bin/clm_qsleep_session.py", "HOME"),
    ("qsleep/bin/clm_wedge_watchdog.py", "HOME"),
    ("qsleep/bin/compact_failed_groups.py", "HOME"),
    ("bin/clm_distill_rag_coverage.py", "DEFAULT_DB"),
    ("bin/clm_gemma_audit.py", "HOME"),
    ("bin/clm_gemma_cluster_candidate.py", "HOME"),
    ("bin/clm_gemma_influence_score.py", "HOME"),
    ("bin/clm_gemma_quality_digest.py", "HOME"),
    ("bin/clm_gemma_score_import.py", "HOME"),
    ("bin/clm_golden_recall.py", "DEFAULT_DB"),
    ("bin/clm_guardrail_candidate_loop.py", "HOME"),
    ("bin/clm_guardrail_pipeline_e2e.py", "HOME"),
    ("bin/clm_guardrail_recommendation.py", "HOME"),
    ("bin/clm_guardrail_report.py", "HOME"),
    ("bin/clm_guardrail_review_packet.py", "HOME"),
    ("bin/clm_lib/config.py", "HOME"),
    ("bin/clm_librarian_capture.py", "DEFAULT_DB"),
    ("bin/clm_librarian_distill.py", "DEFAULT_DB"),
    ("bin/clm_librarian_vector.py", "DEFAULT_DB"),
    ("bin/clm_machine_cluster_report.py", "HOME"),
    ("bin/clm_qwen_phase0_backup.py", "HOME"),
    ("bin/clm_semantic_embed.py", "DEFAULT_DB"),
    ("bin/clm_toolq_schema_inventory.py", "HOME"),
    ("bin/mode_manager.py", "HOME"),
    ("qsleep/bin/idle_watcher.py", "HOME"),
    ("bin/clm_d2_reindex_backfill.py", "DEFAULT_DB"),
    ("bin/clm_d3_dedup_meta.py", "DEFAULT_DB"),
    ("bin/clm_fts_integrity_verify.py", "DEFAULT_DB"),
    ("bin/clm_rag_chunks_reconcile.py", "DEFAULT_DB"),
]


@pytest.mark.parametrize("rel, variable", _W8_HOME_ASSIGNMENTS, ids=[p[0] for p in _W8_HOME_ASSIGNMENTS])
@pytest.mark.parametrize("env", [{}, {"CLAUDE_MEM_HOME": ""}, {"CLAUDE_MEM_HOME": r"X:\data"}],
                         ids=["unset", "empty", "explicit"])
def test_home_fallback_is_the_install_root(rel, variable, env):
    path = ROOT / rel
    tree = ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path))
    statements: list[ast.stmt] = [
        node for node in tree.body
        if isinstance(node, (ast.Assign, ast.AnnAssign))
        and any(isinstance(target, ast.Name) and target.id == variable
                for target in (node.targets if isinstance(node, ast.Assign) else [node.target]))
    ]
    assert len(statements) == 1, (rel, variable)
    namespace = {
        "os": types.SimpleNamespace(environ=env, path=os.path),
        "Path": Path, "__file__": str(path),
    }
    exec(compile(ast.Module(body=statements, type_ignores=[]), str(path), "exec"), namespace)
    expected = Path(env["CLAUDE_MEM_HOME"]) if env.get("CLAUDE_MEM_HOME") else ROOT
    if variable == "DEFAULT_DB":
        expected = expected / "librarian.db"
    if rel == "bin/clm_llm_backfill.py":
        expected = str(expected)
    assert namespace[variable] == expected, (rel, env, namespace[variable])


def test_tracked_home_assignments_do_not_restore_legacy_roots():
    if not (ROOT / ".git").exists():
        pytest.skip("needs a git checkout of ToolQ")
    result = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", "-z", "--", "bin/", "qsleep/"],
        capture_output=True, text=True, encoding="utf-8", errors="strict", timeout=60,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    assert result.returncode == 0, result.stderr
    files = [
        rel for rel in result.stdout.split("\0")
        if rel.endswith(".py") and "__pycache__" not in Path(rel).parts
        and not Path(rel).name.startswith("test_") and not Path(rel).name.endswith("_test.py")
    ]
    assert files, "git ls-files returned no production Python files"
    violations = []
    for rel in files:
        try:
            source = (ROOT / rel).read_text(encoding="utf-8-sig")
            tree = ast.parse(source, filename=rel)
        except (OSError, UnicodeError, SyntaxError) as exc:
            pytest.fail("%s: cannot parse tracked Python: %s" % (rel, exc))
            raise  # pragma: no cover - pytest.fail is NoReturn; satisfies pyright
        lines = source.splitlines()
        for node in ast.walk(tree):
            if not isinstance(node, (ast.Assign, ast.AnnAssign)):
                continue
            reads_home = any(
                isinstance(call, ast.Call)
                and isinstance(call.func, ast.Attribute) and call.func.attr == "get"
                and isinstance(call.func.value, ast.Attribute) and call.func.value.attr == "environ"
                and isinstance(call.func.value.value, ast.Name) and call.func.value.value.id == "os"
                and call.args and isinstance(call.args[0], ast.Constant)
                and call.args[0].value == "CLAUDE_MEM_HOME"
                for call in ast.walk(node)
            )
            if reads_home:
                # Slicing pre-split lines is linear; get_source_segment rescans the whole file.
                segment = "\n".join(lines[node.lineno - 1:node.end_lineno])
                if ".claude-mem" in segment or "21. ToolQ" in segment:
                    violations.append("%s:%d: %s" % (rel, node.lineno, segment.strip()))
    assert not violations, "\n".join(violations)


# W5c: execute path declarations only; these modules can launch real pipelines.
def _w5c_path_namespace(rel, env):
    names = {
        "_HERE", "HOME", "BIN", "DEFAULT_DB", "DEFAULT_WORK",
        "DEFAULT_PHASE5A", "DEFAULT_PHASE5B", "ORCH", "PHASE5A", "PHASE5B", "DB",
    }
    path = ROOT / rel
    tree = ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path))
    statements = []
    for index, node in enumerate(tree.body):
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(target, ast.Name) and target.id in names for target in targets):
                statements.append(node)
                if rel == "bin/clm_cd_maintenance.py" and any(
                    isinstance(target, ast.Name) and target.id == "BIN" for target in targets
                ):
                    path_guard = tree.body[index + 1]
                    assert isinstance(path_guard, ast.If), "BIN must precede the sys.path guard"
                    statements.append(path_guard)
    namespace = {
        "os": types.SimpleNamespace(environ=env, path=os.path),
        "Path": Path, "sys": types.SimpleNamespace(path=[]), "__file__": str(path),
    }
    exec(compile(ast.Module(body=statements, type_ignores=[]), str(path), "exec"), namespace)
    return namespace


@pytest.mark.parametrize("rel", [
    "bin/clm_cd_maintenance.py",
    "bin/clm_guardrail_pipeline_e2e.py",
    "bin/clm_guardrail_pipeline_e2e_test.py",
])
def test_bin_scripts_keep_code_at_install_and_data_at_home(rel):
    data_home = Path(r"X:\data")
    namespace = _w5c_path_namespace(rel, {"CLAUDE_MEM_HOME": str(data_home)})
    code_bin = ROOT / "bin"
    assert namespace["BIN"] == code_bin
    assert namespace["HOME"] == data_home
    if rel == "bin/clm_cd_maintenance.py":
        assert namespace["sys"].path == [str(code_bin)]
    elif rel == "bin/clm_guardrail_pipeline_e2e.py":
        assert namespace["DEFAULT_PHASE5A"] == code_bin / "clm_guardrail_review_packet.py"
        assert namespace["DEFAULT_PHASE5B"] == code_bin / "clm_guardrail_recommendation.py"
        assert namespace["DEFAULT_DB"] == data_home / "librarian.db"
        assert namespace["DEFAULT_WORK"] == data_home / "staging" / "gemma-guardrail-pipeline"
    else:
        assert namespace["ORCH"] == code_bin / "clm_guardrail_pipeline_e2e.py"
        assert namespace["PHASE5A"] == code_bin / "clm_guardrail_review_packet.py"
        assert namespace["PHASE5B"] == code_bin / "clm_guardrail_recommendation.py"
        assert namespace["DB"] == data_home / "librarian.db"


def test_e2e_script_without_home_uses_install_root():
    namespace = _w5c_path_namespace("bin/clm_guardrail_pipeline_e2e_test.py", {})
    assert namespace["HOME"] == ROOT
    assert namespace["ORCH"] == ROOT / "bin" / "clm_guardrail_pipeline_e2e.py"


# W5b: static contracts only; running these launchers would touch live services.
_W5B = [
    [
        "bin/clm_cd_maintenance_runner.ps1",
        "$MemHome",
        "Split-Path -Parent $PSScriptRoot",
        [
            "\"bin\\clm_cd_maintenance.py\"",
            "$psi.WorkingDirectory"
        ],
        [
            "$LogDir = Join-Path",
            "$env:CLAUDE_MEM_HOME = "
        ]
    ],
    [
        "bin/clm_guardrail_pipeline_e2e_runner.ps1",
        "$ClaudeMemHome",
        "Split-Path -Parent $PSScriptRoot",
        [
            "\"bin\\clm_guardrail_pipeline_e2e.py\""
        ],
        []
    ],
    [
        "bin/clm_librarian_api_runner.ps1",
        "$ClaudeMemHome",
        "Split-Path -Parent $PSScriptRoot",
        [
            "\"bin\\clm_librarian_api.py\"",
            "$sourceRoot =",
            "-WorkingDirectory (Join-Path"
        ],
        [
            "$LogDir = Join-Path",
            "$env:CLAUDE_MEM_HOME = "
        ]
    ],
    [
        "bin/clm_librarian_capture_runner.ps1",
        "$ClaudeMemHome",
        "Split-Path -Parent $PSScriptRoot",
        [
            "\"bin\\clm_librarian_capture.py\""
        ],
        [
            "$LogDir = Join-Path",
            "$env:CLAUDE_MEM_HOME = "
        ]
    ],
    [
        "bin/clm_librarian_distill_runner.ps1",
        "$ClaudeMemHome",
        "Split-Path -Parent $PSScriptRoot",
        [
            "\"bin\\clm_librarian_distill.py\"",
            "\"bin\\clm_librarian_vector.py\""
        ],
        [
            "$LogDir = Join-Path",
            "$env:CLAUDE_MEM_HOME = "
        ]
    ],
    [
        "bin/clm_model_sync_watchdog_runner.ps1",
        "$ClaudeMemHome",
        "Split-Path -Parent $PSScriptRoot",
        [
            "\"qsleep\\bin\\model_sync_watchdog.py\""
        ],
        [
            "$env:CLAUDE_MEM_HOME = "
        ]
    ],
    [
        "bin/clm_service_supervisor.ps1",
        "$MemHome",
        "Split-Path -Parent $PSScriptRoot",
        [
            "\"bin\\clm_librarian_api_runner.ps1\"",
            "\"qsleep\\bin\\start_bge_m3.bat\"",
            "\"qsleep\\bin\\start_bge_reranker.bat\"",
            "\"qsleep/bin/start_bge_m3_sparse.bat\"",
            "\"qsleep/bin/check_llama_capped.ps1\"",
            "$launcher = Join-Path"
        ],
        [
            "$LogDir  = Join-Path",
            "$RestartStateDir = Join-Path"
        ]
    ],
    [
        "bin/ModelSyncWatchdog_install_task.ps1",
        "$ClaudeMemHome",
        "Split-Path -Parent $PSScriptRoot",
        [
            "$BinDir = Join-Path"
        ],
        []
    ],
    [
        "bin/Q_capture_install_tasks.ps1",
        "$ClaudeMemHome",
        "Split-Path -Parent $PSScriptRoot",
        [
            "$BinDir = Join-Path"
        ],
        [
            "\"logs\\scheduler-action-backups\""
        ]
    ],
    [
        "bin/Q_Resident_install_task.ps1",
        "$home2",
        "Split-Path -Parent $PSScriptRoot",
        [
            "'bin\\clm_run_hidden.vbs'",
            "'qsleep\\bin\\QnightResidentRunner.ps1'",
            "$workingDirectory = Join-Path $InstallRoot"
        ],
        []
    ],
    [
        "bin/Q_S_install_task.ps1",
        "$home2",
        "Split-Path -Parent $PSScriptRoot",
        [
            "'bin\\Q_S_task_action.ps1'",
            "'bin\\clm_librarian_api_runner.ps1'",
            "-WorkingDirectory (Join-Path"
        ],
        []
    ],
    [
        "bin/Q_S_task_action.ps1",
        "$Home2",
        "Split-Path -Parent $PSScriptRoot",
        [
            "'bin\\clm_librarian_api_runner.ps1'"
        ],
        [
            "$LogDir = Join-Path",
            "q_s_stop_once.flag"
        ]
    ],
    [
        "bin/ToolQStartupRunner.ps1",
        "$MemHome",
        "Split-Path -Parent $PSScriptRoot",
        [
            "\"toolq_startup.bat\""
        ],
        [
            "$LogDir = Join-Path",
            "$env:CLAUDE_MEM_HOME = "
        ]
    ],
    [
        "qsleep/bin/IdleWatcherRunner.ps1",
        "$MemHome",
        "Split-Path -Parent (Split-Path -Parent $PSScriptRoot)",
        [
            "\"qsleep\\bin\\idle_watcher.py\""
        ],
        [
            "$env:CLAUDE_MEM_HOME = "
        ]
    ],
    [
        "qsleep/bin/QnightResidentRunner.ps1",
        "$MemHome",
        "Split-Path -Parent (Split-Path -Parent $PSScriptRoot)",
        [
            "\"qsleep\\bin\\clm_qnight_resident.py\"",
            "\"bin\\clm_service_supervisor.ps1\""
        ],
        [
            "$env:CLAUDE_MEM_HOME = "
        ]
    ]
]

# This pair belongs to another room's uncommitted logon-supervisor hunk.
# When it lands, move that CODE line to $InstallRoot and remove this exemption.
_W5B_PENDING_FOREIGN = {("bin/ToolQStartupRunner.ps1", "clm_service_supervisor.ps1")}


def _w5b_lines(rel):
    return [
        line for line in (ROOT / rel).read_text(encoding="utf-8-sig").replace("\r", "").splitlines()
        if not line.lstrip().startswith("#")
    ]


def _w5b_select(lines, marker):
    selected = [
        (index, line) for index, line in enumerate(lines)
        if marker in line and (
            marker.startswith("$") or "Join-Path" in line or "GetFullPath(" in line
        )
    ]
    assert len(selected) == 1, (marker, selected)
    return selected[0]


@pytest.mark.parametrize("rel, home, expression, code, data", _W5B, ids=[row[0] for row in _W5B])
def test_w5b_code_lines_read_install_root(rel, home, expression, code, data):
    lines = _w5b_lines(rel)
    declarations = [
        (index, line.strip()) for index, line in enumerate(lines)
        if line.strip().startswith("$InstallRoot =")
    ]
    assert len(declarations) == 1, (rel, declarations)
    install_index, declaration = declarations[0]
    assert declaration == "$InstallRoot = " + expression
    for marker in code:
        index, line = _w5b_select(lines, marker)
        assert install_index < index, (rel, marker)
        assert "$InstallRoot" in line, (rel, line)
        assert "Join-Path " + home not in line, (rel, line)
    for marker in data:
        _, line = _w5b_select(lines, marker)
        assert home in line and "$InstallRoot" not in line, (rel, line)


def test_w5b_startup_runner_fallback_is_the_install():
    rel = "bin/ToolQStartupRunner.ps1"
    lines = _w5b_lines(rel)
    expected = "$MemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }"
    assert sum(line == expected for line in lines) == 1
    assert (rel, "clm_service_supervisor.ps1") in _W5B_PENDING_FOREIGN
    # The logon supervisor tick is another room's uncommitted hunk: present in the WT,
    # absent at HEAD. While it is pending its line must still read $MemHome.
    hits = [line for line in lines if r'"bin\clm_service_supervisor.ps1"' in line and "Join-Path" in line]
    assert len(hits) <= 1, hits
    if hits:
        assert "Join-Path $MemHome" in hits[0] and "$InstallRoot" not in hits[0]


def test_w5b_api_health_gate_compares_the_install():
    _, line = _w5b_select(_w5b_lines("bin/clm_librarian_api_runner.ps1"), "$sourceRoot =")
    assert "GetFullPath($InstallRoot)" in line


@pytest.mark.parametrize("rel, home, expression, code, data", _W5B, ids=[row[0] for row in _W5B])
def test_w5b_no_code_line_left_on_home(rel, home, expression, code, data):
    import re

    code_pattern = re.compile(r"""\.(py|ps1|bat|vbs)\b|["'](bin|qsleep\\bin)["']|\$spec\.launcher""")
    violations = []
    for line in _w5b_lines(rel):
        reads_home = "Join-Path " + home in line or "GetFullPath(" + home + ")" in line
        if not reads_home or not code_pattern.search(line):
            continue
        if any(file == rel and fragment in line for file, fragment in _W5B_PENDING_FOREIGN):
            continue
        violations.append(line)
    assert not violations, (rel, violations)


# W5e: execute only path declarations and inspect launcher text, never the scripts.


def _w5e_lines(rel):
    text = (ROOT / rel).read_text(encoding="utf-8-sig", errors="replace").replace("\r", "")
    return [
        line for line in text.splitlines()
        if not (line.strip().startswith(("#", "::")) or line.strip().upper().startswith("REM"))
    ]


def test_w5e_stress_test_runs_scripts_from_the_install():
    import io

    path = ROOT / "bin" / "clm_toolq_stress_test.py"
    nodes = ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path)).body
    starts = [
        index for index, node in enumerate(nodes)
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "_env_home" for target in node.targets)
    ]
    ends = [
        index for index, node in enumerate(nodes)
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "INVENTORY_SCRIPT" for target in node.targets)
    ]
    assert len(starts) == len(ends) == 1 and starts[0] < ends[0]
    declarations = ast.Module(body=nodes[starts[0]:ends[0] + 1], type_ignores=[])
    for env in ({"CLAUDE_MEM_HOME": r"X:\data"}, {}):
        namespace = {
            "os": types.SimpleNamespace(environ=env),
            "Path": Path, "sys": types.SimpleNamespace(stderr=io.StringIO()),
            "__file__": str(path),
        }
        exec(compile(declarations, str(path), "exec"), namespace)
        data_home = Path(env["CLAUDE_MEM_HOME"]) if env else ROOT
        assert namespace["BIN"] == ROOT / "bin"
        assert namespace["REPORT_SCRIPT"] == ROOT / "bin" / "clm_guardrail_report.py"
        assert namespace["INVENTORY_SCRIPT"] == ROOT / "bin" / "clm_toolq_schema_inventory.py"
        assert namespace["HOME"] == data_home
        assert namespace["DEFAULT_OUT"] == data_home / "staging" / "toolq-shadow" / "stress"


def test_w5e_folder_watcher_db_follows_home():
    lines = _w5e_lines("bin/clm_folder_watcher_runner.ps1")
    home_line = "$MemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $BIN }"
    db_line = '$DB = Join-Path $MemHome "librarian.db"'
    assert lines.count(home_line) == 1
    assert lines.count(db_line) == 1
    bin_indices = [index for index, line in enumerate(lines) if line.startswith("$BIN = ")]
    assert len(bin_indices) == 1
    assert bin_indices[0] < lines.index(home_line) < lines.index(db_line)
    assert not any("21. ToolQ" in line for line in lines)


def test_w5e_cron_kick_default_is_the_install():
    lines = _w5e_lines("qsleep/bin/install_cron.ps1")
    expected = r'  [string]$KickScript = (Join-Path (Split-Path -Parent $PSScriptRoot) "controller\kick_qsleep.py"),'
    assert lines.count(expected) == 1
    assert not any("21. ToolQ" in line for line in lines)


def test_w5e_no_literal_install_path_in_scripts():
    if not (ROOT / ".git").exists():
        pytest.skip("needs a git checkout of ToolQ")
    result = subprocess.run(
        ["git", "ls-files", "-z", "--", "*.ps1", "*.bat", "*.cmd", "*.vbs"],
        cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0), timeout=60,
    )
    assert result.returncode == 0, result.stderr
    files = [
        rel for rel in result.stdout.split("\0")
        if rel and not rel.startswith("research/")
    ]
    assert files, "git ls-files returned no tracked scripts"
    violations = [
        f"{rel}: {line.strip()}"
        for rel in files for line in _w5e_lines(rel) if "21. ToolQ" in line
    ]
    assert not violations, "\n".join(violations)


# B12: scheduled runners must exit with their child's code so clm_run_hidden.vbs
# /wait can surface a failed cycle as the task's LastTaskResult.


def _b12_lines(rel):
    return [
        line for line in (ROOT / rel).read_text(encoding="utf-8-sig").replace("\r", "").splitlines()
        if not line.lstrip().startswith("#")
    ]


def test_b12_cd_maintenance_runner_exits_child_code():
    lines = _b12_lines("bin/clm_cd_maintenance_runner.ps1")
    assert sum("$code = $proc.ExitCode" in line for line in lines) == 1
    assert sum(line.strip() == "$code = 1" for line in lines) == 1
    # The exit must come AFTER the try/catch so a FATAL launch still reports 1.
    exit_lines = [line.strip() for line in lines if line.strip() == "exit $code"]
    assert exit_lines == ["exit $code"]
    assert lines[-1].strip() == "exit $code"


def test_b12_folder_watcher_runner_exits_child_code():
    lines = _b12_lines("bin/clm_folder_watcher_runner.ps1")
    assert sum("$code = $LASTEXITCODE" in line for line in lines) == 1
    assert sum(line.strip() == "$code = 1" for line in lines) == 1
    assert lines[-1].strip() == "exit $code"

def test_b14_resident_installer_printonly_hidden_action():
    """The installer must preserve the hidden, fire-and-forget resident action."""
    installer = ROOT / "bin" / "Q_Resident_install_task.ps1"
    source = installer.read_text(encoding="utf-8-sig")
    # Fail before launching the script unless -PrintOnly exits before every
    # scheduler write. This test may itself run from an elevated process.
    print_at = source.index("if ($PrintOnly)")
    exit_at = source.index("exit 0", print_at)
    live_calls = [
        source.index("$existing = Get-ScheduledTask"),
        source.index("Unregister-ScheduledTask -TaskName"),
        source.index("Register-ScheduledTask -TaskName"),
    ]
    assert exit_at < min(live_calls)
    env = dict(os.environ)
    env.pop("CLAUDE_MEM_HOME", None)
    proc = subprocess.run(
        ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass",
         "-File", str(installer), "-PrintOnly", "-NoPause"],
        cwd=ROOT, env=env, text=True, capture_output=True, timeout=60,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    info = json.loads(proc.stdout)
    assert info["task_name"] == "ToolQ_QnightResident"
    assert info["execute"].lower() == "wscript.exe"
    assert info["arguments"] == (
        f'"{ROOT / "bin" / "clm_run_hidden.vbs"}" '
        f'"{QBIN / "QnightResidentRunner.ps1"}"'
    )
    assert "/wait" not in info["arguments"].lower()
    assert Path(info["working_directory"]) == QBIN
