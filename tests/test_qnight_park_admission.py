"""A QNight lock must never become visible without recoverable, same-owner evidence."""
import ast
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from clm_lib import qnight_accounting as qa, qnight_control, qnight_launch, qnight_lock, runlock

ROOT = Path(__file__).resolve().parents[1]


def test_api_mints_a_fresh_pass_identity_separate_from_ack(tmp_path, monkeypatch):
    calls = []

    def spawn(home, root, command, args, env):
        calls.append(env)
        return type("Exited", (), {"poll": lambda self: 3})()

    monkeypatch.setattr(qnight_control, "_spawn", spawn)
    for _ in range(2):
        qnight_control.launch_runner(tmp_path, ROOT, {"QNIGHT_PASS_TOKEN": "a" * 32})
    tokens = {env["QNIGHT_PASS_TOKEN"] for env in calls}
    assert len(tokens) == 2 and "a" * 32 not in tokens
    for env in calls:
        assert qnight_launch.TOKEN.fullmatch(env["QNIGHT_PASS_TOKEN"])
        assert env["CLM_QNIGHT_LAUNCH_TOKEN"] != env["QNIGHT_PASS_TOKEN"]
        assert env["QNIGHT_PASS_SOURCE"] == "api"
        assert env["QNIGHT_PASS_ID"].endswith(env["QNIGHT_PASS_TOKEN"][:8])


@pytest.mark.parametrize("token", ["", "a"*31, "a"*33, "A"*32, "z"*32])
def test_invalid_cli_admission_never_publishes_lock(tmp_path, monkeypatch, token):
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    with pytest.raises(ValueError, match="QNIGHT_PASS_TOKEN_INVALID"):
        runlock.acquire_singleton_lock("qnight", prepare_owner=lambda:
            qnight_launch.reserve_pass({"QNIGHT_PASS_TOKEN": token}, tmp_path / "qsleep/ledger"))
    assert not list(tmp_path.rglob("*.lock"))
    assert not list(tmp_path.rglob("*.json"))


@pytest.mark.parametrize("cut", ["checkpoint", "published", "corrupt", "corrupt_valid"])
def test_killed_opener_cannot_leave_unclassified_park(tmp_path, monkeypatch, cut):
    ledger = tmp_path / "qsleep/ledger"
    program = """
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from clm_lib import qnight_launch as launch, runlock
root = Path(sys.argv[2])
env = launch.mint_pass({}, 'api')
def prepare():
    epoch = launch.reserve_pass(env, root/'qsleep/ledger')
    if sys.argv[3] == 'checkpoint':
        os._exit(91)
    return epoch
lock = runlock.acquire_singleton_lock('qnight', prepare_owner=prepare)
if sys.argv[3].startswith('corrupt'):
    Path(lock).write_bytes(b'7|1' if sys.argv[3] == 'corrupt_valid' else b'broken')
os._exit(91)
"""
    env = dict(os.environ, CLAUDE_MEM_HOME=str(tmp_path))
    p = subprocess.run([sys.executable, "-c", program, str(ROOT/"bin"), str(tmp_path), cut],
                       cwd=ROOT, env=env, timeout=20)
    assert p.returncode == 91
    book = qa.load_book(ledger)
    record, = (ledger/"qnight_pass_results").glob("*.json")
    key = json.loads(record.read_text())["evidence"]["owner_key"]
    owner = qa.singleton_owner(ledger)
    if cut != "checkpoint":
        assert owner == {"key": key, "alive": False}
        assert qa.parked(ledger, book, dict(key=key, alive=True), 10., lambda _: None)
    else:
        assert owner is None
    qa.sweep(ledger, book, lambda _: None)
    assert not qa.parked(ledger, book, owner, time.time(), lambda _: None)
    if cut.startswith("corrupt"):
        events = []
        path = tmp_path/"locks/q_runlock_qnight.lock"
        assert qnight_lock.acquire(path, int(time.time()), alive=runlock._lock_holder_alive, audit=events.append)
        assert any("QUARANTINE" in s for s in events)
        expected = b"7|1" if cut == "corrupt_valid" else b"broken"
        saved = next(p for p in path.parent.glob("*.corrupt.*") if not p.name.endswith(".json"))
        assert saved.read_bytes() == expected
        manifest = json.loads(Path(str(saved) + ".json").read_text())
        assert manifest["owner_key"] == key and manifest["original"] == str(path)


def test_corrupt_lock_without_identity_escalates_until_operator(tmp_path):
    ledger = tmp_path / "qsleep/ledger"
    ledger.mkdir(parents=True)
    path = tmp_path / "locks/q_runlock_qnight.lock"
    path.parent.mkdir()
    path.write_bytes(b'?')
    events = []
    assert not qnight_lock.acquire(path, 100, alive=lambda *_: False, audit=events.append)
    assert path.read_bytes() == b'?'
    book = qa.load_book(ledger)
    assert qa.parked(ledger, book, qa.singleton_owner(ledger), 100., events.append)
    assert qa.load_book(ledger)["parks"]["unreadable"]["operator_action"]
    assert any("OPERATOR_REQUIRED" in event for event in events)


def test_duplicate_token_preserves_first_record(tmp_path):
    env = qnight_launch.mint_pass({}, "api")
    qnight_launch.reserve_pass(env, tmp_path)
    path, = (tmp_path/"qnight_pass_results").glob("*.json")
    before = path.read_bytes()
    with pytest.raises(ValueError, match="TOKEN_REUSED"):
        qnight_launch.reserve_pass(env, tmp_path)
    assert path.read_bytes() == before


@pytest.mark.parametrize("old_key", [None, "19|10"])
def test_late_owner_repair_changes_no_debt_or_outcome(tmp_path, old_key):
    env = qnight_launch.mint_pass({}, "api")
    qnight_launch.reserve_pass(env, tmp_path)
    token = env["QNIGHT_PASS_TOKEN"]
    record = json.loads((tmp_path/"qnight_pass_results"/(token+".json")).read_bytes())
    book = qa.load_book(tmp_path)
    item = qa.account(tmp_path, book, token, {"summary": {"owner_key": old_key}}, 1, False, 1.,
                      source="unavailable", run_id=record["run_id"])
    book["parks"][record["evidence"]["owner_key"]] = {"since": 0, "closed_at": None}
    before = json.dumps([book["counts"], book["debt"], item["outcome"]])
    qa.sweep(tmp_path, book, lambda _: None)
    updated = book["applied"][token]
    assert updated["owner_key"] == record["evidence"]["owner_key"]
    assert json.dumps([book["counts"], book["debt"], updated["outcome"]]) == before

def _runner_spawns(text):
    """Resolve local command/path aliases to a launch argument (including module CLI)."""
    tree = ast.parse(text)
    names = set()

    def points_at_runner(expr):
        if isinstance(expr, ast.Attribute) and expr.attr == "parent":
            return False
        if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
            return expr.value.replace(chr(92), "/").split("/")[-1] in {"clm_qnight_runner.py", "clm_qnight_runner"}
        if isinstance(expr, ast.Name):
            return expr.id in names
        return any(points_at_runner(child) for child in ast.iter_child_nodes(expr))

    assignments = [node for node in ast.walk(tree) if isinstance(node, ast.Assign)]
    previous = None
    while previous != names:
        previous = names.copy()
        for a in assignments:
            if points_at_runner(a.value):
                names.update(t.id for t in a.targets if isinstance(t, ast.Name))
    found = []
    for f in [tree, *(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef))]:
        nodes = list(f.body)
        while nodes:
            n = nodes.pop()
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                continue
            if isinstance(n, ast.Call):
                call = n.func.attr if isinstance(n.func, ast.Attribute) else getattr(n.func, "id", "")
                if call in {"Popen", "run", "call", "check_call", "check_output", "_spawn", "_run_capture_tree",
                            "system", "execv", "execve", "create_subprocess_exec"} and any(
                        points_at_runner(arg) for arg in [*n.args, *(k.value for k in n.keywords
                                                                   if k.arg in ("args", "cmd", "command"))]):
                    found.append(getattr(f, "name", "<module>"))
            nodes.extend(ast.iter_child_nodes(n))
    return found


def test_all_product_runner_launch_sites_are_accounted_for():
    sites = []
    from p26_clock_policy import production_paths, ROOTS
    for path in production_paths(ROOT):
        source = path.read_text(encoding="utf-8-sig")
        if "clm_qnight_runner" in source:
            sites.extend((path.relative_to(ROOT).as_posix(), f) for f in _runner_spawns(source))
    for suffix in ("*.ps1", "*.bat", "*.cmd", "*.vbs"):
        scripts = set(ROOT.glob(suffix))
        for folder in ROOTS:
            scripts.update((ROOT / folder).rglob(suffix))
        for script in scripts:
            data = script.read_bytes()
            source = data.decode("utf-16") if data.startswith((b"\xff\xfe", b"\xfe\xff")) else data.decode("utf-8-sig", errors="replace")
            assert "clm_qnight_runner" not in source.lower(), f"Review pass admission for {script}"
    assert sorted(sites) == [
        ("bin/clm_lib/qnight_control.py", "launch_runner"),
        ("qsleep/bin/clm_qnight_resident.py", "run_qnight_low"),
        ("qsleep/bin/idle_watcher.py", "_launch_qnight"),
    ]
    assert _runner_spawns("import subprocess\ncmd = ['python','clm_qnight_runner.py']\nsubprocess.Popen(cmd)") == ["<module>"]

def test_disk_full_before_first_record_creates_no_lock(tmp_path, monkeypatch):
    from test_qnight_writer_admission import load_runner
    mod = load_runner()
    monkeypatch.setattr(mod, "LEDGER", tmp_path / "qsleep/ledger")
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setenv("QNIGHT_PASS_TOKEN", "c" * 32)
    def fail(*_):
        raise OSError("test disk full")
    monkeypatch.setattr(qnight_launch, "publish_new", fail)
    monkeypatch.setattr(mod, "_calibrate_pass", lambda: pytest.fail("phase started without admission"))
    assert mod.main() == 2
    assert not list(tmp_path.rglob("*.lock"))


def test_oversize_stdout_keeps_identity_even_when_sealing_fails(tmp_path, monkeypatch, capsys):
    from test_qnight_writer_admission import load_runner
    mod = load_runner()
    monkeypatch.setenv("QNIGHT_PASS_TOKEN", "c" * 32)
    monkeypatch.setattr(mod, "STATE", tmp_path/"state.json")
    def fail(*_):
        raise OSError("test disk full")
    monkeypatch.setattr(mod, "atomic_write_json", fail)
    value = dict(ok=False, incomplete=True, outcome="failed", owner_key="17|123", payload="x"*14000)
    with pytest.raises(OSError, match="test disk full"):
        mod._emit_result(json.dumps(value))
    tail = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert tail["summary_oversize"] and tail["owner_key"] == "17|123"
    assert tail["token"] == "c" * 32


def test_corrupted_witnessed_lock_of_live_process_cannot_be_stolen(tmp_path):
    path = tmp_path/"q_runlock_qnight.lock"
    events = []
    assert qnight_lock.acquire(path, int(time.time()), alive=runlock._lock_holder_alive, audit=events.append)
    path.write_bytes(b"corrupt")
    assert not qnight_lock.acquire(path, int(time.time()), alive=runlock._lock_holder_alive, audit=events.append)
    assert path.read_bytes() == b"corrupt" and not list(tmp_path.glob("*.corrupt.*"))


def test_cli_without_pass_token_exits_before_lock(tmp_path):
    env = dict(os.environ, CLAUDE_MEM_HOME=str(tmp_path))
    for name in list(env):
        if name.startswith("QNIGHT_PASS_") or name in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"):
            env.pop(name)
    run = subprocess.run([sys.executable, str(ROOT/"qsleep/bin/clm_qnight_runner.py")],
                         env=env, cwd=ROOT, capture_output=True, text=True, timeout=30)
    assert run.returncode == 2
    assert "QNIGHT_PASS_TOKEN_INVALID" in run.stderr
    assert not list(tmp_path.rglob("*.lock"))
    assert not list((tmp_path/"qsleep/ledger/qnight_pass_results").glob("*.json"))
