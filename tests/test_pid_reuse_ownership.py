"""PID equality must not grant ownership of a previous process or another job."""
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def modules(monkeypatch):
    for rel in ("qsleep/ledger", "qsleep/controller", "qsleep/bin", "bin"):
        monkeypatch.syspath_prepend(str(ROOT / rel))
    def load(name, rel):
        spec = importlib.util.spec_from_file_location(name, ROOT / rel)
        # WHY: spec_from_file_location returns None for an unknown extension and
        # loader is Optional; pyright needs the narrowing before module_from_spec.
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    return (load("core_pid41", "qsleep/controller/qsleep_core.py"),
            load("common_pid41", "qsleep/bin/clm_qnight_common.py"))


def put_lock(tmp_path, **extra):
    path = tmp_path / "qsleep.lock"
    path.write_text(json.dumps({"pid": os.getpid(), "written_at": 20.0, **extra}), encoding="utf-8")
    return path


def test_reused_live_pid_does_not_keep_stale_lock(modules, tmp_path, monkeypatch):
    core, _ = modules
    path = put_lock(tmp_path, create_time=10.0)
    monkeypatch.setattr(core, "process_create_time", lambda pid: 30.0, raising=False)
    monkeypatch.setattr("subprocess.run", lambda *a, **k: SimpleNamespace(returncode=0, stdout=f'"python.exe","{os.getpid()}"'))
    assert core.check_lock(str(tmp_path))[0] is True
    assert not path.exists()


def test_legacy_timestamp_detects_reuse(modules, tmp_path, monkeypatch):
    core, _ = modules
    path = put_lock(tmp_path)
    monkeypatch.setattr(core, "process_create_time", lambda pid: 30.0, raising=False)
    monkeypatch.setattr("subprocess.run", lambda *a, **k: SimpleNamespace(returncode=0, stdout=f'"python.exe","{os.getpid()}"'))
    assert core.check_lock(str(tmp_path))[0] is True
    assert not path.exists()


@pytest.mark.parametrize("output,code", [("", 1), ("", 0), ("access denied", 5)])
def test_unknown_probe_keeps_lock(modules, tmp_path, monkeypatch, output, code):
    core, _ = modules
    path = put_lock(tmp_path, create_time=10.0)
    monkeypatch.setattr(core, "process_create_time", lambda pid: None, raising=False)
    monkeypatch.setattr("subprocess.run", lambda *a, **k: SimpleNamespace(returncode=code, stdout=output))
    assert core.check_lock(str(tmp_path))[0] is False
    assert path.exists()


def test_same_pid_without_claim_cannot_remove_lock(modules, tmp_path):
    core, _ = modules
    path = put_lock(tmp_path, create_time=1.0, owner_token="old-process")
    assert core.remove_lock(str(tmp_path)) is False
    assert path.exists()


def test_replacement_same_pid_is_not_our_lock(modules, tmp_path):
    core, _ = modules
    core.write_lock(str(tmp_path))
    path = tmp_path / "qsleep.lock"
    data = json.loads(path.read_text(encoding="utf-8"))
    assert data.get("create_time") is not None
    assert data.get("owner_token")
    data["owner_token"] = "replacement"
    path.write_text(json.dumps(data), encoding="utf-8")
    assert core.remove_lock(str(tmp_path)) is False
    assert path.exists()


def test_own_claim_removes_once(modules, tmp_path):
    core, _ = modules
    core.write_lock(str(tmp_path))
    assert core.remove_lock(str(tmp_path)) is True
    assert core.remove_lock(str(tmp_path)) is False


@pytest.mark.parametrize("raw", ["{", "[]", '{"pid":null}', '{"pid":0}'])
def test_incomplete_or_invalid_lock_is_not_stolen(modules, tmp_path, raw):
    core, _ = modules
    path = tmp_path / "qsleep.lock"
    path.write_text(raw, encoding="utf-8")
    assert core.check_lock(str(tmp_path))[0] is False
    assert path.read_text(encoding="utf-8") == raw


@pytest.mark.parametrize("owner", [0, 999999])
def test_cleanup_without_claim_never_removes_or_releases(modules, tmp_path, monkeypatch, owner):
    _, common = modules
    flag = tmp_path / "metadata.running"
    flag.write_text(json.dumps({"pid": os.getpid() if owner == 0 else owner, "owner_token": "other"}))
    job = common.QNightJob.__new__(common.QNightJob)
    job.flag, job.job, job.log = flag, "metadata", lambda _: None
    monkeypatch.setattr(common, "_proc_alive", lambda _: False)
    import mode_manager
    monkeypatch.setattr(mode_manager, "kill_llama", lambda: pytest.fail("foreign model released"))
    job.cleanup(release_after=True)
    assert flag.exists()


def test_cleanup_own_token_removes_and_releases_once(modules, tmp_path, monkeypatch):
    _, common = modules
    flag = tmp_path / "metadata.running"
    flag.write_text(json.dumps({"pid": os.getpid(), "owner_token": "mine"}))
    job = common.QNightJob.__new__(common.QNightJob)
    job.flag, job.job, job.log = flag, "metadata", lambda _: None
    job._flag_token = "mine"
    released = []
    import mode_manager
    monkeypatch.setattr(mode_manager, "kill_llama", lambda: released.append(True))
    job.cleanup(release_after=True)
    job.cleanup(release_after=True)
    assert not flag.exists()
    assert released == [True]


def test_cleanup_replaced_token_keeps_successor(modules, tmp_path):
    _, common = modules
    flag = tmp_path / "metadata.running"
    flag.write_text(json.dumps({"pid": os.getpid(), "owner_token": "successor"}))
    job = common.QNightJob.__new__(common.QNightJob)
    job.flag, job.job, job.log = flag, "metadata", lambda _: None
    job._flag_token = "mine"
    job.cleanup()
    assert flag.exists()


@pytest.mark.parametrize("same_birth", [True, False])
def test_claim_checks_process_birth_and_emits_token(modules, tmp_path, monkeypatch, same_birth):
    _, common = modules
    job = common.QNightJob("metadata", db=str(tmp_path / "db"),
                          ledger=tmp_path / "ledger", queue=tmp_path / "queue",
                          lock_dir=tmp_path / "locks")
    job.flag.write_text(json.dumps({"pid": os.getpid(), "create_time": 10.0,
                                    "owner_token": "previous"}))
    monkeypatch.setattr(common, "process_create_time", lambda _: 10.0 if same_birth else 30.0)
    monkeypatch.setattr(common, "_proc_alive", lambda _: True)
    monkeypatch.setattr(common, "other_job_running", lambda *a, **k: "test-stop-after-claim")
    # Stop before database/model access; the persisted claim is the witness.
    with pytest.raises(common.QNightYielded):
        job.run_clusters([], lambda *a: pytest.fail("processing must not start"))
    data = json.loads(job.flag.read_text())
    if same_birth:
        assert data["owner_token"] == "previous"
        assert not getattr(job, "_flag_token", None)
    else:
        assert data["create_time"] == 30.0
        assert data["owner_token"] == job._flag_token != "previous"
        job.cleanup()
        assert not job.flag.exists()


def test_partial_claim_is_not_reclaimed(modules, tmp_path, monkeypatch):
    _, common = modules
    job = common.QNightJob("metadata", db=str(tmp_path / "db"),
                          ledger=tmp_path / "ledger", queue=tmp_path / "queue",
                          lock_dir=tmp_path / "locks")
    job.flag.write_text("{")
    with pytest.raises(common.QNightYielded):
        job.run_clusters([], lambda *a: pytest.fail("processing must not start"))
    assert job.flag.read_text() == "{"


def test_model_release_holds_admission_flag(modules, tmp_path, monkeypatch):
    _, common = modules
    flag = tmp_path / "metadata.running"
    flag.write_text(json.dumps({"pid": os.getpid(), "owner_token": "mine"}))
    job = common.QNightJob.__new__(common.QNightJob)
    job.flag, job.job, job.log = flag, "metadata", lambda _: None
    job._flag_token = "mine"
    import mode_manager
    def release():
        assert flag.exists(), "successor could start before model release completed"
    monkeypatch.setattr(mode_manager, "kill_llama", release)
    job.cleanup(release_after=True)
    assert not flag.exists()


def test_stale_probe_cannot_remove_observed_replacement(modules, tmp_path, monkeypatch):
    core, _ = modules
    path = put_lock(tmp_path, create_time=10.0)
    def probe(pid):
        path.write_text(json.dumps({"pid": pid, "create_time": 30.0,
                                    "written_at": 31.0, "owner_token": "successor"}))
        return 30.0
    monkeypatch.setattr(core, "process_create_time", probe)
    assert core.check_lock(str(tmp_path))[0] is False
    assert json.loads(path.read_text())["owner_token"] == "successor"


def test_windows_birth_probe_matches_psutil(modules):
    from qsleep.ledger.process_identity import process_create_time
    import psutil
    assert process_create_time(os.getpid()) == pytest.approx(
        psutil.Process().create_time(), abs=0.001)
    assert process_create_time(0) is None


@pytest.mark.parametrize("output,code", [("", 1), ("", 0), ("denied", 5)])
def test_qnight_unknown_probe_cannot_reclaim(modules, tmp_path, monkeypatch, output, code):
    _, common = modules
    job = common.QNightJob("metadata", db=str(tmp_path / "db"),
                          ledger=tmp_path / "ledger", queue=tmp_path / "queue",
                          lock_dir=tmp_path / "locks")
    job.flag.write_text(json.dumps({"pid": 999999, "owner_token": "other"}))
    monkeypatch.setattr(common, "process_create_time", lambda _: None)
    monkeypatch.setattr(common.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=code, stdout=output))
    with pytest.raises(common.QNightYielded):
        job.run_clusters([], lambda *a: pytest.fail("processing must not start"))
    assert json.loads(job.flag.read_text())["owner_token"] == "other"


def test_known_dead_owner_is_reclaimed(modules, tmp_path, monkeypatch):
    core, _ = modules
    path = put_lock(tmp_path, create_time=10.0)
    monkeypatch.setattr(core, "process_create_time", lambda _: None)
    monkeypatch.setattr("subprocess.run", lambda *a, **k: SimpleNamespace(
        returncode=0, stdout="INFO: No tasks are running which match the specified criteria."))
    assert core.check_lock(str(tmp_path))[0] is True
    assert not path.exists()
