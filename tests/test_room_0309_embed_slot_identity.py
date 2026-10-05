"""ST04: recycled PID khong phai la embed owner.

Invariant: embed.running pid X con song nma cmdline khong phai
# clm_semantic_embed.py -> khong duoc coi la live embed owner.

_proc_alive khong dinh (c1 p1/qsleep vang dung pid-existence).
Hole 40004 Tick 7: tasklist thay Adobe CEP recycle la embed live.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]


def _load():
    bin = str(ROOT / "bin")
    if bin not in sys.path:
        sys.path.insert(0, bin)
    path = ROOT / "bin" / "clm_semantic_embed.py"
    spec = importlib.util.spec_from_file_location("test_st04_semantic", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _load_common():
    path = ROOT / "qsleep" / "bin" / "clm_qnight_common.py"
    spec = importlib.util.spec_from_file_location("test_st04_common", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_acquire_reclaims_recycled_non_embed_pid(monkeypatch, tmp_path):
    """PID exists (tasklist) but is not clm_semantic_embed.py -> reclaim."""
    semantic = _load()
    flag = tmp_path / "embed.running"
    flag.write_text(
        json.dumps({"pid": 40004, "job": "embed", "started": 1.0}),
        encoding="utf-8",
    )
    fake_qc = SimpleNamespace(
        LEDGER=str(tmp_path),
        other_job_running=lambda self_job: None,
        _flag_pid=lambda fp: 40004,
        _proc_alive=lambda pid: True,
        _embed_owner_alive=lambda pid: False,
    )
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")

    got, reason = semantic._acquire_embed_slot()
    assert got == flag
    assert reason == ""
    body = json.loads(flag.read_text(encoding="utf-8"))
    assert body["pid"] != 40004
    assert body["job"] == "embed"
    semantic._release_embed_slot(flag)


def test_acquire_keeps_live_embed_owner(monkeypatch, tmp_path):
    semantic = _load()
    flag = tmp_path / "embed.running"
    flag.write_text(
        json.dumps({"pid": 42, "job": "embed", "started": 1.0}),
        encoding="utf-8",
    )
    fake_qc = SimpleNamespace(
        LEDGER=str(tmp_path),
        other_job_running=lambda self_job: None,
        _flag_pid=lambda fp: 42,
        _proc_alive=lambda pid: True,
        _embed_owner_alive=lambda pid: True,
    )
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")

    got, reason = semantic._acquire_embed_slot()
    assert got is None
    assert "exclusive create" in reason
    assert json.loads(flag.read_text(encoding="utf-8"))["pid"] == 42


def test_acquire_unknown_cmdline_fail_closed(monkeypatch, tmp_path):
    semantic = _load()
    flag = tmp_path / "embed.running"
    flag.write_text(
        json.dumps({"pid": 40004, "job": "embed", "started": 1.0}),
        encoding="utf-8",
    )
    fake_qc = SimpleNamespace(
        LEDGER=str(tmp_path),
        other_job_running=lambda self_job: None,
        _flag_pid=lambda fp: 40004,
        _proc_alive=lambda pid: True,
        _embed_owner_alive=lambda pid: True,
    )
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")

    got, reason = semantic._acquire_embed_slot()
    assert got is None
    assert "exclusive create" in reason


def test_embed_owner_alive_rejects_adobe_cmdline(monkeypatch):
    mod = _load_common()
    monkeypatch.setattr(mod, "_proc_alive", lambda pid: True)
    monkeypatch.setattr(mod, "_proc_cmdline", lambda pid: "acepx.exe --debug-port=40004")
    assert mod._embed_owner_alive(40004) is False


def test_embed_owner_alive_accepts_embed_cmdline(monkeypatch):
    mod = _load_common()
    monkeypatch.setattr(mod, "_proc_alive", lambda pid: True)
    monkeypatch.setattr(
        mod,
        "_proc_cmdline",
        lambda pid: r"python.exe D:\\toolq\\bin\\clm_semantic_embed.py --index",
    )
    assert mod._embed_owner_alive(40004) is True


def test_embed_owner_alive_unknown_cmdline_fail_closed(monkeypatch):
    mod = _load_common()
    monkeypatch.setattr(mod, "_proc_alive", lambda pid: True)
    monkeypatch.setattr(mod, "_proc_cmdline", lambda pid: None)
    assert mod._embed_owner_alive(40004) is True


def test_other_job_running_skips_recycled_embed_pid(monkeypatch, tmp_path):
    mod = _load_common()
    flag = tmp_path / "embed.running"
    flag.write_text(
        json.dumps({"pid": 40004, "job": "embed", "started": 1.0}),
        encoding="utf-8",
    )
    monkeypatch.setattr(mod, "_proc_alive", lambda pid: True)
    monkeypatch.setattr(mod, "_embed_owner_alive", lambda pid: False)
    monkeypatch.setattr(mod, "runlock_writer_running", lambda self_job, lock_dir=None: None)
    assert mod.other_job_running("embed", ledger=tmp_path) is None
    assert mod.other_job_running("metadata", ledger=tmp_path) is None
