"""P2A residual: empty embed.running is live; release never steals another owner."""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]


def _load():
    path = ROOT / "bin" / "clm_semantic_embed.py"
    spec = importlib.util.spec_from_file_location("test_embed_slot_empty_semantic", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_empty_flag_is_not_reclaimed(monkeypatch, tmp_path) -> None:
    semantic = _load()
    flag = tmp_path / "embed.running"
    flag.write_bytes(b"")
    fake_qc = SimpleNamespace(
        LEDGER=str(tmp_path),
        other_job_running=lambda self_job: None,
        _flag_pid=lambda fp: None,
        _proc_alive=lambda pid: False,
    )
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")

    got, reason = semantic._acquire_embed_slot()
    assert got is None
    assert "exclusive create" in reason
    assert flag.exists()
    assert flag.stat().st_size == 0


def test_release_does_not_unlink_other_owner(monkeypatch, tmp_path) -> None:
    semantic = _load()
    flag = tmp_path / "embed.running"
    flag.write_text(json.dumps({"pid": 99999, "job": "embed", "started": 1}), encoding="utf-8")
    fake_qc = SimpleNamespace(
        LEDGER=str(tmp_path),
        _flag_pid=lambda fp: 99999,
        _proc_alive=lambda pid: True,
    )
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    semantic._release_embed_slot(flag)
    assert flag.exists()
    assert json.loads(flag.read_text(encoding="utf-8"))["pid"] == 99999


def test_release_skips_empty_unreadable_flag(monkeypatch, tmp_path) -> None:
    semantic = _load()
    flag = tmp_path / "embed.running"
    flag.write_bytes(b"")
    fake_qc = SimpleNamespace(
        LEDGER=str(tmp_path),
        _flag_pid=lambda fp: None,
        _proc_alive=lambda pid: False,
    )
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    semantic._release_embed_slot(flag)
    assert flag.exists()


def test_dead_pid_reclaimed_after_excl_fail(monkeypatch, tmp_path) -> None:
    semantic = _load()
    flag = tmp_path / "embed.running"
    flag.write_text(
        json.dumps({"pid": 1, "job": "embed", "started": 1.0}), encoding="utf-8"
    )
    fake_qc = SimpleNamespace(
        LEDGER=str(tmp_path),
        other_job_running=lambda self_job: None,
        _flag_pid=lambda fp: 1,
        _proc_alive=lambda pid: False,
    )
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")

    got, reason = semantic._acquire_embed_slot()
    assert got == flag
    assert reason == ""
    assert flag.exists()
    body = json.loads(flag.read_text(encoding="utf-8"))
    assert body["job"] == "embed"
    assert body["pid"] != 1
    semantic._release_embed_slot(flag)


def test_live_pid_is_not_unlinked(monkeypatch, tmp_path) -> None:
    semantic = _load()
    flag = tmp_path / "embed.running"
    flag.write_text(
        json.dumps({"pid": 42, "job": "embed", "started": 1.0}), encoding="utf-8"
    )
    fake_qc = SimpleNamespace(
        LEDGER=str(tmp_path),
        other_job_running=lambda self_job: None,
        _flag_pid=lambda fp: 42,
        _proc_alive=lambda pid: True,
    )
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")

    got, reason = semantic._acquire_embed_slot()
    assert got is None
    assert "exclusive create" in reason
    assert json.loads(flag.read_text(encoding="utf-8"))["pid"] == 42


def test_owner_change_between_reads_refuses_unlink(monkeypatch, tmp_path) -> None:
    semantic = _load()
    flag = tmp_path / "embed.running"
    flag.write_text(
        json.dumps({"pid": 1, "job": "embed", "started": 1.0}), encoding="utf-8"
    )
    calls = {"n": 0}

    def _flag_pid(_fp):
        calls["n"] += 1
        return 1 if calls["n"] == 1 else 99

    fake_qc = SimpleNamespace(
        LEDGER=str(tmp_path),
        other_job_running=lambda self_job: None,
        _flag_pid=_flag_pid,
        _proc_alive=lambda pid: False,
    )
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")

    got, reason = semantic._acquire_embed_slot()
    assert got is None
    assert "exclusive create" in reason
    assert json.loads(flag.read_text(encoding="utf-8"))["pid"] == 1
