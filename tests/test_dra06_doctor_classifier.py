"""DRA-06: observe-only doctor classifier + bounded tail. Never os.kill."""
from __future__ import annotations

import importlib.util
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def _load_routes():
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    path = BIN / "clm_lib" / "routes_read.py"
    spec = importlib.util.spec_from_file_location("test_dra06_routes_read", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _write_flag(led: Path, pid: int) -> None:
    (led / "embed.running").write_text(
        json.dumps({"pid": pid, "job": "embed", "started": 1_700_000_000.0}),
        encoding="utf-8",
    )


def test_interactive_hold_wins_over_stall(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    _write_flag(tmp_path, me)
    monkeypatch.setattr(rr, "_p5_interactive_hold_active", lambda led: True)
    monkeypatch.setattr(
        rr, "_p5_pid_identity", lambda pid: {"cmdline": "python clm_semantic_embed.py"}
    )
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 12.0)
    monkeypatch.setattr(
        rr,
        "_p5_wal_probe",
        lambda: {"wal_present": True, "wal_size": 100, "wal_mtime_age": 400.0},
    )
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is True
    assert got["reason"] == "interactive_hold"
    assert got["stall"] is False
    assert got.get("interactive_hold") is True


def test_interactive_hold_via_gate_file(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    _write_flag(tmp_path, me)
    (tmp_path / "interactive_gate.json").write_text(
        json.dumps({"until": 9_999_999_999.0, "reason": "ask", "holders": ["h1"]}),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        rr, "_p5_pid_identity", lambda pid: {"cmdline": "python clm_semantic_embed.py"}
    )
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 1600.0)
    monkeypatch.setattr(
        rr,
        "_p5_wal_probe",
        lambda: {"wal_present": True, "wal_size": 4000000, "wal_mtime_age": 1.3},
    )
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["reason"] == "interactive_hold"
    assert got["stall"] is False


def test_rss_flat_not_claimed_when_gap_under_1s(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    _write_flag(tmp_path, me)
    monkeypatch.setattr(rr, "_p5_interactive_hold_active", lambda led: False)
    monkeypatch.setattr(
        rr, "_p5_pid_identity", lambda pid: {"cmdline": "python clm_semantic_embed.py"}
    )
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 8.0)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda: {"wal_present": False})
    monkeypatch.setattr(rr, "_p5_rss_second_sample", lambda pid: (8.0, 0.05))
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["reason"] == "probe_unknown"
    assert got.get("stall") is not True
    assert got.get("sample_gap_s") == 0.05
    assert got.get("ws_mb_2") == 8.0
    assert got.get("ws_delta_mb") == 0.0


def test_rss_flat_requires_gap_at_least_1s(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    _write_flag(tmp_path, me)
    monkeypatch.setattr(rr, "_p5_interactive_hold_active", lambda led: False)
    monkeypatch.setattr(
        rr, "_p5_pid_identity", lambda pid: {"cmdline": "python clm_semantic_embed.py"}
    )
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 8.0)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda: {"wal_present": False})
    monkeypatch.setattr(rr, "_p5_rss_second_sample", lambda pid: (7.5, 2.0))
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["reason"] == "rss_flat"
    assert got["stall"] is True
    assert got["sample_gap_s"] == 2.0
    assert got["ws_mb_2"] == 7.5
    assert got["ws_delta_mb"] == -0.5


def test_default_second_sample_does_not_sleep(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    _write_flag(tmp_path, me)
    slept = {"n": 0}

    def _mark_sleep(sec):
        slept["n"] = slept["n"] + 1

    monkeypatch.setattr(rr, "_p5_interactive_hold_active", lambda led: False)
    monkeypatch.setattr(rr, "_p5_pid_identity", lambda pid: {"cmdline": "python clm_semantic_embed.py"})
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 8.0)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda: {"wal_present": False})
    monkeypatch.setattr(rr.time, "sleep", _mark_sleep)
    got = rr._p5_from_embed_flag(tmp_path)
    assert slept["n"] >= 1
    assert got["reason"] == "rss_flat"
    assert got["stall"] is True
    assert got.get("sample_gap_s") == 1.0


def test_pid_cmdline_mismatch_is_probe_unknown(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    _write_flag(tmp_path, me)
    monkeypatch.setattr(
        rr, "_p5_pid_identity", lambda pid: {"cmdline": "C:\\Windows\\notepad.exe"}
    )
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 12.0)
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is True
    assert got["reason"] == "probe_unknown"
    assert got.get("stall") is not True
    assert got["pid_bind"] == "mismatch"
    assert got.get("probe_ok") is False


def test_tail_bounded_does_not_slurp_large_file(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    path = tmp_path / "embed.log"
    # ~240KB so a full slurp is obviously larger than the 64KB cap.
    # ~240KB so a full slurp is obviously larger than the 64KB cap.
    payload = "".join(("LINE-%05d " % i) + ("x" * 70) + "\n" for i in range(3000))
    path.write_text(payload, encoding="utf-8")
    assert path.stat().st_size > 200_000

    def boom(*_a, **_k):
        raise AssertionError("read_text slurp forbidden")

    monkeypatch.setattr(Path, "read_text", boom)
    read_n: list[int] = []
    real_open = Path.open

    def spy_open(self, *a, **k):
        fh = real_open(self, *a, **k)
        orig = fh.read

        def tracked(n=-1):
            data = orig() if n == -1 or n is None else orig(n)
            read_n.append(len(data))
            return data

        fh.read = tracked  # type: ignore[method-assign]
        return fh

    monkeypatch.setattr(Path, "open", spy_open)
    got = rr._tail_file_lines(path, n=12)
    assert len(got) == 12
    assert got[-1].startswith("LINE-02999")
    assert sum(read_n) <= rr._P5_TAIL_MAX_BYTES
    assert all(n <= rr._P5_TAIL_MAX_BYTES for n in read_n)


def test_tail_small_file_returns_last_n(tmp_path) -> None:
    rr = _load_routes()
    path = tmp_path / "embed.log"
    path.write_text("a\nb\nc\nd\n", encoding="utf-8")
    assert rr._tail_file_lines(path, n=2) == ["c", "d"]


def test_python312_image_is_compatible_unknown_not_mismatch() -> None:
    rr = _load_routes()
    assert rr._p5_pid_bind_ok({"image": "C:\\WindowsApps\\python3.12.exe"}, {}) is None


def test_pid_image_only_identity_binds_as_writer(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    _write_flag(tmp_path, me)
    monkeypatch.setattr(rr, "_p5_interactive_hold_active", lambda led: False)
    monkeypatch.setattr(
        rr, "_p5_pid_identity", lambda pid: {"image": "C:\\py\\clm_semantic_embed.py"}
    )
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 8.0)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda: {"wal_present": False})
    monkeypatch.setattr(rr, "_p5_rss_second_sample", lambda pid: (8.0, 1.0))
    got = rr._p5_from_embed_flag(tmp_path)
    assert got.get("pid_bind") != "mismatch"
    assert got["reason"] == "rss_flat"
