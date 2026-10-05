"""Point 63: QWake must quiesce active writers before lease/model teardown."""
import importlib.util
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CTRL = ROOT / "qsleep" / "controller"


def _load_qwake():
    if str(CTRL) not in sys.path:
        sys.path.insert(0, str(CTRL))
    path = CTRL / "qwake.py"
    spec = importlib.util.spec_from_file_location("test_point63_qwake", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_direct_qwake_latches_then_waits_before_closeout(tmp_path, monkeypatch):
    qw = _load_qwake()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    pause = ledger / "qnight_pause.json"
    calls = []

    def wait(path, **kwargs):
        assert Path(path) == ledger
        assert json.loads(pause.read_text(encoding="utf-8"))["source"] == "qwake_cli"
        calls.append("wait")

    monkeypatch.setattr(qw, "_wait_for_quiescence", wait)
    monkeypatch.setattr(qw, "closeout_all", lambda _: calls.append("closeout"))
    monkeypatch.setattr(qw, "gc_orphan_runs", lambda _: calls.append("gc"))
    monkeypatch.setattr(qw, "teardown_model_server", lambda _: calls.append("model") or True)

    assert qw.qwake(str(ledger)) is True
    assert calls == ["wait", "closeout", "gc", "model"]


def test_existing_user_pause_survives_direct_qwake(tmp_path, monkeypatch):
    qw = _load_qwake()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    pause = ledger / "qnight_pause.json"
    original = '{"source":"ui_pause","paused_at":"owner"}'
    pause.write_text(original, encoding="utf-8")
    monkeypatch.setattr(qw, "_wait_for_quiescence", lambda *_a, **_k: None)
    monkeypatch.setattr(qw, "closeout_all", lambda _: None)
    monkeypatch.setattr(qw, "gc_orphan_runs", lambda _: None)
    assert qw.qwake(str(ledger), kill_model=False) is False
    assert pause.read_text(encoding="utf-8") == original


def test_live_qnight_runlock_blocks_quiescence(tmp_path, monkeypatch):
    qw = _load_qwake()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    locks = tmp_path / "locks"
    locks.mkdir()
    (locks / "q_runlock_qnight.lock").write_text("12345|1770000000", encoding="utf-8")
    monkeypatch.setattr(qw, "_pid_alive", lambda pid: pid == 12345)
    assert "qnight_runlock" in qw._quiescence_blockers(ledger)


def test_stale_qnight_runlock_does_not_block(tmp_path, monkeypatch):
    qw = _load_qwake()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    locks = tmp_path / "locks"
    locks.mkdir()
    (locks / "q_runlock_qnight.lock").write_text("12345|1770000000", encoding="utf-8")
    monkeypatch.setattr(qw, "_pid_alive", lambda pid: False)
    assert "qnight_runlock" not in qw._quiescence_blockers(ledger)


def test_live_phase_and_qsleep_lock_block_quiescence(tmp_path, monkeypatch):
    qw = _load_qwake()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "bm25.running").write_text(json.dumps({"pid": 23456}), encoding="utf-8")
    (ledger / "qsleep.lock").write_text(json.dumps({"pid": 34567}), encoding="utf-8")
    monkeypatch.setattr(qw, "_pid_alive", lambda pid: True)
    blockers = qw._quiescence_blockers(ledger)
    assert "bm25.running" in blockers
    assert "qsleep.lock" in blockers


def test_unknown_writer_identity_fails_closed(tmp_path):
    qw = _load_qwake()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "metadata.running").write_text("incomplete", encoding="utf-8")
    assert "metadata.running" in qw._quiescence_blockers(ledger)


def test_timeout_prevents_all_teardown(tmp_path, monkeypatch):
    qw = _load_qwake()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_pause.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(qw, "_quiescence_blockers", lambda _: ["qnight_runlock"])
    monkeypatch.setattr(qw, "closeout_all", lambda _: pytest.fail("closeout reached"))
    monkeypatch.setattr(qw, "gc_orphan_runs", lambda _: pytest.fail("gc reached"))
    monkeypatch.setattr(qw, "teardown_model_server", lambda _: pytest.fail("model reached"))
    with pytest.raises(TimeoutError, match="qnight_runlock"):
        qw._wait_for_quiescence(ledger, timeout_seconds=0, poll_seconds=0)
    assert not (ledger / "qsleep_state.json").exists()


def test_pause_write_failure_prevents_closeout(tmp_path, monkeypatch):
    qw = _load_qwake()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    monkeypatch.setattr(qw, "_ensure_qnight_pause", lambda _: (_ for _ in ()).throw(OSError("disk full")))
    monkeypatch.setattr(qw, "closeout_all", lambda _: pytest.fail("closeout reached"))
    with pytest.raises(OSError, match="disk full"):
        qw.qwake(str(ledger))


def test_live_qsleep_session_gate_blocks_quiescence(tmp_path, monkeypatch):
    qw = _load_qwake()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_session_pause.json").write_text(
        json.dumps({"pid": 45678, "source": "qsleep_session"}), encoding="utf-8"
    )
    monkeypatch.setattr(qw, "_pid_alive", lambda pid: pid == 45678)
    assert "qnight_session_pause.json" in qw._quiescence_blockers(ledger)
