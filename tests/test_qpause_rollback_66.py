"""Point 66: QPause must report actual owner-fenced lease rollback."""
import ast
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "bin" / "clm_lib" / "routes_write.py"


def _handler(tmp_path, monkeypatch, *, kill=None, rollback: bool | Exception = True, lease=True):
    tree = ast.parse(SOURCE.read_text(encoding="utf-8-sig"))
    node = next(n for n in tree.body
                if isinstance(n, ast.FunctionDef) and n.name == "handle_ops_qpause")
    events = []
    ledger = tmp_path / "qsleep" / "ledger"
    leases = ledger / "cluster_leases"
    leases.mkdir(parents=True)
    if lease:
        (leases / "c1.lease").write_text("{}", encoding="utf-8")

    def pause(*args, **kwargs):
        events.append("pause")
        return True

    def stop():
        events.append("kill")
        return {"ok": True, "stopped": True} if kill is None else kill

    def wait(_, **_kwargs):
        events.append("drain")

    class LeaseManager:
        def __init__(self, path):
            assert Path(path) == ledger

        def _read_lease_unsafe(self, cid):
            assert cid == "c1"
            return {"run_id": "owner-1"}

        def rollback_pending(self, cid, *, run_id):
            events.append(("rollback", cid, run_id))
            if isinstance(rollback, Exception):
                raise rollback
            return rollback

    monkeypatch.setitem(sys.modules, "mode_manager",
                        SimpleNamespace(kill_llama_checked=stop))
    monkeypatch.setitem(sys.modules, "lease_manager",
                        SimpleNamespace(LeaseManager=LeaseManager))
    # The handler asks _load_quiescence_gate for the drain; the real loader's
    # production import path is pinned in test_room_1809_qpause_gate_import.py.
    ns = {
        "HOME": tmp_path, "Path": Path, "Any": Any, "_bind_api_globals": lambda: None,
        "ensure_bin_path": lambda: None, "_write_qnight_pause": pause,
        "_load_quiescence_gate": lambda _home: wait,
        "_load_lease_manager": lambda: getattr(sys.modules["lease_manager"], "LeaseManager"),
    }
    formatter = ROOT / "bin" / "clm_lib" / "error_format.py"
    exec(compile(formatter.read_text(encoding="utf-8"), str(formatter), "exec"), ns)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE), "exec"), ns)
    return ns["handle_ops_qpause"], events


def test_pause_kill_drain_then_owner_fenced_rollback(tmp_path, monkeypatch):
    handle, events = _handler(tmp_path, monkeypatch)
    out = handle({})
    assert out["ok"] is True
    assert out["rolled_back"] == ["c1"]
    assert events == ["pause", "kill", "drain", ("rollback", "c1", "owner-1")]


def test_false_rollback_is_failure_not_claimed_success(tmp_path, monkeypatch):
    handle, events = _handler(tmp_path, monkeypatch, rollback=False)
    out = handle({})
    assert out["ok"] is False
    assert out["rolled_back"] == []
    assert out["error_name"] == "LEASE_ROLLBACK_FAILED"
    assert out["rollback_failed_count"] == 1
    assert ("rollback", "c1", "owner-1") in events


def test_rollback_exception_is_reported(tmp_path, monkeypatch):
    handle, _ = _handler(tmp_path, monkeypatch, rollback=OSError("locked"))
    out = handle({})
    assert out["ok"] is False
    assert out["rolled_back"] == []
    assert out["error_name"] == "LEASE_ROLLBACK_FAILED"
    assert out["rollback_failed_count"] == 1


def test_pause_write_failure_prevents_kill(tmp_path, monkeypatch):
    handle, events = _handler(tmp_path, monkeypatch)
    ns = handle.__globals__
    ns["_write_qnight_pause"] = lambda *_a, **_k: False
    out = handle({})
    assert out["ok"] is False
    assert out["error_name"] == "QPAUSE_WRITE_FAILED"
    assert "kill" not in events


def test_kill_refusal_does_not_rollback_live_lease(tmp_path, monkeypatch):
    handle, events = _handler(tmp_path, monkeypatch,
                              kill={"ok": False, "error_name": "OWNER_UNKNOWN",
                                    "error": "ownership not proven"})
    out = handle({})
    assert out["ok"] is False
    assert out["error_name"] == "OWNER_UNKNOWN"
    assert not any(isinstance(x, tuple) and x[0] == "rollback" for x in events)


def test_wait_failure_does_not_rollback(tmp_path, monkeypatch):
    handle, events = _handler(tmp_path, monkeypatch)
    handle.__globals__["_load_quiescence_gate"] = lambda _home: (
        lambda _, **_kwargs: (_ for _ in ()).throw(TimeoutError("writer busy")))
    out = handle({})
    assert out["ok"] is False
    assert out["error_name"] == "WRITER_NOT_QUIESCENT"
    assert not any(isinstance(x, tuple) and x[0] == "rollback" for x in events)


def test_no_lease_is_clean_success(tmp_path, monkeypatch):
    handle, events = _handler(tmp_path, monkeypatch, lease=False)
    out = handle({})
    assert out["ok"] is True
    assert out["rolled_back"] == []
    assert events == ["pause", "kill", "drain"]


def test_real_lease_manager_rolls_back_exact_owner(tmp_path, monkeypatch):
    handle, _ = _handler(tmp_path, monkeypatch, lease=False)
    import qsleep.ledger.lease_manager as actual
    monkeypatch.setitem(sys.modules, "lease_manager", actual)
    ledger = tmp_path / "qsleep" / "ledger"
    mgr = actual.LeaseManager(str(ledger))
    assert mgr.acquire("c1", run_id="owner-1")
    out = handle({})
    assert out["ok"] is True
    assert out["rolled_back"] == ["c1"]
    assert not (ledger / "cluster_leases" / "c1.lease").exists()


def test_unknown_lease_owner_is_reported(tmp_path, monkeypatch):
    handle, _ = _handler(tmp_path, monkeypatch)
    manager = sys.modules["lease_manager"].LeaseManager
    monkeypatch.setattr(manager, "_read_lease_unsafe", lambda self, cid: None)
    out = handle({})
    assert out["ok"] is False
    assert out["error_name"] == "LEASE_ROLLBACK_FAILED"
    assert out["rollback_failed"][0]["error_name"] == "LEASE_OWNER_UNKNOWN"
