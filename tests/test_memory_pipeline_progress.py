"""A failed enrichment phase must not starve fresh memory; watcher budgets are real."""
import json
import os
import sys

import pytest

from test_room_0309_writer_boundaries import load_watcher, watcher_case  # noqa: F401


def prepare(monkeypatch, tmp_path):
    p5 = pytest.importorskip("test_qnight_runner_p5_regressions",
                             reason="missing dependency (e.g. numpy)")
    states, calls = p5._prepare_runner_main(monkeypatch, tmp_path, {"ok": True})
    mod = p5.runner
    args = mod.argparse.ArgumentParser().parse_args()
    args.skip_qsleep = False
    monkeypatch.setattr(mod, "wait_interactive_hold", lambda: None)
    monkeypatch.setattr(mod, "_ensure_local_model_mode", lambda *a: {"ok": True})
    monkeypatch.setattr(mod, "_live_apply_generation", lambda: 1)
    monkeypatch.setattr(mod, "run_qsleep_loop", lambda *a: {"ok": True})
    return mod, states, calls


def test_apply_timeout_keeps_other_phases_running(monkeypatch, tmp_path, capsys):
    mod, states, calls = prepare(monkeypatch, tmp_path)
    original = mod._ka_post
    def post(url, body, timeout):
        if json.loads(body).get("candidate_type") == "metadata_enrich":
            raise TimeoutError("HTTP_REQUEST_DEADLINE")
        return original(url, body, timeout)
    monkeypatch.setattr(mod, "_ka_post", post)
    assert mod.main() == 1
    result = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert result["failed_phases"] == ["p1_metadata_apply"]
    assert "qsleep" in result["done"] and "p5_embed" in result["done"]
    assert "p1_metadata" not in result["done"]
    assert result["results"]["p1_metadata_apply"]["error_name"] == "TimeoutError"


def test_qsleep_loading_is_deferred_not_done(monkeypatch, tmp_path, capsys):
    mod, states, calls = prepare(monkeypatch, tmp_path)
    answers = iter([{"ok": True}, {"ok": False, "state": "loading", "detail": "cold weights"}])
    monkeypatch.setattr(mod, "_ensure_local_model_mode", lambda *a: next(answers))
    monkeypatch.setattr(mod, "run_qsleep_loop", lambda *a: pytest.fail("loading ran work"))
    assert mod.main() == 75
    result = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert "qsleep" not in result["done"]
    assert result["deferred_phases"][0]["phase"] == "qsleep"
    assert result["results"]["qsleep"]["error_name"] == "MODEL_LOADING"


def _seed_live_holder(monkeypatch, tmp_path, mod, heartbeat_age_s):
    """Seed a LIVE holder of folder_watcher: this process's own pid (so the
    birth probe says alive) plus a heartbeat sidecar of the requested age.
    Only the lock DIRECTORY moves to tmp_path - the lease code under test is
    the real runlock implementation, not a stub."""
    from pathlib import Path
    import clm_lib.runlock as locks
    monkeypatch.setattr(locks, "_LOCK_DIR", str(tmp_path / "locks"))
    epoch = int(mod.time.time())
    lockf = Path(locks._lock_path("folder_watcher"))
    lockf.write_text("%d|%d" % (os.getpid(), epoch), encoding="utf-8")
    sidecar = Path(locks._lease_sidecar_path("folder_watcher"))
    sidecar.write_text(json.dumps({"pid": os.getpid(), "epoch": epoch,
                                   "heartbeat_at": mod.time.time() - heartbeat_age_s}),
                       encoding="utf-8")
    return lockf


def test_watcher_stale_heartbeat_is_taken_over(monkeypatch, tmp_path, capsys):
    # WHY (FW v15 §3.3/§3.5, replaces test_watcher_yield_expired_proceeds):
    # the deleted 7200s yield let one stuck writer become TWO writers. A
    # contender now takes over once the holder's heartbeat is stale > 30s and
    # PROCEEDS to open the DB - it never waits out a 2-hour window.
    mod = load_watcher()
    import clm_lib.interactive_hold as gate
    monkeypatch.setattr(sys, "argv", ["watcher", "--db", str(tmp_path / "never.db")])
    monkeypatch.setattr(gate, "active", lambda: False)
    lockf = _seed_live_holder(monkeypatch, tmp_path, mod, heartbeat_age_s=10000)
    connected = []

    def _fail_connect(*a, **k):
        connected.append(a)
        raise RuntimeError("PROCEEDED_PAST_LEASE")

    monkeypatch.setattr(mod.sqlite3, "connect", _fail_connect)
    with pytest.raises(RuntimeError, match="PROCEEDED_PAST_LEASE"):
        mod.main()
    assert connected, "a stale heartbeat must not block the next run"
    audit = (tmp_path / "locks" / "runlock_audit.log").read_text(encoding="utf-8")
    assert "stale_heartbeat" in audit, "takeover must be the validated-stale path"
    assert lockf.read_text(encoding="utf-8").startswith("%d|" % os.getpid())


def test_watcher_fresh_heartbeat_yields(monkeypatch, tmp_path, capsys):
    # WHY (replaces test_watcher_yield_under_cap): a LIVE holder with a fresh
    # heartbeat is never bypassed. The contender defers with exit 75 (runner
    # reports DEFERRED, not failure) and opens no DB - single writer stays one.
    mod = load_watcher()
    import clm_lib.interactive_hold as gate
    monkeypatch.setattr(sys, "argv", ["watcher", "--db", str(tmp_path / "never.db")])
    monkeypatch.setattr(gate, "active", lambda: False)
    _seed_live_holder(monkeypatch, tmp_path, mod, heartbeat_age_s=0)
    monkeypatch.setattr(mod.sqlite3, "connect",
                        lambda *a, **k: pytest.fail("live holder bypassed"))
    assert mod.main() == 75
    result = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert result["skipped_overlap"] is True
    assert result["error_name"] == "WATCHER_OVERLAP_DEFERRED"


def test_inventory_budget_marks_partial_and_preserves_rows(watcher_case, monkeypatch):
    mod, conn, db, root, row = watcher_case
    (root/"one.txt").write_text("one")
    monkeypatch.setattr(mod, "_budget_exhausted", lambda: True)
    monkeypatch.setattr(mod, "ensure_schema", lambda _: None)
    monkeypatch.setattr(mod, "soft_delete_source", lambda *a: pytest.fail("partial inventory deleted data"))
    monkeypatch.setattr(mod, "apply_ttl", lambda *a: pytest.fail("partial inventory purged data"))
    monkeypatch.setattr(mod, "run_maintenance_purges", lambda *a: pytest.fail("budget ran maintenance"))
    out = mod.watch_folder(conn, (*row[:5], 24, *row[6:]), False, main_db_path=db)
    assert out["budget_exhausted"]
    assert any("inventory" in error and "budget" in error for error in out["errors"])
