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


def test_watcher_yield_expired_proceeds(monkeypatch, tmp_path, capsys):
    mod = load_watcher()
    import clm_lib.runlock as locks
    import clm_lib.interactive_hold as gate
    monkeypatch.setenv("CLM_WATCHER_YIELD_MAX_SEC", "7200")
    monkeypatch.setattr(sys, "argv", ["watcher", "--repair-missing-sources", "--db", str(tmp_path/"never.db")])
    _lockf = tmp_path/"watcher.lock"
    _lockf.write_text("%d|%f" % (os.getpid(), mod.time.time()))
    monkeypatch.setattr(locks, "acquire_singleton_lock", lambda *a: str(_lockf))
    monkeypatch.setattr(locks, "foreign_writer_running", lambda *a: "distill (pid=123)")
    monkeypatch.setattr(locks, "_lock_path", lambda *a: str(tmp_path/"watcher.lock"))
    monkeypatch.setattr(gate, "active", lambda: False)
    (tmp_path/"folder_watcher_yield_since").write_text(str(mod.time.time()-10000))
    _connected = []
    def _fail_connect(*a, **k):
        _connected.append(a)
        raise RuntimeError("PROCEEDED_PAST_YIELD")
    monkeypatch.setattr(mod.sqlite3, "connect", _fail_connect)
    with pytest.raises(RuntimeError, match="PROCEEDED_PAST_YIELD"):
        mod.main()
    result = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert result["yield_expired"] is True and result["blocked_by"] == "distill (pid=123)"
    assert "stage" not in result, "must be the main yield block, not maintenance_purges"
    assert _connected, "main() must proceed past an expired yield"


def test_watcher_yield_under_cap(monkeypatch, tmp_path, capsys):
    mod = load_watcher()
    import clm_lib.runlock as locks
    import clm_lib.interactive_hold as gate
    monkeypatch.setenv("CLM_WATCHER_YIELD_MAX_SEC", "7200")
    monkeypatch.setattr(sys, "argv", ["watcher", "--repair-missing-sources", "--db", str(tmp_path/"never.db")])
    _lockf = tmp_path/"watcher.lock"
    _lockf.write_text("%d|%f" % (os.getpid(), mod.time.time()))
    monkeypatch.setattr(locks, "acquire_singleton_lock", lambda *a: str(_lockf))
    monkeypatch.setattr(locks, "foreign_writer_running", lambda *a: "distill (pid=123)")
    monkeypatch.setattr(locks, "_lock_path", lambda *a: str(tmp_path/"watcher.lock"))
    monkeypatch.setattr(gate, "active", lambda: False)
    (tmp_path/"folder_watcher_yield_since").write_text(str(mod.time.time()))
    monkeypatch.setattr(mod.sqlite3, "connect", lambda *a, **k: pytest.fail("busy writer bypassed"))
    assert mod.main() == 0
    result = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert result["yielded"] is True and result["blocked_by"] == "distill (pid=123)"
    assert "stage" not in result, "must be the main yield block, not maintenance_purges"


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
