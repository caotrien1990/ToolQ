"""FW v15 §2/§4/§5/§8: --job dispatch, the wedge gate, and the queue handoff.

WHY: the plan's safety rests on three claims that are invisible in a code read -
an unknown --job is a USAGE error (never a silent monolith fall-through),
CLM_TEST_WEDGE_SLEEP_SEC is never even READ without --test-wedge, and Job 1
submits queue rows without ingesting content while Job 2 is the only job that
consumes them. Each is asserted here against the real entry points.
"""
import argparse
import json
import sqlite3
import sys
from pathlib import Path

import pytest

from test_folder_watcher_regressions import create_db, load_watcher

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
from clm_lib import input_pipeline as ip  # noqa: E402
from clm_lib import runlock  # noqa: E402


def _args(**kw):
    base = dict(db="unused.db", dry_run=False, full_rescan=False, job="",
                zone="", repair_missing_sources=False, repair_limit=1000,
                resubmit_job="", test_wedge=False)
    base.update(kw)
    return argparse.Namespace(**base)


def _last_json(capsys):
    return json.loads(capsys.readouterr().out.splitlines()[-1])


def test_unknown_job_is_a_usage_error(monkeypatch):
    mod = load_watcher()
    monkeypatch.setattr(sys, "argv", ["watcher", "--job", "bogus"])
    with pytest.raises(SystemExit) as exc:
        mod.main()
    assert exc.value.code == 2, "an unknown --job must exit non-zero with usage"


def test_full_rescan_requires_inventory_job(monkeypatch):
    mod = load_watcher()
    monkeypatch.setattr(sys, "argv", ["watcher", "--full-rescan"])
    with pytest.raises(SystemExit) as exc:
        mod.main()
    assert exc.value.code == 2


def test_inventory_job_without_contract_fails_loud(monkeypatch, capsys):
    # WHY: Job 1 has no legacy fallback - with the contract off watch_folder
    # would ingest content directly, which §4 forbids. It must refuse, not run.
    mod = load_watcher()
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setattr(mod.sqlite3, "connect",
                        lambda *a, **k: pytest.fail("contract-off inventory opened a DB"))
    assert mod.run_inventory_job(_args(job="inventory")) == 1
    assert _last_json(capsys)["error_name"] == "WATCHER_INVENTORY_CONTRACT_OFF"


def test_processor_job_refuses_dry_run(monkeypatch, capsys):
    mod = load_watcher()
    assert mod.run_processor_job(_args(job="processor", dry_run=True)) == 1
    assert _last_json(capsys)["error_name"] == "WATCHER_PROCESSOR_DRY_RUN_UNSUPPORTED"


def test_resubmit_dispatches_before_the_interactive_hold(monkeypatch):
    mod = load_watcher()
    import clm_lib.interactive_hold as gate
    seen = []
    monkeypatch.setattr(mod, "_resubmit_admin", lambda args: seen.append(args.resubmit_job) or 0)
    monkeypatch.setattr(gate, "active", lambda: pytest.fail("hold swallowed an operator retry"))
    monkeypatch.setattr(sys, "argv", ["watcher", "--resubmit-job", "job-123"])
    assert mod.main() == 0
    assert seen == ["job-123"]


class _RecordingEnviron(dict):
    def __init__(self, real):
        super().__init__(real)
        self.reads = []

    def get(self, key, default=None):
        self.reads.append(key)
        return super().get(key, default)

    def __getitem__(self, key):
        self.reads.append(key)
        return super().__getitem__(key)


@pytest.mark.parametrize("armed", [False, True])
def test_wedge_env_is_read_only_with_the_flag(monkeypatch, capsys, armed):
    # WHY (§8/w_07:42-48): a stray machine-env CLM_TEST_WEDGE_SLEEP_SEC must not
    # be able to wedge a scheduled run. Without --test-wedge the variable is
    # never read and never acted on; Task Scheduler never passes the flag.
    import os
    mod = load_watcher()
    rec = _RecordingEnviron(os.environ)
    rec["CLM_TEST_WEDGE_SLEEP_SEC"] = "5"
    rec["CLM_INPUT_CONTRACT"] = "0"
    monkeypatch.setattr(mod.os, "environ", rec)
    monkeypatch.setattr(mod, "_TEST_WEDGE_ARMED", False)
    monkeypatch.setattr(mod, "_TEST_WEDGE_SEC", 0.0)
    argv = ["watcher", "--job", "inventory"]
    if armed:
        argv.append("--test-wedge")
    monkeypatch.setattr(sys, "argv", argv)
    assert mod.main() == 1  # contract off: stops before any lease or DB work
    assert ("CLM_TEST_WEDGE_SLEEP_SEC" in rec.reads) is armed
    assert mod._TEST_WEDGE_ARMED is armed
    if armed:
        assert mod._TEST_WEDGE_SEC == 5.0
        slept = []
        monkeypatch.setattr(mod.time, "sleep", lambda s: slept.append(s))
        mod._maybe_test_wedge()
        assert slept == [5.0]
    else:
        slept = []
        monkeypatch.setattr(mod.time, "sleep", lambda s: slept.append(s))
        mod._maybe_test_wedge()
        assert slept == [], "an unarmed wedge must be inert"


@pytest.fixture
def watcher_home(monkeypatch, tmp_path):
    """Isolate every runtime path: locks, sidecars, markers, last_run, log."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "1")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_VISION_INGEST", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    db = tmp_path / "librarian.db"
    conn = create_db(db)
    ip.apply_schema(conn)
    # The ingest arm validates the zone against the zones table (routes_write
    # ZoneNotFound); ensure_schema creates it but never seeds it, so the
    # built-in row is inserted here like every other ingest test does.
    conn.execute("INSERT OR IGNORE INTO zones(name, created_at) "
                 "VALUES('Z1','2026-01-01T00:00:00+00:00')")
    root = tmp_path / "docs"
    root.mkdir()
    conn.execute("INSERT INTO watched_folders VALUES(?,?,?,?,?,?,?,?)",
                 (str(root), str(db), "Z1", None, 1, None, "", None))
    conn.commit()
    conn.close()
    monkeypatch.setattr(mod, "MAIN_DB", db)
    return mod, db, root


def test_inventory_job_submits_only_and_writes_the_pass_marker(watcher_home, capsys):
    # WHY (§4/§5): Job 1 is a PRODUCER. It must leave a queued row stamped with
    # the pass_id, insert no content, and write the marker whose item_count
    # counts non-duplicate submits - the number the collapse rule compares
    # against COLLAPSE_Q_MAX.
    mod, db, root = watcher_home
    (root / "a.txt").write_text("valuable material", encoding="utf-8")
    assert mod.run_inventory_job(_args(db=str(db), job="inventory")) == 0
    out = _last_json(capsys)
    assert out["job"] == "inventory" and out["ok"] is True
    assert out["submitted"] == 1 and out["rejected"] == 0
    assert out["marker_written"] is True
    marker = json.loads((Path(mod._HERE) / ("pass_%s.json" % out["pass_id"])).read_text(encoding="utf-8"))
    assert marker["item_count"] == 1 and marker["rejected_count"] == 0
    assert isinstance(marker["completed_at"], float)
    check = sqlite3.connect(db)
    try:
        rows = check.execute("SELECT state, body_json FROM input_requests").fetchall()
        assert [r[0] for r in rows] == ["queued"], "Job 1 must leave the row for Job 2"
        assert json.loads(rows[0][1]).get("pass_id") == out["pass_id"]
        assert check.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 0, \
            "Job 1 must never ingest content"
    finally:
        check.close()


def test_second_inventory_pass_is_a_no_op_diff(watcher_home, capsys):
    # WHY (§4): per-cycle cost is O(diff). An unchanged folder submits nothing
    # and a pass with zero submits still writes its marker (item_count 0).
    mod, db, root = watcher_home
    (root / "a.txt").write_text("valuable material", encoding="utf-8")
    assert mod.run_inventory_job(_args(db=str(db), job="inventory")) == 0
    first = _last_json(capsys)
    assert mod.run_inventory_job(_args(db=str(db), job="inventory")) == 0
    second = _last_json(capsys)
    assert second["submitted"] == 0
    check = sqlite3.connect(db)
    try:
        assert check.execute("SELECT COUNT(*) FROM input_requests").fetchone()[0] == 1
    finally:
        check.close()
    assert first["pass_id"] != second["pass_id"]


def test_processor_job_consumes_the_queue(watcher_home, capsys):
    # WHY (§5): Job 2 is the only consumer. The handoff must complete the row
    # Job 1 left and insert the content exactly once.
    mod, db, root = watcher_home
    (root / "a.txt").write_text("valuable material", encoding="utf-8")
    assert mod.run_inventory_job(_args(db=str(db), job="inventory")) == 0
    _last_json(capsys)
    assert mod.run_processor_job(_args(db=str(db), job="processor")) == 0
    out = _last_json(capsys)
    assert out["job"] == "processor" and out["ok"] is True
    assert out["claimed"] == 1 and out["processed"] == 1
    check = sqlite3.connect(db)
    try:
        assert check.execute("SELECT state FROM input_requests").fetchall() == [("done",)]
        assert check.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] >= 1
    finally:
        check.close()
