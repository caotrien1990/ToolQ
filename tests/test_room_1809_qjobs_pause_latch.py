# pyright: reportAttributeAccessIssue=false
"""Room 1809: /qjobs/pause publishes its latch through the one atomic writer.

The handler read qnight_pause.json, then wrote it with Path.write_text. A
ui_pause landing between the read and the write was replaced by
a_council_auto, and auto-resume (only_source=a_council_auto) then deleted it:
a manual pause silently cleared. The race is injected at the ledger mkdir,
which both the old handler and _write_qnight_pause call before publishing.
"""
from __future__ import annotations

import datetime as _dt
import importlib.util
import json
import pathlib
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
REL = "bin/clm_lib/routes_write.py"


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.HOME = None
    mod.datetime = _dt.datetime
    mod.timezone = _dt.timezone
    mod._bind_api_globals = lambda: None
    return mod


# The control must reproduce the PRE-FIX handler. Reading it from a moving HEAD
# inverts the control the moment the fix lands, so pin the immutable commit that
# still carries the read-then-write_text race.
PRE_FIX_REV = "8e1b22e934f13445bd2f12dc5d73cff2751a01f7"


def _pre_fix_copy(tmp_path: Path) -> Path:
    out = subprocess.run(["git", "show", f"{PRE_FIX_REV}:{REL}"], cwd=ROOT,
                         capture_output=True)
    if out.returncode != 0 or not out.stdout:
        pytest.skip("pre-fix blob unavailable: %s:%s" % (PRE_FIX_REV[:7], REL))
    path = tmp_path / "routes_write_pre_fix.py"
    path.write_bytes(out.stdout)
    return path


def _race_ui_pause_at_mkdir(monkeypatch, pause: Path):
    """A ui_pause lands the moment the handler prepares the ledger dir."""
    real_mkdir = pathlib.Path.mkdir
    fired = []

    def mkdir(self, *args, **kwargs):
        real_mkdir(self, *args, **kwargs)
        if Path(self) == pause.parent and not fired:
            fired.append(True)
            pause.write_text(json.dumps({"source": "ui_pause", "paused_at": "manual"}),
                             encoding="utf-8")
    monkeypatch.setattr(pathlib.Path, "mkdir", mkdir)
    return fired


def _source(pause: Path) -> str:
    return json.loads(pause.read_text(encoding="utf-8"))["source"]


def test_pre_fix_handler_lets_auto_replace_a_racing_manual_pause(tmp_path, monkeypatch):
    """Positive control: the pre-fix's read-then-write_text loses the manual pause."""
    # The copy lives outside bin/, so its own _BIN bootstrap cannot find bin/.
    monkeypatch.syspath_prepend(str(ROOT / "bin"))
    mod = _load("qjobs_latch_pre_fix", _pre_fix_copy(tmp_path))
    mod.HOME = tmp_path
    pause = tmp_path / "qsleep" / "ledger" / "qnight_pause.json"
    fired = _race_ui_pause_at_mkdir(monkeypatch, pause)
    out = mod.handle_qjobs_pause({"source": "a_council_auto"})
    assert fired
    assert out["ok"] is True
    assert _source(pause) == "a_council_auto"
    assert mod.handle_qjobs_resume({"only_source": "a_council_auto"})["resumed"] is True
    assert not pause.exists()


def test_auto_cannot_replace_a_manual_pause_that_lands_mid_request(tmp_path, monkeypatch):
    mod = _load("qjobs_latch_live", ROOT / REL)
    mod.HOME = tmp_path
    pause = tmp_path / "qsleep" / "ledger" / "qnight_pause.json"
    fired = _race_ui_pause_at_mkdir(monkeypatch, pause)
    out = mod.handle_qjobs_pause({"source": "a_council_auto"})
    assert fired
    assert out["ok"] is True
    assert out["kept_source"] == "ui_pause"
    assert _source(pause) == "ui_pause"
    kept = mod.handle_qjobs_resume({"only_source": "a_council_auto"})
    assert kept["resumed"] is False
    assert _source(pause) == "ui_pause"


def test_auto_keeps_an_unreadable_latch(tmp_path, monkeypatch):
    """An unreadable pause is not the auto source's to take over, so auto-resume
    cannot clear it either; a manual resume still can."""
    mod = _load("qjobs_latch_corrupt", ROOT / REL)
    mod.HOME = tmp_path
    from clm_lib import qnight_control
    launches = []

    def ensure_resident(home, code_root, env):
        # Manual resume also wakes the resident. This latch unit test must never
        # leave a real background process running against its temporary HOME.
        launches.append((home, code_root, env))
        return {"ok": True, "started": False}

    monkeypatch.setattr(qnight_control, "ensure_resident", ensure_resident)
    monkeypatch.setattr(mod, "_qnight_spawn_env", lambda: ("local", {}, True))
    pause = tmp_path / "qsleep" / "ledger" / "qnight_pause.json"
    pause.parent.mkdir(parents=True)
    pause.write_text("", encoding="utf-8")
    out = mod.handle_qjobs_pause({"source": "a_council_auto"})
    assert out["ok"] is True
    assert out["kept_source"] == "unreadable"
    assert pause.read_text(encoding="utf-8") == ""
    assert mod.handle_qjobs_resume({"only_source": "a_council_auto"})["resumed"] is False
    assert launches == []
    resumed = mod.handle_qjobs_resume({})
    assert resumed["ok"] is True and resumed["resumed"] is True
    assert resumed["wake_queued"] is True and resumed["resume_token"]
    assert launches == [(tmp_path, mod._CODE_ROOT, {})]


def test_manual_pause_replaces_auto_and_auto_refresh_keeps_one_owner(tmp_path):
    mod = _load("qjobs_latch_owner", ROOT / REL)
    mod.HOME = tmp_path
    pause = tmp_path / "qsleep" / "ledger" / "qnight_pause.json"
    first = mod.handle_qjobs_pause({"source": "a_council_auto"})
    assert first["source"] == "a_council_auto"
    again = mod.handle_qjobs_pause({"source": "a_council_auto"})
    assert again == first
    assert mod.handle_qjobs_pause({"source": "ui_pause"})["source"] == "ui_pause"
    assert _source(pause) == "ui_pause"
    leftovers = [p.name for p in pause.parent.iterdir() if p.name != pause.name]
    assert leftovers == []


def test_publish_failure_is_reported_not_claimed(tmp_path, monkeypatch):
    mod = _load("qjobs_latch_fail", ROOT / REL)
    mod.HOME = tmp_path
    monkeypatch.setattr(mod, "_write_qnight_pause", lambda *a, **kw: False)
    out = mod.handle_qjobs_pause({"source": "ui_pause"})
    assert out["ok"] is False
    assert out["error_name"] == "PAUSE_WRITE_FAILED"
