# pyright: reportArgumentType=false, reportAttributeAccessIssue=false, reportOptionalMemberAccess=false
"""Pause replacement must preserve old state when persistence fails."""
import importlib.util
import json
import os
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def pause(tmp_path):
    spec = importlib.util.spec_from_file_location("pause_durability_test", ROOT / "bin/clm_lib/routes_write.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    from datetime import datetime, timezone
    mod.datetime, mod.timezone = datetime, timezone
    mod.HOME = tmp_path
    path = tmp_path / "qsleep/ledger/qnight_pause.json"
    return mod, path


def test_pause_creates_parent_and_valid_document(pause):
    mod, path = pause
    assert mod._write_qnight_pause("test-source") is True
    assert json.loads(path.read_text())["source"] == "test-source"


def test_fsync_precedes_atomic_replace(pause, monkeypatch):
    mod, path = pause
    path.parent.mkdir(parents=True)
    path.write_text('{"source":"old"}')
    events = []
    sync, replace = os.fsync, os.replace
    def observed_sync(fd):
        events.append("fsync")
        sync(fd)
    def observed_replace(src, dst):
        assert events == ["fsync"]
        assert Path(src).parent == path.parent
        assert json.loads(Path(src).read_text())["source"] == "new"
        assert json.loads(path.read_text())["source"] == "old"
        events.append("replace")
        replace(src, dst)
    monkeypatch.setattr(os, "fsync", observed_sync)
    monkeypatch.setattr(os, "replace", observed_replace)
    assert mod._write_qnight_pause("new")
    assert events == ["fsync", "replace"]
    assert json.loads(path.read_text())["source"] == "new"


@pytest.mark.parametrize("failure", ["fsync", "replace"])
@pytest.mark.parametrize("existing", [False, True])
def test_failed_persistence_preserves_previous_pause(pause, monkeypatch, failure, existing):
    mod, path = pause
    path.parent.mkdir(parents=True)
    if existing:
        path.write_bytes(b'{"source":"old"}')
    def fail(*args, **kwargs):
        raise OSError("injected persistence failure")
    monkeypatch.setattr(os, failure, fail)
    assert mod._write_qnight_pause("new") is False
    assert path.exists() is existing
    if existing:
        assert path.read_bytes() == b'{"source":"old"}'
    assert list(path.parent.iterdir()) == ([path] if existing else [])
