"""A crashed reader cannot inherit another reader's TTL or write without its lock."""
import json

import pytest

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bin"))
from clm_lib import interactive_hold as hold  # noqa: E402


@pytest.mark.parametrize("operation", ["hold", "refresh", "release", "mark_writer_busy", "mark_writer_idle", "clear_writer_idle"])
def test_lock_failure_never_rewrites_gate(tmp_path, monkeypatch, operation):
    # Lock failure is fail-LOUD: the caller must learn it holds nothing (the HTTP
    # hold then answers degraded), and the gate bytes stay exactly as they were.
    path = tmp_path / "gate.json"
    owner = hold.hold("owner", path)
    before = path.read_bytes()
    def denied(*_a, **_k):
        raise PermissionError("lock denied")
    monkeypatch.setattr(hold, "_acquire_file_lock", denied)
    with pytest.raises(PermissionError):
        if operation == "hold":
            hold.hold("intruder", path)
        elif operation in ("refresh", "release"):
            getattr(hold, operation)(owner, path=path)
        else:
            getattr(hold, operation)(path=path)
    assert path.read_bytes() == before


def test_crashed_holder_does_not_inherit_other_holder_refresh(tmp_path, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(hold.time, "time", lambda: clock[0])
    monkeypatch.setattr(hold, "_ttl", lambda: 15)
    path = tmp_path / "gate.json"
    dead = hold.hold("crashed", path)
    clock[0] = 1005
    live = hold.hold("active", path)
    clock[0] = 1016
    hold.refresh(live, path=path)
    assert dead not in hold._read(path)["holders"]
    hold.release(live, path=path)
    assert not hold.active(path)


@pytest.mark.parametrize("operation", ["refresh", "release"])
def test_foreign_or_empty_holder_cannot_extend_gate(tmp_path, monkeypatch, operation):
    clock = [1000.0]
    monkeypatch.setattr(hold.time, "time", lambda: clock[0])
    path = tmp_path / "gate.json"
    hold.hold("owner", path)
    before = path.read_bytes()
    clock[0] += 10
    for identity in ("", "foreign"):
        getattr(hold, operation)(identity, path=path)
    assert path.read_bytes() == before


@pytest.mark.parametrize("until", [float("inf"), float("nan"), "broken", True])
def test_invalid_expiry_cannot_hold_writers_forever(tmp_path, until):
    path = tmp_path / "gate.json"
    path.write_text(json.dumps({"until": until}), encoding="utf-8")
    assert hold.active(path, now=0) is False


def test_gate_publication_is_flushed_before_replace(tmp_path, monkeypatch):
    path = tmp_path / "gate.json"
    fsyncs = []
    original = hold.os.fsync
    def record(fd):
        fsyncs.append(fd)
        return original(fd)
    monkeypatch.setattr(hold.os, "fsync", record)
    hold.hold("reader", path)
    assert fsyncs
