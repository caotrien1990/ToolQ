"""WHY: an interrupted lock publisher must never leave a PID-less public lock."""
import json
import os
from pathlib import Path
import pytest
from test_tq11_ds07_callers import _load


def core():
    return _load("reaudit_atomic_qsleep", "qsleep/controller/qsleep_core.py")


def test_complete_identity_is_durable_before_exclusive_publication(tmp_path, monkeypatch):
    mod = core()
    real_link, real_sync = os.link, os.fsync
    events = []
    def sync(fd):
        real_sync(fd)
        events.append("synced")
    def publish(src, dest):
        assert events == ["synced"]
        assert not Path(dest).exists()
        data = json.loads(Path(src).read_text(encoding="utf-8"))
        assert data["pid"] == os.getpid() and data["owner_token"] and data["written_at"] > 0
        events.append("published")
        real_link(src, dest)
    monkeypatch.setattr(mod.os, "fsync", sync)
    monkeypatch.setattr(mod.os, "link", publish)
    mod.write_lock(str(tmp_path))
    assert events == ["synced", "published"]
    assert mod.remove_lock(str(tmp_path))


@pytest.mark.parametrize("fault", [OSError("disk full"), KeyboardInterrupt()])
def test_failed_write_never_publishes_empty_lock(tmp_path, monkeypatch, fault):
    mod = core()
    def fail(fd):
        raise fault
    monkeypatch.setattr(mod.os, "fsync", fail)
    with pytest.raises(type(fault)):
        mod.write_lock(str(tmp_path))
    assert not (tmp_path / "qsleep.lock").exists()
    assert not mod._LOCK_CLAIMS
    assert list(tmp_path.iterdir()) == []


def test_unsupported_atomic_publication_fails_closed(tmp_path, monkeypatch):
    mod = core()
    def fail(*args):
        raise OSError("hard links unavailable")
    monkeypatch.setattr(mod.os, "link", fail)
    with pytest.raises(OSError, match="hard links unavailable"):
        mod.write_lock(str(tmp_path))
    assert not (tmp_path / "qsleep.lock").exists()
    assert not mod._LOCK_CLAIMS
    assert list(tmp_path.iterdir()) == []


def test_existing_unknown_owner_is_never_overwritten(tmp_path):
    mod = core()
    target = tmp_path / "qsleep.lock"
    target.write_bytes(b"unknown-owner")
    with pytest.raises(FileExistsError):
        mod.write_lock(str(tmp_path))
    assert target.read_bytes() == b"unknown-owner"
    assert not mod._LOCK_CLAIMS
    assert list(tmp_path.iterdir()) == [target]


def test_concurrent_claimers_publish_exactly_one_complete_owner(tmp_path):
    import concurrent.futures
    import threading
    mod = core()
    ready = threading.Barrier(2)
    def claim():
        ready.wait(3)
        try:
            mod.write_lock(str(tmp_path))
        except FileExistsError:
            return False
        return True
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(lambda _: claim(), range(2)))
    assert sorted(outcomes) == [False, True]
    target = tmp_path / "qsleep.lock"
    data = json.loads(target.read_text(encoding="utf-8"))
    assert mod._LOCK_CLAIMS[str(target.resolve())] == (data["pid"], data["owner_token"])
    assert mod.remove_lock(str(tmp_path))


def test_temp_collision_preserves_the_file_we_did_not_create(tmp_path, monkeypatch):
    """WHY: a failed exclusive temp open grants no cleanup ownership."""
    import uuid
    from types import SimpleNamespace
    mod = core()
    monkeypatch.setattr(uuid, "uuid4", lambda: SimpleNamespace(hex="collision"))
    foreign = tmp_path / "qsleep.lock.collision.tmp"
    foreign.write_bytes(b"belongs-to-another-publisher")
    with pytest.raises(FileExistsError):
        mod.write_lock(str(tmp_path))
    assert foreign.read_bytes() == b"belongs-to-another-publisher"
    assert not (tmp_path / "qsleep.lock").exists()
