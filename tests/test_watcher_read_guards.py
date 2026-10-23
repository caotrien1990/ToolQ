from __future__ import annotations

import importlib.util
import os
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "bin" / "clm_folder_watcher.py"


def load_watcher():
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_guards_test", MODULE_PATH
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def watcher():
    return load_watcher()


# WHY: 673 empty rows were ingested as real turns. An empty file carries no
# knowledge; skipping it is never data loss.
def test_empty_file_skipped(watcher, tmp_path):
    p = tmp_path / "empty.txt"
    p.write_bytes(b"")
    st = p.stat()
    counter, _detail = watcher._guard_skip_reason(str(p), st.st_mtime, st.st_size)
    assert counter == "guard_skipped_empty"


def test_nonempty_old_file_not_skipped(watcher, tmp_path):
    p = tmp_path / "old.txt"
    p.write_bytes(b"hello")
    st = p.stat()
    old = time.time() - 3600
    os.utime(p, (old, old))
    assert watcher._guard_skip_reason(str(p), old, st.st_size) is None


# WHY: ingesting a file mid-write stores a truncated turn that can never be
# distinguished from the real content later. The 10-minute cycle re-evaluates
# the file once it settles.
def test_fresh_mtime_skipped(watcher, tmp_path):
    p = tmp_path / "fresh.txt"
    p.write_bytes(b"partial")
    st = p.stat()
    counter, detail = watcher._guard_skip_reason(
        str(p), time.time() - 10, st.st_size
    )
    assert counter == "guard_skipped_fresh_mtime"
    assert "10" in detail or "mtime" in detail


def test_unparseable_mtime_fails_safe(watcher, tmp_path):
    # WHY: when we cannot tell how old the file is, skipping is the safe
    # direction -- a later cycle retries.
    counter, _d = watcher._guard_skip_reason("x", "bogus", 10)
    assert counter == "guard_skipped_fresh_mtime"


def test_fresh_threshold_env_override(watcher, monkeypatch):
    # WHY: operators need a knob without editing code; a bad value must not
    # disable the guard silently.
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "5")
    assert watcher._watcher_fresh_mtime_sec() == 5.0
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "bogus")
    assert watcher._watcher_fresh_mtime_sec() == 60.0


# WHY: a file that grows between scan and read-end would ingest a torn
# chunk. Skipping lets the next cycle ingest the settled version.
def test_changed_during_read_detected(watcher, tmp_path):
    p = tmp_path / "grow.txt"
    p.write_bytes(b"abc")
    st = p.stat()
    with p.open("ab") as fh:
        fh.write(b"def")
    assert watcher._file_changed_during_read(str(p), st.st_mtime, st.st_size)


def test_unchanged_file_passes(watcher, tmp_path):
    p = tmp_path / "stable.txt"
    p.write_bytes(b"abc")
    st = p.stat()
    assert not watcher._file_changed_during_read(str(p), st.st_mtime, st.st_size)


def test_vanished_file_counts_as_changed(watcher, tmp_path):
    p = tmp_path / "gone.txt"
    p.write_bytes(b"abc")
    st = p.stat()
    p.unlink()
    assert watcher._file_changed_during_read(str(p), st.st_mtime, st.st_size)


# WHY: errors="replace" silently ingested mojibake as real points. Strict
# decoding with an explicit codec list either yields real text or skips.
def test_decode_utf8_sig_strips_bom(watcher):
    assert watcher._decode_text_bytes(b"\xef\xbb\xbfhello") == "hello"


def test_decode_cp1252_fallback(watcher):
    # \xe9 is invalid UTF-8 but valid cp1252 (e-acute): legacy Windows text
    # must stay ingestible, not silently dropped.
    assert watcher._decode_text_bytes(b"caf\xe9") == "caf\u00e9"


def test_decode_undecodable_returns_none(watcher):
    # \x81 is undefined in cp1252 and invalid in UTF-8: nothing honest to
    # decode to, so skip instead of ingesting replacement-char garbage.
    assert watcher._decode_text_bytes(b"\x81\xff\xfe binary \x00 junk") is None


def test_read_file_undecodable_reports_skip(watcher, tmp_path):
    # WHY: the caller must distinguish "skip (undecodable)" from "I/O
    # error" to count them separately; both keep existing rows.
    p = tmp_path / "bad.txt"
    p.write_bytes(b"\x81\xff\xfe binary \x00 junk")
    notes: list = []
    assert watcher._read_file(str(p), on_skip=notes.append) is None
    assert notes == ["undecodable"]


def test_read_file_normal_text_unchanged(watcher, tmp_path):
    p = tmp_path / "ok.txt"
    p.write_bytes("ti\u1ebfng vi\u1ec7t".encode("utf-8"))
    assert watcher._read_file(str(p)) == "ti\u1ebfng vi\u1ec7t"


# WHY: acquire_singleton_lock() fail-opens on OSError (returns a path without
# creating the lockfile). Two processes that both fail open ran the watcher
# concurrently (incident 2026-08-21). The watcher must verify ownership and
# refuse instead of repeating it.
def test_verify_own_lock_accepts_self(watcher, tmp_path):
    lock = tmp_path / "q_runlock_folder_watcher.lock"
    lock.write_text(f"{os.getpid()}|{int(time.time())}", encoding="utf-8")
    assert watcher._verify_own_singleton_lock(str(lock))


def test_verify_own_lock_rejects_other_pid(watcher, tmp_path):
    lock = tmp_path / "q_runlock_folder_watcher.lock"
    lock.write_text("42424242|1700000000", encoding="utf-8")
    assert not watcher._verify_own_singleton_lock(str(lock))


def test_verify_own_lock_rejects_missing_and_garbled(watcher, tmp_path):
    assert not watcher._verify_own_singleton_lock(str(tmp_path / "nope.lock"))
    bad = tmp_path / "bad.lock"
    bad.write_text("not-a-pid", encoding="utf-8")
    assert not watcher._verify_own_singleton_lock(str(bad))


def test_decode_normalizes_crlf(watcher, tmp_path):
    # WHY: the old text-mode read applied universal newlines. If binary-mode
    # decoding kept \r\n, every Windows file would get a different chunk
    # text and content_hash than the rows ingested by the old code, silently
    # breaking dedup and re-ingesting the whole corpus.
    p = tmp_path / "crlf.txt"
    p.write_bytes(b"line1\r\nline2\rline3\n")
    assert watcher._read_file(str(p)) == "line1\nline2\nline3\n"
