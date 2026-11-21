"""WHY: corrupt saved models must not silently select a different provider model."""
import io
import json
import os
import urllib.request
from pathlib import Path

import pytest
from clm_lib import routes_read
from test_http_prefs_1909 import load_pref
from test_ask_conflict_surfacing import isolated_ask as isolated_ask


@pytest.fixture
def pref_file(tmp_path):
    target = tmp_path / "qsleep/ledger/ask_pref.json"
    target.parent.mkdir(parents=True)
    return target, load_pref(tmp_path)["handle_ask_pref"]


@pytest.mark.parametrize("raw", [b"{", b"[]", b"null", b"\xff"])
@pytest.mark.parametrize("body", [{}, {"api_model": "replacement"}])
def test_corrupt_pref_is_loud_and_never_overwritten(pref_file, raw, body):
    target, handle = pref_file
    target.write_bytes(raw)
    result = handle(body)
    assert result["ok"] is False and result["error_name"] == "ASK_PREF_INVALID"
    assert "ask_pref.json" in result["error"]
    assert target.read_bytes() == raw
    assert list(target.parent.iterdir()) == [target]


def test_missing_pref_keeps_defaults_and_first_save_needs_no_backup(pref_file):
    target, handle = pref_file
    assert handle({}) == dict(ok=True, result="ask_pref", api_model="", cli_model="", last_backend="auto")
    assert handle({"api_model": "first"})["ok"]
    assert json.loads(target.read_bytes())["api_model"] == "first"
    assert list(target.parent.iterdir()) == [target]


def test_backup_is_exact_and_published_before_pref_replacement(pref_file, monkeypatch):
    target, handle = pref_file
    original = b'{\r\n  "api_model": "old", "cli_model": "keep"\r\n}\r\n'
    target.write_bytes(original)
    backup = target.with_suffix(".json.bak")
    replace = os.replace
    events = []

    def observe(src, dst):
        events.append(Path(dst).name)
        if Path(dst) == target:
            assert backup.read_bytes() == original
            assert target.read_bytes() == original
        replace(src, dst)

    monkeypatch.setattr(os, "replace", observe)
    assert handle({"api_model": "new"})["ok"]
    assert events[-2:] == [backup.name, target.name]
    assert backup.read_bytes() == original
    assert json.loads(target.read_bytes()) == dict(api_model="new", cli_model="keep", last_backend="auto")
    assert not list(target.parent.glob(".ask_pref.*.tmp"))


def test_backup_failure_prevents_primary_overwrite(pref_file, monkeypatch):
    target, handle = pref_file
    original = b'{"api_model": "old"}'
    target.write_bytes(original)
    real_replace = os.replace

    def fail_backup(src, dst):
        if Path(dst) == target.with_suffix(".json.bak"):
            raise PermissionError("backup blocked")
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", fail_backup)
    result = handle({"api_model": "new"})
    assert result["ok"] is False and result["file"] == "ask_pref.json" and "backup blocked" in result["error"]
    assert target.read_bytes() == original
    assert list(target.parent.iterdir()) == [target]


def block_pref_reads(monkeypatch, target):
    reads = []
    for method in ("read_text", "read_bytes"):
        original = getattr(Path, method)
        def denied(path, *args, _original=original, **kwargs):
            if path == target:
                reads.append(path)
                raise PermissionError("fixture cannot read")
            return _original(path, *args, **kwargs)
        monkeypatch.setattr(Path, method, denied)
    return reads


def test_pref_read_io_error_is_not_missing(pref_file, monkeypatch):
    target, handle = pref_file
    target.write_text("{}")
    block_pref_reads(monkeypatch, target)
    result = handle({})
    assert result["ok"] is False and "ask_pref.json" in result["error"]


@pytest.mark.parametrize("backend", ["api", "cli", "auto"])
@pytest.mark.parametrize("failure", ["json", "non_dict", "io"])
def test_ask_consumed_corrupt_pref_never_falls_back(isolated_ask, tmp_path, monkeypatch, backend, failure):
    target = tmp_path / "qsleep/ledger/ask_pref.json"
    target.write_text("{" if failure == "json" else "[]")
    if failure == "io":
        block_pref_reads(monkeypatch, target)
    (target.parent / "qnight_backend.json").write_text('{"backend":"api","model":"slot"}')
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: pytest.fail("corruption selected a fallback model"))
    result = routes_read.handle_ask({"question": "synthetic", "backend": backend})
    assert result["ok"] is False and result["error_name"] == "ASK_PREF_INVALID"
    assert "ask_pref.json" in result["error"]
    assert isolated_ask == (["ask"] if backend == "auto" else [])


@pytest.mark.parametrize("backend,explicit", [("local", {}), ("auto", {}), ("api", {"model_id": "chosen"}),
    ("cli", {"ask_model": "chosen"}), ("auto", {"model_id": "chosen"})])
def test_unconsumed_pref_is_never_read(isolated_ask, tmp_path, monkeypatch, backend, explicit):
    target = tmp_path / "qsleep/ledger/ask_pref.json"
    reads = block_pref_reads(monkeypatch, target)
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: io.BytesIO(
        b'{"choices":[{"message":{"content":"answer"}}]}'))
    result = routes_read.handle_ask({"question": "synthetic", "backend": backend, **explicit})
    assert result["ok"] and result["result"] == "answer"
    assert reads == [] and isolated_ask == ["ask"]


@pytest.mark.parametrize("local_succeeds", [True, False])
def test_auto_only_refuses_when_it_reaches_cloud_pref_leg(isolated_ask, tmp_path, monkeypatch, local_succeeds):
    (tmp_path / "qsleep/ledger/ask_pref.json").write_text("{")
    calls = []
    def respond(*a, **k):
        calls.append(1)
        if not local_succeeds:
            raise OSError("local unavailable")
        return io.BytesIO(b'{"choices":[{"message":{"content":"answer"}}]}')
    monkeypatch.setattr(urllib.request, "urlopen", respond)
    result = routes_read.handle_ask({"question": "synthetic", "backend": "auto"})
    assert len(calls) == 1 and isolated_ask == ["ask"]
    assert result["ok"] is local_succeeds
    if not local_succeeds:
        assert result["error_name"] == "ASK_PREF_INVALID"


@pytest.mark.parametrize("backend", ["api", "cli", "auto"])
def test_ask_missing_pref_preserves_slot_fallback(isolated_ask, tmp_path, monkeypatch, backend):
    (tmp_path / "qsleep/ledger/qnight_backend.json").write_text('{"backend":"api","model":"slot-id"}')
    seen = []
    def answer(request, **kwargs):
        seen.append(request.get_header("X-qgen-model"))
        return io.BytesIO(b'{"choices":[{"message":{"content":"answer"}}]}')
    monkeypatch.setattr(urllib.request, "urlopen", answer)
    assert routes_read.handle_ask({"question": "synthetic", "backend": backend})["ok"]
    assert seen == ["slot-id"]
