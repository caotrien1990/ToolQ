"""DRA-07: isolated evidence-manifest schema + sha256_disk change. No live :8082."""
from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "write_evidence_manifest.py"


def _load_writer():
    spec = importlib.util.spec_from_file_location("write_evidence_manifest_dra07", SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_manifest_schema_separates_disk_and_loaded_keys(tmp_path, monkeypatch):
    writer = _load_writer()
    monkeypatch.delenv("CLM_SAMPLE_LOADED", raising=False)

    src = tmp_path / "src"
    src.mkdir()
    api = src / "bin"
    api.mkdir()
    api_payload = b"# stub api\n"
    sample_payload = b"alpha\n"
    (api / "clm_librarian_api.py").write_bytes(api_payload)
    (src / "sample.txt").write_bytes(sample_payload)

    out = tmp_path / "EVIDENCE_MANIFEST.json"
    rc = writer.main(["--root", str(src), "--out", str(out), "sample.txt"])
    assert rc == 0
    data = json.loads(out.read_text(encoding="utf-8"))

    assert "files" in data
    assert "runtime_api_disk_hash" in data
    assert "runtime_api_loaded_hash" in data
    assert "generated_at" in data
    assert "runtime_api_disk_hash" != "runtime_api_loaded_hash"

    rec = data["files"][0]
    assert "sha256_disk" in rec
    assert rec["sha256_disk"] == _sha256_bytes(sample_payload)
    assert rec["bytes"] == len(sample_payload)
    assert rec["path"] == "sample.txt"

    assert data["runtime_api_disk_hash"] == _sha256_bytes(api_payload)
    assert data["runtime_api_loaded_hash"] == "not_sampled"
    assert data["runtime_api_loaded_hash"] != data["runtime_api_disk_hash"]
    assert set(data.keys()) >= {
        "files",
        "runtime_api_disk_hash",
        "runtime_api_loaded_hash",
        "generated_at",
        "state_hash",
    }


def test_sha256_disk_changes_when_file_changes(tmp_path, monkeypatch):
    writer = _load_writer()
    monkeypatch.delenv("CLM_SAMPLE_LOADED", raising=False)

    src = tmp_path / "src"
    (src / "bin").mkdir(parents=True)
    (src / "bin" / "clm_librarian_api.py").write_bytes(b"# stub api\n")
    sample = src / "sample.txt"
    before = b"before\n"
    after = b"after-change\n"
    sample.write_bytes(before)

    out = tmp_path / "EVIDENCE_MANIFEST.json"
    writer.main(["--root", str(src), "--out", str(out), "sample.txt"])
    first = json.loads(out.read_text(encoding="utf-8"))["files"][0]["sha256_disk"]

    sample.write_bytes(after)
    writer.main(["--root", str(src), "--out", str(out), "sample.txt"])
    second = json.loads(out.read_text(encoding="utf-8"))["files"][0]["sha256_disk"]

    assert first != second
    assert first == _sha256_bytes(before)
    assert second == _sha256_bytes(after)


def test_does_not_call_live_8082(tmp_path, monkeypatch):
    writer = _load_writer()
    monkeypatch.delenv("CLM_SAMPLE_LOADED", raising=False)

    def boom(*_a, **_k):
        raise AssertionError("live :8082 must not be contacted")

    import urllib.request as ureq

    monkeypatch.setattr(ureq, "urlopen", boom)

    src = tmp_path / "src"
    (src / "bin").mkdir(parents=True)
    (src / "bin" / "clm_librarian_api.py").write_bytes(b"# stub api\n")
    (src / "sample.txt").write_bytes(b"x\n")
    out = tmp_path / "EVIDENCE_MANIFEST.json"
    rc = writer.main(["--root", str(src), "--out", str(out), "sample.txt"])
    assert rc == 0
    data = json.loads(out.read_text(encoding="utf-8"))
    assert data["runtime_api_loaded_hash"] == "not_sampled"


def test_sample_loaded_hash_reads_source_sha256(monkeypatch):
    writer = _load_writer()
    monkeypatch.setenv("CLM_SAMPLE_LOADED", "1")

    class _Resp:
        def read(self, _n=4096):
            return b'{"source_sha256": "abc123loaded"}'

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

    import urllib.request as ureq
    monkeypatch.setattr(ureq, "urlopen", lambda *_a, **_k: _Resp())
    assert writer.sample_loaded_hash() == "abc123loaded"


def test_default_sources_cover_critical_clm_state_paths():
    writer = _load_writer()
    expected = {
        Path("bin") / "clm_lib" / "interactive_hold.py",
        Path("bin") / "clm_lib" / "runlock.py",
        Path("bin") / "clm_lib" / "store.py",
    }
    assert expected <= set(writer.DEFAULT_SOURCES)


def test_manifest_marks_missing_file_in_temp_output(tmp_path, monkeypatch):
    writer = _load_writer()
    monkeypatch.delenv("CLM_SAMPLE_LOADED", raising=False)

    src = tmp_path / "src"
    (src / "bin").mkdir(parents=True)
    (src / "bin" / "clm_librarian_api.py").write_bytes(b"# stub api\n")
    out = tmp_path / "EVIDENCE_MANIFEST.json"

    rc = writer.main(["--root", str(src), "--out", str(out), "missing.py"])

    assert rc == 0
    assert out != writer.DEFAULT_OUT
    record = json.loads(out.read_text(encoding="utf-8"))["files"][0]
    assert record == {
        "path": "missing.py",
        "sha256_disk": None,
        "bytes": None,
        "mtime": None,
        "missing": True,
    }
