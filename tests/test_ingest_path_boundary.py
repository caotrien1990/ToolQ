"""Ingress authorization belongs to the opened object, not a prior path check."""
from __future__ import annotations

import importlib
import os
from pathlib import Path
import sqlite3
import subprocess
import threading
import time

import pytest

from clm_lib import config, input_pipeline


@pytest.fixture
def boundary(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    outside = tmp_path / "home2"
    outside.mkdir()
    (outside / "secret.txt").write_bytes(b"OUTSIDE-SECRET")
    monkeypatch.setattr(config, "HOME", home)
    try:
        policy = importlib.import_module("clm_lib.ingest_paths")
    except ModuleNotFoundError:
        policy = None  # RED runs exercise the old ingress, not a missing import.
    if policy:
        monkeypatch.setattr(policy, "HOME", home)
    return home, outside


def test_pipeline_rejects_outside_before_read(boundary):
    _, outside = boundary
    with pytest.raises(ValueError, match="INGEST_PATH_REJECTED"):
        input_pipeline.normalize({"source_type": "file", "path": str(outside / "secret.txt"), "zone": "Z1"})


def test_folder_submission_rejects_escape_before_queuing(boundary):
    home, _ = boundary
    with sqlite3.connect(":memory:") as conn:
        input_pipeline.apply_schema(conn)
        with pytest.raises(ValueError, match="INGEST_PATH_REJECTED"):
            input_pipeline.submit_folder(conn, {
                "source_type": "folder", "path": str(home / ".." / "home2"), "zone": "Z1"})
        assert conn.execute("SELECT count(*) FROM input_requests").fetchone()[0] == 0


def test_handle_prefix_case_and_approved_root(boundary):
    from clm_lib import ingest_paths as policy
    home, outside = boundary
    allowed = home / "valid.txt"
    allowed.write_bytes(b"inside")
    with policy.open_contained(str(allowed).swapcase() if os.name == "nt" else allowed) as stream:
        assert stream.read() == b"inside"
    with pytest.raises(ValueError, match="INGEST_PATH_REJECTED"):
        policy.read_contained(outside / "secret.txt", 100)
    (home / "ingest_roots.json").write_text(
        __import__("json").dumps({"roots": [str(outside)]}), encoding="utf-8")
    assert policy.read_contained(outside / "secret.txt", 100) == b"OUTSIDE-SECRET"


def test_final_handle_lookup_failure_is_closed(boundary, monkeypatch):
    from clm_lib import ingest_paths as policy
    home, _ = boundary
    path = home / "valid.txt"
    path.write_bytes(b"inside")
    def fail(_):
        raise policy.IngestPathError("INGEST_HANDLE_UNVERIFIABLE")
    monkeypatch.setattr(policy, "_final_path", fail)
    with pytest.raises(ValueError, match="UNVERIFIABLE"):
        policy.read_contained(path, 100)


def test_swap_between_precheck_and_open_is_rejected(boundary, monkeypatch):
    from clm_lib import ingest_paths as policy
    home, outside = boundary
    path = home / "safe.txt"
    path.write_bytes(b"inside")
    original = policy._open_handle
    # Deterministic OS-handle test: a raced open returns the actual outside handle.
    monkeypatch.setattr(policy, "_open_handle",
                        lambda _path, *, directory: original(str(outside / "secret.txt"), directory=directory))
    with pytest.raises(ValueError, match="INGEST_PATH_REJECTED"):
        policy.read_contained(path, 100)


def test_verified_stream_does_not_reopen_path(boundary):
    from clm_lib import ingest_paths as policy
    home, outside = boundary
    path = home / "safe.txt"
    path.write_bytes(b"inside")
    with policy.open_contained(path) as stream:
        path.rename(home / "old.txt")
        path.symlink_to(outside / "secret.txt")
        assert stream.read() == b"inside"


@pytest.mark.skipif(os.name != "nt", reason="Windows junction API")
def test_junction_escape_and_directory_handle_enumeration(boundary, monkeypatch):
    from clm_lib import ingest_paths as policy
    home, outside = boundary
    junction = home / "junction"
    result = subprocess.run(["cmd", "/c", "mklink", "/J", str(junction), str(outside)],
                            capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    with pytest.raises(ValueError, match="INGEST_PATH_REJECTED"):
        policy.read_contained(junction / "secret.txt", 100)
    with pytest.raises(ValueError, match="INGEST_PATH_REJECTED"):
        list(policy.walk_contained(junction))
    # Never enumerate a directory via a path-based scandir after validating it.
    monkeypatch.setattr(os, "scandir", lambda *a, **k: pytest.fail("pathname enumeration"))
    (home / "ordinary.txt").write_bytes(b"inside")
    errors = []
    filtered = []
    rows = list(policy.walk_contained(home, onerror=errors.append, onfiltered=filtered.append))
    assert "ordinary.txt" in rows[0][2]
    assert any(str(junction) == str(p) for p in filtered) and not errors


def test_symlink_flip_never_reads_outside(boundary):
    from clm_lib import ingest_paths as policy
    home, outside = boundary
    safe = home / "real.txt"
    safe.write_bytes(b"inside")
    link = home / "flip.txt"
    link.symlink_to(safe)
    stop = threading.Event()
    errors = []
    swaps = [0]
    def flip():
        try:
            for number in range(800):
                if stop.is_set():
                    break
                candidate = home / "next-link"
                candidate.symlink_to(safe if number % 2 else outside / "secret.txt")
                os.replace(candidate, link)
                swaps[0] += 1
                time.sleep(0)
        except BaseException as exc:
            errors.append(exc)
    worker = threading.Thread(target=flip)
    worker.start()
    successes = 0
    try:
        for _ in range(500):
            try:
                data = policy.read_contained(link, 100)
            except (OSError, policy.IngestPathError):
                continue
            assert data == b"inside"
            successes += 1
    finally:
        stop.set()
        worker.join(timeout=10)
    assert not worker.is_alive() and not errors and swaps[0] > 0
    # A fixed safe handle proves a rejection-only implementation cannot pass.
    assert policy.read_contained(safe, 100) == b"inside"
    assert swaps[0] > 0


def test_folder_inventory_and_bounded_reads(boundary):
    from clm_lib import ingest_paths as policy
    home, _ = boundary
    child = home / "child"
    child.mkdir()
    (home / "one.txt").write_bytes(b"one")
    (child / "two.txt").write_bytes(b"two")
    rows = list(policy.walk_contained(home))
    assert len(rows) == 2
    assert {name for _, _, files in rows for name in files} == {"one.txt", "two.txt"}
    with pytest.raises(ValueError, match="INPUT_TOO_LARGE"):
        policy.read_contained(child / "two.txt", 2)


def test_queued_snapshot_is_reauthorized_before_consumer(boundary):
    home, outside = boundary
    import json
    cfg = home / "ingest_roots.json"
    cfg.write_text(json.dumps({"roots": [str(outside)]}), encoding="utf-8")
    with sqlite3.connect(":memory:") as conn:
        input_pipeline.apply_schema(conn)
        job = input_pipeline.submit(conn, {"source_type": "file", "path": str(outside / "secret.txt"), "zone": "Z1"})
        conn.commit()
        cfg.write_text(json.dumps({"roots": []}), encoding="utf-8")
        result = input_pipeline.run_job(conn, job["job_id"], lambda _: pytest.fail("revoked snapshot consumed"))
        assert result["state"] == "failed" and "INGEST_PATH_REJECTED" in result["error"]


def test_directory_context_rejects_regular_file(boundary):
    from clm_lib import ingest_paths as policy
    home, _ = boundary
    path = home / "file.txt"
    path.write_bytes(b"inside")
    with pytest.raises(ValueError, match="wrong object type"):
        with policy.open_directory_contained(path):
            pytest.fail("a file became a watched directory")


@pytest.mark.parametrize("kind", ["file", "folder"])
def test_legacy_rejects_before_db_or_subzone_write(boundary, monkeypatch, kind):
    from clm_lib import routes_write as routes
    home, outside = boundary
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes, "DB_PATH", home / "unopened.db", raising=False)
    monkeypatch.setattr(routes, "clean_space", lambda value: str(value).strip(), raising=False)
    monkeypatch.setattr(routes, "_structured_ingest_error",
                        lambda error, error_name, **kw: dict(ok=False, error=error, error_name=error_name, **kw),
                        raising=False)
    path = outside / "secret.txt" if kind == "file" else outside
    result = routes._handle_ingest_path_legacy({"source_type": kind, "zone": "Z1", "path": str(path)})
    assert result["error_name"] == "INGEST_PATH_REJECTED"


def test_zone_watch_rejects_before_connect(boundary, monkeypatch):
    from clm_lib import routes_write as routes
    _, outside = boundary
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes, "clean_space", lambda value: str(value).strip(), raising=False)
    monkeypatch.setattr(routes, "connect", lambda: pytest.fail("unauthorized registration touched DB"), raising=False)
    result = routes.handle_zone_watch({"name": "Z1", "path": str(outside)})
    assert result["error_name"] == "INGEST_PATH_REJECTED"


def test_watcher_rejects_old_row_before_db_connect(boundary, monkeypatch):
    import clm_folder_watcher as watcher
    _, outside = boundary
    monkeypatch.setattr(watcher.sqlite3, "connect", lambda *a, **kw: pytest.fail("untrusted watched row reached DB"))
    row = (str(outside), "unopened.db", "Z1", None, 1, None, None, None)
    conn = sqlite3.Connection(":memory:")
    try:
        result = watcher.watch_folder(conn, row, False)
    finally:
        conn.close()
    assert result["inserted"] == result["deleted"] == result["ttl_purged"] == 0
    assert any("INGEST_PATH_REJECTED" in error for error in result["errors"])


@pytest.mark.parametrize("reader", ["_read_file", "_read_image_file", "_read_pdf_text"])
def test_every_watcher_parser_rejects_outside(boundary, monkeypatch, reader):
    import clm_folder_watcher as watcher
    _, outside = boundary
    monkeypatch.setattr(watcher, "VISION_INGEST_ENABLED", True)
    monkeypatch.setattr(watcher, "_vision_describe", lambda *a, **k: pytest.fail("outside bytes sent to model"))
    assert getattr(watcher, reader)(str(outside / "secret.txt")) is None


def test_captured_path_keeps_case_identity(boundary):
    from clm_lib import ingest_paths as policy
    home, _ = boundary
    path = home / "CaseSensitiveIdentity.txt"
    path.write_bytes(b"inside")
    data, final = policy.capture_contained(path, 100)
    assert data == b"inside" and Path(final).name == path.name


def test_existing_snapshot_survives_source_removal(boundary):
    home, _ = boundary
    path = home / "captured.txt"
    path.write_bytes(b"snapshot")
    with sqlite3.connect(":memory:") as conn:
        input_pipeline.apply_schema(conn)
        job = input_pipeline.submit(conn, {"source_type": "file", "path": str(path), "zone": "Z1"})
        conn.commit()
        path.rename(home / "moved.txt")
        seen = []
        result = input_pipeline.run_job(conn, job["job_id"], lambda p: seen.append(p) or {"ok": True})
        assert result["state"] == "done" and seen[0]["content"] == "snapshot"


def test_directory_swap_before_open_rejects_outside(boundary, monkeypatch):
    from clm_lib import ingest_paths as policy
    home, outside = boundary
    original = policy._open_handle
    monkeypatch.setattr(policy, "_open_handle",
                        lambda path, *, directory: original(str(outside), directory=directory))
    with pytest.raises(ValueError, match="INGEST_PATH_REJECTED"):
        list(policy.walk_contained(home))


def test_root_config_invalid_does_not_fail_open(boundary):
    from clm_lib import ingest_paths as policy
    home, _ = boundary
    path = home / "inside.txt"
    path.write_bytes(b"inside")
    (home / "ingest_roots.json").write_text('{"roots": ["relative"]}', encoding="utf-8")
    with pytest.raises(ValueError, match="INGEST_ROOTS_INVALID"):
        policy.read_contained(path, 100)


def test_missing_allowed_file_keeps_legacy_error_contract(boundary, monkeypatch):
    from clm_lib import routes_write as routes
    home, _ = boundary
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes, "DB_PATH", home / "unopened.db", raising=False)
    monkeypatch.setattr(routes, "clean_space", lambda value: str(value).strip(), raising=False)
    monkeypatch.setattr(routes, "_structured_ingest_error",
                        lambda error, error_name, **kw: dict(ok=False, error=error, error_name=error_name, **kw),
                        raising=False)
    result = routes._handle_ingest_path_legacy(
        {"source_type": "file", "zone": "Z1", "path": str(home / "missing.txt")})
    assert result["error_name"] == "PathNotFound"


def test_legacy_validator_uses_handle_provenance_and_type(boundary):
    from clm_librarian_api import validate_ingest_file
    home, _ = boundary
    actual = home / "CanonicalName.txt"
    actual.write_bytes(b"inside")
    alias = home / "alias.txt"
    alias.symlink_to(actual)
    result = validate_ingest_file(alias, 100)
    assert result["ok"] and Path(result["source_path"]).name == actual.name
    forbidden = home / "payload.exe"
    forbidden.write_bytes(b"not binary")
    disguise = home / "disguise.txt"
    disguise.symlink_to(forbidden)
    assert validate_ingest_file(disguise, 100)["error_name"] == "FileTypeNotAllowed"
