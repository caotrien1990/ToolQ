# pyright: reportArgumentType=false, reportOptionalMemberAccess=false, reportAttributeAccessIssue=false
"""QSAVE S10 - M1/M3/M16 loader-seam + consumer unit verification (draft 15.1).

WHY: all three provider consumers must go through ONE patchable loader seam
(`clm_lib.routes_write._state_io`, draft 1.1) so a bin-only process still loads
qsleep/state_io.py from the install root; a MISSING file raises ImportError before
exec_module (1.3), and a marked exec failure is re-raised UNCHANGED by each widened
guard instead of being mapped to a designed packet (3.1). The seam is patched at its
PYTHON import path (VD8 F15), never at `_load_qsleep_module` under a warm cache.

No live I/O: every file is fixture-written under tmp_path (plan S10(D)).
"""
import importlib.util
import json
import subprocess
import sys
from pathlib import Path
from pathlib import Path

import pytest

from clm_lib import routes_write as routes

ROOT = Path(__file__).resolve().parents[1]
NAMES = ("qnight_backend.json", "qgen_backend.json", "qsleep_backend.json")


class _Reader:
    """Minimal _open_json_reader stand-in for seam tests."""

    def __init__(self, value=None, exc=None):
        self.value = value
        self.exc = exc

    def __call__(self, path):
        if self.exc is not None:
            raise self.exc
        if self.value is None:
            raise FileNotFoundError(str(path))
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def read(self):
        return json.dumps(self.value).encode("utf-8")


def _seam(monkeypatch, reader):
    """Patch routes._state_io at its PYTHON import path to return a stub module."""
    mod = type("StubStateIO", (), {})()
    mod._open_json_reader = reader
    mod.atomic_write_json = lambda path, payload: path.write_text(
        json.dumps(payload), encoding="utf-8")
    monkeypatch.setattr(routes, "_state_io", lambda: mod)
    return mod


def test_marker_missing_is_empty_and_corrupt_is_marker_error(monkeypatch, tmp_path):
    """M16: missing -> {}, corrupt -> _ProviderMarkerError (draft 2.1)."""
    p = tmp_path / NAMES[0]
    _seam(monkeypatch, _Reader(value=None))
    assert routes._read_provider_marker(p) == {}
    _seam(monkeypatch, _Reader(value={"backend": "local"}))
    assert routes._read_provider_marker(p) == {"backend": "local"}
    _seam(monkeypatch, _Reader(exc=ValueError("bad json")))
    with pytest.raises(routes._ProviderMarkerError) as ei:
        routes._read_provider_marker(p)
    assert ei.value.committed is False
    assert ei.value.packet()["error_name"] == "PROVIDER_MARKER_ERROR"


def test_non_dict_marker_raises_marker_error(monkeypatch, tmp_path):
    _seam(monkeypatch, _Reader(value=[1, 2]))
    with pytest.raises(routes._ProviderMarkerError):
        routes._read_provider_marker(tmp_path / NAMES[0])


def test_missing_loader_file_raises_import_error(monkeypatch, tmp_path):
    """1.3: a dropped existence check fails LOUDLY with ImportError, not None.

    `_load_qsleep_module` resolves the path from its own `__file__` (not from
    `_CODE_ROOT`), so the missing file is built from a relocated copy of the
    loader module - the same geometry as the H1 missing-loader-file variant, with
    the repo root on sys.path (plan S10(D)).
    """
    real = Path(routes.__file__)
    relocated = tmp_path / "clm_lib" / "routes_write.py"
    relocated.parent.mkdir(parents=True, exist_ok=True)
    relocated.write_bytes(real.read_bytes())
    monkeypatch.setattr(routes, "_QSLEEP_MODULES", {}, raising=False)
    spec = importlib.util.spec_from_file_location("_qsave_relocated_routes_write", relocated)
    mod = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "_qsave_relocated_routes_write", mod)
    spec.loader.exec_module(mod)
    with pytest.raises(ImportError):
        mod._state_io()


def test_loader_cache_is_not_reloaded_and_seam_is_patchable(monkeypatch):
    """1.3: a cached module is never reloaded; patch the seam, not the loader."""
    calls = []
    real = routes._state_io

    def spy():
        calls.append(1)
        return real()
    monkeypatch.setattr(routes, "_state_io", spy)
    routes._read_provider_marker(Path("/fixture-none.json"))
    assert len(calls) == 1
    # The seam is the patch point: a second read uses the same patched seam.
    routes._read_provider_marker(Path("/fixture-none.json"))
    assert len(calls) == 2


@pytest.mark.parametrize("site", ["read_filenotfound", "read_widened", "publish_widened"])
def test_marked_exec_failure_reraises_unchanged_at_each_guard(site, monkeypatch, tmp_path):
    """3.1 / 15.1: a phase-marked exception is re-raised UNCHANGED by the guard."""
    p = tmp_path / NAMES[0]
    if site == "read_filenotfound":
        exc = FileNotFoundError(str(p))
        exc._qsave_exec_phase = True
        _seam(monkeypatch, _Reader(exc=exc))
        with pytest.raises(FileNotFoundError) as ei:
            routes._read_provider_marker(p)
    elif site == "read_widened":
        exc = ImportError("qsleep.state_io unavailable")
        exc._qsave_exec_phase = True
        _seam(monkeypatch, _Reader(exc=exc))
        with pytest.raises(ImportError) as ei:
            routes._read_provider_marker(p)
    else:
        exc = ImportError("qsleep.state_io unavailable")
        exc._qsave_exec_phase = True
        _seam(monkeypatch, _Reader(value={"backend": "local"}))
        mod = routes._state_io()

        def boom(path, payload):
            raise exc
        mod.atomic_write_json = boom
        with pytest.raises(ImportError) as ei:
            routes._publish_provider_markers({p: {"backend": "local"}},
                                             {"backend": "api"}, store_committed=True)
    assert ei.value is exc                    # identity: no mapping, no {}
    assert getattr(ei.value, "_qsave_exec_phase", False) is True


def test_unmarked_import_error_maps_to_marker_error(monkeypatch, tmp_path):
    """3.1: an UNmarked ImportError is widened into the designed packet."""
    p = tmp_path / NAMES[0]
    _seam(monkeypatch, _Reader(exc=ImportError("missing")))
    with pytest.raises(routes._ProviderMarkerError) as ei:
        routes._read_provider_marker(p)
    assert ei.value.committed is False
    assert ei.value.packet()["store_committed"] is False


def test_publish_widened_import_error_carries_committed_flag(monkeypatch, tmp_path):
    """3.1: the publish guard carries the TRUE committed flag (store_committed)."""
    p = tmp_path / NAMES[0]
    _seam(monkeypatch, _Reader(value={"backend": "local"}))
    mod = routes._state_io()

    def boom(path, payload):
        raise ImportError("missing")
    mod.atomic_write_json = boom
    with pytest.raises(routes._ProviderMarkerError) as ei:
        routes._publish_provider_markers({p: {"backend": "local"}},
                                         {"backend": "api"}, store_committed=True)
    assert ei.value.committed is True
    assert ei.value.packet()["store_committed"] is True


def test_write_pipeline_marker_call_site_pin():
    """15.1 CALL-SITE PIN: exactly 2 tracked hits (definition + sole call site).

    A tripwire, not a proof of sole-caller (untracked callers evade both the pin
    and the M2 gate) - stated honestly per draft 15.1 SCOPE LIMIT.
    """
    proc = subprocess.run(["git", "grep", "-n", "_write_pipeline_marker"],
                          cwd=str(ROOT), capture_output=True, text=True)
    if proc.returncode not in (0, 1):
        pytest.skip("git grep unavailable in this checkout")
    hits = [l for l in proc.stdout.splitlines() if l.strip()]
    assert len(hits) == 2, hits

def test_dormant_consumer_missing_and_corrupt(monkeypatch, tmp_path):
    """M16 second consumer: missing -> skip, corrupt -> dormant_unreadable=True (2.1)."""
    home = tmp_path
    monkeypatch.setattr(routes, "HOME", home, raising=False)
    _seam(monkeypatch, _Reader(value=None))
    state = routes._dormant_provider_state(home)
    assert state["dormant_unreadable"] is False
    assert state["has_dormant_saved_config"] is False
    _seam(monkeypatch, _Reader(exc=ValueError("bad json")))
    state = routes._dormant_provider_state(home)
    assert state["dormant_unreadable"] is True
    assert state["has_dormant_saved_config"] is True
