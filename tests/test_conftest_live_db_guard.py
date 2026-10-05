"""B16: production SQLite is never implicit test data."""
import pytest
import conftest

# B16: audit at sqlite's connection boundary, including pre-imported aliases.
import sqlite3
from sqlite3 import connect as _sqlite_connect_alias
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast


def _b16_protect(monkeypatch, tmp_path):
    path = tmp_path / "protected" / "librarian.db"
    path.parent.mkdir()
    monkeypatch.setattr(conftest, "_LIVE_DB_PATHS", frozenset({
        str(Path(str(path) + suffix).resolve()).casefold()
        for suffix in ("", "-wal", "-shm")
    }))
    return path


@pytest.mark.parametrize("form", ["path", "relative", "upper", "uri", "encoded", "wal", "shm"])
def test_b16_db_guard_blocks_paths_before_open(request, monkeypatch, tmp_path, form):
    path = _b16_protect(monkeypatch, tmp_path)
    hits = request.getfixturevalue("_no_live_db_connect")
    value, kwargs = str(path), {}
    if form == "relative":
        monkeypatch.chdir(path.parent)
        value = "librarian.db"
    elif form == "upper":
        value = value.upper()
    elif form in {"uri", "encoded"}:
        value = path.as_uri() + "?mode=ro"
        if form == "encoded":
            value = value.replace("librarian", "%6cibrarian")
        kwargs["uri"] = True
    elif form in {"wal", "shm"}:
        value += "-" + form
    with pytest.raises(PermissionError, match="test reached production librarian DB"):
        sqlite3.connect(value, **kwargs)
    assert len(hits) == 1
    assert "librarian.db" in hits[0].casefold()
    assert not path.exists()
    hits.clear()


def test_b16_db_guard_catches_preimported_alias(request, monkeypatch, tmp_path):
    path = _b16_protect(monkeypatch, tmp_path)
    hits = request.getfixturevalue("_no_live_db_connect")
    with pytest.raises(PermissionError):
        _sqlite_connect_alias(path)
    assert len(hits) == 1 and not path.exists()
    hits.clear()


def test_b16_temp_database_is_allowed(tmp_path, request):
    path = tmp_path / "librarian.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE sentinel(value)")
        conn.execute("INSERT INTO sentinel VALUES (7)")
        assert conn.execute("SELECT value FROM sentinel").fetchone() == (7,)
    assert request.getfixturevalue("_no_live_db_connect") == []


def test_b16_swallowed_error_fails_teardown(monkeypatch, tmp_path):
    path = _b16_protect(monkeypatch, tmp_path)
    request = SimpleNamespace(node=SimpleNamespace(
        nodeid="b16-synthetic-swallowed", get_closest_marker=lambda _name: None))
    fixture = cast(Any, conftest._no_live_db_connect).__wrapped__(request)
    next(fixture)
    try:
        try:
            sqlite3.connect(path)
        except PermissionError:
            pass
        with pytest.raises(pytest.fail.Exception, match="b16-synthetic-swallowed"):
            next(fixture)
    finally:
        fixture.close()
    assert not path.exists()


@pytest.mark.allow_live_db
def test_b16_db_marker_is_explicit_without_opening_live_db(request):
    assert request.getfixturevalue("_no_live_db_connect") == []
    assert conftest._DB_GUARD_ALLOWED is True


def test_b16_protected_roots_captured_before_fixture_env(monkeypatch, tmp_path):
    roots = conftest._LIVE_DB_PATHS
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    assert conftest._LIVE_DB_PATHS is roots
    assert str((conftest.BIN.parent / "librarian.db").resolve()).casefold() in roots