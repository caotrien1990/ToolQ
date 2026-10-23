"""#84: vector --self-test and --search never write librarian.db, and the
writer path closes its connection when init_db fails."""
from __future__ import annotations

import importlib.util
import sqlite3
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def vector(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "bin"))
    spec = importlib.util.spec_from_file_location("vector_readonly_test", ROOT / "bin/clm_librarian_vector.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _raising(exc: BaseException):
    def fail(*_args, **_kwargs):
        raise exc
    return fail


def _stub_module(name: str, **attrs: object) -> types.ModuleType:
    module = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    return module


def test_self_test_never_opens_sqlite(vector, tmp_path, monkeypatch):
    missing = tmp_path / "missing.sqlite"
    calls: list[object] = []

    def forbidden_connect(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("self-test must not open SQLite")

    monkeypatch.setattr(vector.sqlite3, "connect", forbidden_connect)
    assert vector.main(["--self-test", "--db", str(missing)]) == 0
    assert calls == []
    assert not missing.exists()


def test_search_connection_is_readonly_and_never_creates_the_db(vector, tmp_path):
    database = tmp_path / "index # escaped.sqlite"
    connection = sqlite3.connect(database)
    try:
        connection.execute("CREATE TABLE marker(value TEXT)")
        connection.commit()
    finally:
        connection.close()
    uri = vector.readonly_sqlite_uri(database)
    assert uri.startswith("file:") and "%23" in uri and "%20" in uri and uri.endswith("?mode=ro")
    readonly = vector.open_search_connection(database)
    try:
        with pytest.raises(sqlite3.OperationalError):
            readonly.execute("CREATE TABLE must_not_write(value TEXT)")
    finally:
        readonly.close()
    missing = tmp_path / "missing.sqlite"
    with pytest.raises(sqlite3.OperationalError):
        vector.open_search_connection(missing)
    assert not missing.exists()


def test_search_main_closes_its_connection_and_never_initializes(vector, tmp_path, monkeypatch):
    class SearchConnection:
        closed = False

        def close(self):
            self.closed = True

    search_connection = SearchConnection()
    monkeypatch.setattr(vector, "open_search_connection", lambda _db: search_connection)
    monkeypatch.setattr(vector, "init_db", _raising(AssertionError("search initialized the DB")))
    monkeypatch.setattr(vector, "search", lambda *_args: {"hits": []})
    assert vector.main(["--db", str(tmp_path / "index.sqlite"), "--search", "synthetic query"]) == 0
    assert search_connection.closed is True


def test_writer_init_failure_closes_the_connection(vector, tmp_path, monkeypatch):
    class BrokenConnection:
        closed = False
        row_factory = None

        def execute(self, *_args, **_kwargs):
            return None

        def close(self):
            self.closed = True

    broken = BrokenConnection()
    # Stub the writer path's lazy imports: no real singleton lock, no disk probe.
    monkeypatch.setitem(sys.modules, "clm_lib.runlock", _stub_module(
        "clm_lib.runlock", acquire_singleton_lock=lambda *_args: object(),
        foreign_writer_running=lambda *_args: None))
    monkeypatch.setitem(sys.modules, "clm_lib.disk_pressure", _stub_module(
        "clm_lib.disk_pressure", writer_admission_decision=lambda *_args: {}))
    from clm_lib import writer_admission
    monkeypatch.setattr(writer_admission, "connect_writer", lambda *_args, **_kwargs: broken)
    monkeypatch.setattr(vector, "init_db", _raising(RuntimeError("init failed")))
    with pytest.raises(RuntimeError, match="init failed"):
        vector.main(["--db", str(tmp_path / "index.sqlite")])
    assert broken.closed is True
