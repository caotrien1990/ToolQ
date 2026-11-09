"""Suite boundary: no test may touch the production interactive gate."""
from __future__ import annotations

import os
import socket
import sys
from pathlib import Path

import pytest

BIN = Path(__file__).resolve().parents[1] / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

import clm_lib.interactive_hold as _hold  # noqa: E402


@pytest.fixture(autouse=True)
def _isolate_ingest_roots(monkeypatch, tmp_path_factory):
    # Authorize only the test sandbox; production never trusts arbitrary TEMP.
    import tempfile
    from clm_lib import ingest_paths
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path_factory.getbasetemp()))
    monkeypatch.setattr(ingest_paths, "HOME", tmp_path_factory.getbasetemp())


_HOLD_ENV = ("CLM_INTERACTIVE_HOLD_TTL_SEC", "CLM_INTERACTIVE_HOLD_POLL_SEC", "CLM_HOLD_YIELD_WAIT_SEC")


@pytest.fixture(autouse=True)
def _isolate_interactive_gate(monkeypatch, tmp_path_factory):
    # Public functions bind path=GATE_PATH at def time, so a default call from any
    # test reaches the LIVE gate: a busy claim there stalls production /query, and a
    # live Ask hold stalls the test. Every read, write and lock goes through these
    # three primitives, so remapping here covers every present and future caller.
    # Bind the primitives directly so pyright sees their real signatures: a rename
    # is then a static error at the hook and an AttributeError here, both loud.
    try:
        real_read, real_write, real_locked = _hold._read, _hold._write, _hold._locked
    except AttributeError as exc:
        raise RuntimeError(f"interactive_hold primitives changed, gate isolation is blind: {exc}") from exc
    live = _hold.GATE_PATH.resolve()
    isolated = []

    def remap(path):
        if Path(path).resolve() != live:
            return path
        if not isolated:
            isolated.append(tmp_path_factory.mktemp("interactive_gate") / live.name)
        return isolated[0]

    monkeypatch.setattr(_hold, "_read", lambda path=_hold.GATE_PATH: real_read(remap(path)))
    monkeypatch.setattr(_hold, "_write", lambda payload, path=_hold.GATE_PATH: real_write(payload, remap(path)))
    monkeypatch.setattr(_hold, "_locked", lambda path, *a, **k: real_locked(remap(path), *a, **k))
    # The operator shell must not change the tally, and monkeypatch.delenv(raising=False)
    # records nothing for an absent key: a test that later writes os.environ directly
    # would leak into every test after it. Snapshot, clear, and restore by hand.
    saved = {key: os.environ.pop(key, None) for key in _HOLD_ENV}
    try:
        yield
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


_SERVICE_PORTS = frozenset({8082, 8083, 8088, 8089, 8091, 8092, 8093})
_REAL_CONNECT = socket.socket.connect
_REAL_CONNECT_EX = socket.socket.connect_ex


def _blocked_address(addr) -> str | None:
    if not isinstance(addr, (tuple, list)):
        return None
    try:
        host, port = str(addr[0]), int(addr[1])
    except Exception:
        # Leave non-INET or malformed addresses to the original socket API.
        return None
    if port in _SERVICE_PORTS or not (
        host.startswith("127.") or host in {"::1", "localhost"}
    ):
        return f"{host}:{port}"
    return None


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "allow_live_service: test may connect to a live ToolQ service port"
    )
    config.addinivalue_line(
        "markers", "allow_live_db: explicit opt-out from the production SQLite guard"
    )
    config.addinivalue_line(
        "markers", "allow_live_job_probe: test's subject is the qnight runner live job probe; do not stub it"
    )


@pytest.fixture(autouse=True)
def _no_live_service_connect(request, monkeypatch):
    """Block live/network connects; subprocesses and Windows asyncio Proactor bypass this hook."""
    if request.node.get_closest_marker("allow_live_service") is not None:
        yield []
        return

    hits = []

    def guarded_connect(sock, addr):
        hit = _blocked_address(addr)
        if hit is not None:
            hits.append(hit)
            raise PermissionError("test reached a live service or the network: " + hit)
        return _REAL_CONNECT(sock, addr)

    def guarded_connect_ex(sock, addr):
        hit = _blocked_address(addr)
        if hit is not None:
            hits.append(hit)
            raise PermissionError("test reached a live service or the network: " + hit)
        return _REAL_CONNECT_EX(sock, addr)

    monkeypatch.setattr(socket.socket, "connect", guarded_connect)
    monkeypatch.setattr(socket.socket, "connect_ex", guarded_connect_ex)
    yield hits
    if hits:
        pytest.fail("test reached a live service or the network: " + ", ".join(hits))


# Capture installation/data roots before any test rewrites its environment.
from urllib.parse import unquote, urlsplit  # noqa: E402

_DB_INSTALL_ROOT = Path(__file__).resolve().parents[1]
_DB_HOME_ROOT = Path(os.environ.get("CLAUDE_MEM_HOME") or _DB_INSTALL_ROOT).resolve()
_LIVE_DB_PATHS = frozenset(
    str(Path(str(root / "librarian.db") + suffix).resolve()).casefold()
    for root in (_DB_INSTALL_ROOT, _DB_HOME_ROOT)
    for suffix in ("", "-wal", "-shm")
)
_DB_GUARD_ALLOWED = False
_DB_GUARD_HITS: list[str] = []


def _production_db_path(value) -> str | None:
    """Resolve SQLite paths/URIs without opening the database."""
    try:
        raw = os.fsdecode(value)
    except TypeError:
        return None
    if raw.startswith("file:"):
        uri = urlsplit(raw)
        raw = unquote(uri.path)
        if uri.netloc and uri.netloc.casefold() != "localhost":
            raw = "//" + uri.netloc + raw
        elif len(raw) >= 3 and raw[0] == "/" and raw[2] == ":":
            raw = raw[1:]  # file:///C:/... on Windows
    if raw == ":memory:" or not raw:
        return None
    resolved = str(Path(raw).resolve()).casefold()
    return resolved if resolved in _LIVE_DB_PATHS else None


def _audit_live_db(event, args):
    # Audit catches aliases saved before pytest fixtures and sqlite3.dbapi2.
    if event != "sqlite3.connect" or _DB_GUARD_ALLOWED:
        return
    hit = _production_db_path(args[0])
    if hit is not None:
        _DB_GUARD_HITS.append(hit)
        raise PermissionError("test reached production librarian DB: " + hit)


sys.addaudithook(_audit_live_db)


@pytest.fixture(autouse=True)
def _no_live_db_connect(request):
    """Fail even if production code catches the denied sqlite connection."""
    global _DB_GUARD_ALLOWED, _DB_GUARD_HITS
    previous = (_DB_GUARD_ALLOWED, _DB_GUARD_HITS)
    hits: list[str] = []
    _DB_GUARD_HITS = hits
    _DB_GUARD_ALLOWED = request.node.get_closest_marker("allow_live_db") is not None
    try:
        yield hits
    finally:
        _DB_GUARD_ALLOWED, _DB_GUARD_HITS = previous
        if hits:
            pytest.fail(
                request.node.nodeid + " reached production librarian DB: " + ", ".join(hits)
            )


@pytest.fixture(autouse=True)
def _isolate_qnight_runner_state(request, monkeypatch):
    """Keep one test's qnight pass frame and job probe from leaking into the next.

    clm_qnight_runner.main() stores its pass frame in the module global
    _PASS_FRAME and never clears it, and the suite shares long-lived runner
    module copies, so a frame left behind by a main() test arms the production
    admission wait (_wait_inprocess) for every later drain in the process.
    That wait's default probe reads the LIVE qsleep ledger, so a leaked frame
    makes an unrelated drain stall for the full writer cap whenever a real
    pass is running. Reset the frame on every loaded runner copy for the
    duration of each test, and default both probe channels to "no blocker"
    on those same copies: a test whose subject is the wait stubs them
    explicitly, and a test whose subject is the probe itself opts out with
    @pytest.mark.allow_live_job_probe.
    """
    copies = []
    for module in list(sys.modules.values()):
        module_file = getattr(module, "__file__", None)
        if not module_file or Path(module_file).name != "clm_qnight_runner.py":
            continue
        if hasattr(module, "_PASS_FRAME"):
            copies.append(module)
    saved = [(module, module._PASS_FRAME) for module in copies]
    for module in copies:
        module._PASS_FRAME = None
    if request.node.get_closest_marker("allow_live_job_probe") is None:
        for module in copies:
            monkeypatch.setattr(module, "_qc_other_job_running",
                                lambda *a, **k: None, raising=False)
            monkeypatch.setattr(module, "interactive_gate_active",
                                lambda: False, raising=False)
    try:
        yield
    finally:
        for module, frame in saved:
            module._PASS_FRAME = frame
