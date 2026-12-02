"""Behavioral pins for the scheduled metrics producer and the distill runner.

Covers: publish deadline and pending cleanup, orphan-pending reaping, collector
timing in the result, fresh per-line runner log timestamps, wall-clock collector
watchdog, bounded child wait/drain, CLI flag rejection, stale-threshold cadence
documentation, and the scheduler adapter contract.
"""
import importlib.util
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from datetime import datetime
from collections.abc import Callable
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
# Same pattern as tests/test_room_0309_writer_policy_extra.py: an env override lets
# these tests run against an alternate source tree (e.g. a pristine HEAD extract)
# without touching the working tree. Unset in normal runs -> the live tree.
SOURCE = Path(os.environ.get("TOOLQ_SMALLGROUP_SOURCE", str(ROOT)))


class _InterruptAttribution:
    """Single matcher for "which callback issued this interrupt?".

    Per-invocation identity via closure rebind: at the Timer factory (which runs
    synchronously on the collector thread) the callback function is cloned with
    types.FunctionType and its conn freevar is rebound to a PerInvocationConn
    carrying that invocation identity. Every other cell (token,
    active_watchdog, watchdog_lock, state, job_deadline) keeps the SAME object,
    so the production token-under-lock check runs unchanged. There is no global
    mutable identity slot, no thread-local, no registry: the identity lives in
    the closure of the connection proxy each callback already holds.

    The FIRST timer is the tracked invocation (collector db); every later timer
    is not tracked. EVERY timer goes through the wrapper. interrupt() records
    ordinal/is_tracked/token/thread/monotonic synchronously at the call-site
    into an append-only ledger, then delegates to the real connection. The
    oracle is the call-site record, not OperationalError timing. A stale
    interrupt is a ledger record from the tracked invocation.
    """

    def __init__(self, mod, monkeypatch, *, gate=None, open_gate_on_join=False,
                 later_delay=0.0, later_gate=None, interrupt_pause=None,
                 pre_delegate=None, post_interrupt=None):
        import threading
        import types
        self.ledger = []            # append-only call-site records
        self.tokens = []            # production token per invocation, in order
        self.tracked_started = threading.Event()
        self.tracked_done = threading.Event()
        self.b_started = threading.Event()
        self._gate = gate
        self._open_gate_on_join = open_gate_on_join
        self._later_gate = later_gate
        self._later_delay_alias = later_delay  # backward-compatible delayed mode
        self._interrupt_pause = interrupt_pause
        self._pre_delegate = pre_delegate
        self._post_interrupt = post_interrupt
        self._real_timer = mod.threading.Timer
        self._mod = mod
        self._lock = threading.Lock()
        attribution = self

        class PerInvocationConn:
            """Delegates everything; interrupt() records its OWN invocation
            identity at the call-site. Identity is fixed at construction and
            lives only in this instance (closure), never in shared state."""
            def __init__(self, real, ordinal, is_tracked, token):
                self._real = real
                self._ordinal = ordinal
                self._is_tracked = is_tracked
                self._token = token

            def set_progress_handler(self, *a, **k):
                pass  # keep interrupt sources limited to watchdog callbacks

            def interrupt(self):
                with attribution._lock:
                    attribution.ledger.append({
                        "ordinal": self._ordinal,
                        "is_tracked": self._is_tracked,
                        "token": self._token,
                        "thread": threading.get_ident(),
                        "monotonic": time.monotonic(),
                    })
                pause = attribution._interrupt_pause
                if pause is not None:
                    # Mark this invocation as having issued its interrupt (or
                    # paused inside the wrapper) so a test can wait for it
                    # deterministically without sleeping.
                    attribution.invocations[self._ordinal - 1]["quiescent"].set()
                    pause(self._ordinal, self._is_tracked)
                pre = attribution._pre_delegate
                if pre is not None:
                    pre(self._ordinal, self._is_tracked)
                result = self._real.interrupt()
                post = attribution._post_interrupt
                if post is not None:
                    post(self._ordinal, self._is_tracked)
                return result

            def __getattr__(self, name):
                return getattr(self._real, name)

        self.invocations = []       # per-invocation events, in spawn order

        class WrappedTimer:
            """Fake Timer: clones the production callback at construction
            (synchronously on the collector thread) and rebinds ONLY the conn
            freevar to a PerInvocationConn. Scheduling is Event/Barrier based;
            there are no sleeps."""

            _clone: Callable[[], object]
            _inv: dict
            _thread: threading.Thread | None
            daemon: bool

            def __new__(cls, interval, fn):
                fv = fn.__code__.co_freevars
                if "conn" not in fv or "token" not in fv:
                    pytest.fail("callback shape drift: freevars=%r" % (fv,))
                cells = fn.__closure__
                token = cells[fv.index("token")].cell_contents
                if token is None:
                    pytest.fail("callback token cell is None at spawn")
                real_conn = cells[fv.index("conn")].cell_contents
                with attribution._lock:
                    ordinal = len(attribution.tokens) + 1
                    attribution.tokens.append(token)
                    is_tracked = ordinal == 1
                    proxy = PerInvocationConn(real_conn, ordinal, is_tracked, token)
                    # B is the quality collector (ordinal 3). The tracked
                    # invocation and B carry test-provided pre-call gates; every
                    # other watchdog gets an auto gate released at cancel(),
                    # after the production token invalidation.
                    auto_gate = False
                    if is_tracked:
                        gate = attribution._gate
                    elif ordinal == 3:
                        gate = attribution._later_gate
                    else:
                        gate = threading.Event()
                        auto_gate = True
                    budget = attribution._mod._COLLECTOR_BUDGETS.get(id(real_conn))
                    inv = {"ordinal": ordinal, "is_tracked": is_tracked,
                           "token": token, "gate": gate, "auto_gate": auto_gate,
                           "proxy": proxy,
                           "slice_end": budget["end"] if budget else None,
                           "started": threading.Event(),
                           "fired": threading.Event(),
                           "done": threading.Event(),
                           "quiescent": threading.Event()}
                    attribution.invocations.append(inv)
                new_cells = tuple(
                    types.CellType(proxy) if fv[i] == "conn" else cells[i]
                    for i in range(len(fv)))
                clone = types.FunctionType(fn.__code__, fn.__globals__,
                                           fn.__name__, fn.__defaults__,
                                           closure=new_cells)
                clone.__kwdefaults__ = fn.__kwdefaults__
                clone.__dict__.update(fn.__dict__)
                inst = super().__new__(cls)
                inst._clone = clone
                inst._inv = inv
                return inst

            def __init__(self, interval, fn):
                self.daemon = True
                self._thread = None

            def start(self):
                clone = self._clone
                inv = self._inv

                def run():
                    inv["started"].set()
                    if inv["is_tracked"]:
                        attribution.tracked_started.set()
                    elif inv["ordinal"] == 3:
                        attribution.b_started.set()
                    gate = inv["gate"]
                    if gate is None and inv["ordinal"] == 3 and attribution._later_delay_alias > 0:
                        gate = attribution.tracked_done
                    if gate is not None:
                        assert gate.wait(15), (
                            "pre-call gate never opened (ordinal %d)" % inv["ordinal"])
                    slice_end = inv["slice_end"]
                    if slice_end is not None:
                        # Fire at/after the slice end so the production
                        # no-early-mark guard passes and the interrupt path
                        # is exercised (the callback stands down before it).
                        deadline_wait = time.monotonic() + 10
                        while time.monotonic() < slice_end:
                            assert time.monotonic() < deadline_wait, "slice wait stuck"
                            time.sleep(0.005)
                    inv["fired"].set()
                    try:
                        clone()
                    finally:
                        inv["done"].set()
                        inv["quiescent"].set()
                        if inv["is_tracked"]:
                            attribution.tracked_done.set()

                self._thread = threading.Thread(target=run, daemon=True)
                self._thread.start()

            def cancel(self):
                # Production invalidates the token BEFORE cancel(); an auto
                # gate opened here releases that watchdog after invalidation.
                # Test-provided gates are never auto-released: a held callback
                # outlives the join timeout.
                if self._inv.get("auto_gate"):
                    self._inv["gate"].set()

            def join(self, timeout=None):
                if attribution._open_gate_on_join and self._inv["is_tracked"]:
                    g = self._inv["gate"]
                    if g is not None:
                        g.set()
                if self._thread is not None:
                    self._thread.join(timeout if timeout is not None else 15)

        self.timer_factory = WrappedTimer
        monkeypatch.setattr(mod.threading, "Timer", WrappedTimer, raising=False)
        real_connect = mod._connect

        class BaseConn:
            def __init__(self, real):
                self._real = real

            def set_progress_handler(self, *a, **k):
                pass  # keep interrupt sources limited to watchdog callbacks

            def __getattr__(self, name):
                return getattr(self._real, name)

        monkeypatch.setattr(mod, "_connect",
                            lambda *a, **k: BaseConn(real_connect(*a, **k)))

    def invocation(self, ordinal):
        return self.invocations[ordinal - 1]

    def release(self, ordinal):
        g = self.invocations[ordinal - 1]["gate"]
        assert g is not None, "invocation %d has no pre-call gate" % ordinal
        g.set()

    def release_all(self):
        for inv in self.invocations:
            if inv["gate"] is not None:
                inv["gate"].set()

    def stale_records(self):
        return [r for r in self.ledger if r["is_tracked"]]

    @property
    def stale_interrupt(self):
        return {"seen": bool(self.stale_records())}

    def assert_distinct_tokens(self):
        assert len(self.tokens) >= 3, (
            "expected at least 3 collectors, got %d" % len(self.tokens))
        assert len(set(id(t) for t in self.tokens)) == len(self.tokens), (
            "production tokens are not distinct per collector")

    def make_watchdog(self, real_conn, token, active_watchdog, watchdog_lock,
                      state, job_deadline, *, gate=None):
        """Build one production-shaped watchdog closure and clone it through the
        SAME Timer factory path, with a caller-supplied base connection. Used by
        the direct concurrency probe: the production watchdog_lock is held across
        interrupt(), so two production callbacks never interrupt simultaneously;
        this probe exercises the attribution wrapper itself, in parallel, with a
        fake base connection and barriers. Returns the invocation record."""
        import threading
        conn = real_conn  # bind conn as a freevar, matching the production shape
        def _watchdog_fire():
            with watchdog_lock:
                if active_watchdog[0] is not token:
                    return  # stale callback: this collector already ended
                state["slice"] = time.monotonic() < job_deadline
                try:
                    conn.interrupt()
                except Exception:
                    pass
        timer = self.timer_factory(0.0, _watchdog_fire)
        inv = timer._inv
        # The probe controls overlap via pre_delegate, not the pre-call gate.
        # Use an already-open gate so the wrapper fires immediately; a caller
        # gate (if any) replaces it.
        open_gate = threading.Event()
        open_gate.set()
        inv["gate"] = gate if gate is not None else open_gate
        inv["auto_gate"] = False
        timer.daemon = True
        timer.start()
        return inv


def _load_metrics(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "smallgroup_metrics", SOURCE / "scripts/metrics_snapshot.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "TOOLQ_ROOT", tmp_path)
    monkeypatch.setattr(mod, "LEDGER_DIR", tmp_path / "ledger")
    monkeypatch.setattr(mod, "_git_dirty_count", lambda _: 0)
    monkeypatch.setattr(mod.subprocess, "check_output", lambda *a, **k: "fixture-head")
    monkeypatch.setattr(mod, "collect_runtime", lambda: pytest.fail("probed runtime"))
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: pytest.fail("scanned filesystem"))
    db = tmp_path / "memory.db"
    with sqlite3.connect(db) as c:
        c.execute("PRAGMA journal_mode=WAL")
        for table in ("raw_turns", "distilled_points", "rag_chunks"):
            c.execute("CREATE TABLE " + table + "(id INTEGER PRIMARY KEY)")
            c.execute("INSERT INTO " + table + " VALUES(1)")
    return mod, db, tmp_path / "metrics.json"


@pytest.fixture
def metrics(tmp_path, monkeypatch):
    return _load_metrics(tmp_path, monkeypatch)


def _fake_metrics():
    return {
        "schema_version": 12, "measurement_contract": "S2.3-R5",
        "ts_utc": "2026-12-01T00:00:00+00:00", "timezone": "UTC", "run_id": "fixture",
        "db": {t: {"rowcount": 1, "watermark": 1}
               for t in ("raw_turns", "distilled_points", "rag_chunks")},
        "coverage": {}, "quality": {}, "orphan": {}, "review": {},
        "degraded": [], "context": {}, "lock": {}, "latency": {},
        "admission": {}, "runtime": {}, "watchdog": {},
        "backend_provenance": {}, "disk_context": {}, "cleanliness": {},
        "source": {"head": "fixture", "dirty": False, "dirty_count": 0},
    }


def test_c2_deadline_before_write_leaves_no_orphan_pending(metrics, monkeypatch):
    mod, db, out = metrics
    out.write_text('{"ts_utc":"old"}')

    def slow_build(*a, **k):
        time.sleep(0.15)
        return _fake_metrics()

    monkeypatch.setattr(mod, "build_metrics", slow_build)
    with pytest.raises(TimeoutError, match="METRICS_DEADLINE_EXCEEDED"):
        mod.refresh_readonly_snapshot(db, out, budget_sec=0.05)
    assert out.read_text() == '{"ts_utc":"old"}'
    assert list(out.parent.glob("*.pending")) == []


def test_c5_reaper_keeps_newest_and_foreign_removes_old(metrics):
    mod, db, out = metrics
    out.parent.mkdir(parents=True, exist_ok=True)
    old = out.with_name(out.name + "." + "a" * 32 + ".pending")
    new = out.with_name(out.name + "." + "b" * 32 + ".pending")
    foreign = out.with_name("unrelated.txt")
    old.write_bytes(b"old")
    new.write_bytes(b"new")
    foreign.write_bytes(b"foreign")
    now = time.time()
    os.utime(old, (now - 25 * 3600, now - 25 * 3600))
    os.utime(new, (now, now))
    assert mod.refresh_readonly_snapshot(db, out)["status"] == "SNAPSHOT_PUBLISHED"
    assert not old.exists()
    assert new.exists()
    assert foreign.exists()


def test_c5_reaper_keeps_newest_even_when_old(metrics):
    mod, db, out = metrics
    out.parent.mkdir(parents=True, exist_ok=True)
    newest = out.with_name(out.name + "." + "c" * 32 + ".pending")
    other = out.with_name(out.name + "." + "d" * 32 + ".pending")
    newest.write_bytes(b"newest")
    other.write_bytes(b"other")
    now = time.time()
    os.utime(newest, (now - 25 * 3600, now - 25 * 3600))
    os.utime(other, (now - 26 * 3600, now - 26 * 3600))
    assert mod.refresh_readonly_snapshot(db, out)["status"] == "SNAPSHOT_PUBLISHED"
    assert newest.exists()
    assert not other.exists()


def test_c6a_result_includes_collector_timing(metrics):
    mod, db, out = metrics
    diagnostics = {}
    result = mod.refresh_readonly_snapshot(db, out, diagnostics=diagnostics)
    assert result["status"] == "SNAPSHOT_PUBLISHED"
    assert "collectors" in result
    assert "db" in result["collectors"]



def _make_install(tmp_path, metrics_code, distill_code, vector_code):
    root = tmp_path / "install"
    (root / "bin").mkdir(parents=True)
    (root / "scripts").mkdir()
    data = tmp_path / "data"
    data.mkdir()
    (root / "bin/clm_librarian_distill_runner.ps1").write_bytes(
        (SOURCE / "bin/clm_librarian_distill_runner.ps1").read_bytes())
    py = sys.executable.replace("'", "''")
    (root / "bin/clm_python.ps1").write_text(
        "function Resolve-ClmPython { return '" + py + "' }")
    (root / "scripts/metrics_snapshot.py").write_text(metrics_code)
    (root / "bin/clm_librarian_distill.py").write_text(distill_code)
    (root / "bin/clm_librarian_vector.py").write_text(vector_code)
    return root, data


def test_c6b_runner_log_timestamps_are_fresh(tmp_path):
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    metrics_code = "import os,sys,pathlib\np=pathlib.Path(os.environ['CLAUDE_MEM_HOME'])/'calls'\nwith p.open('a') as f: f.write(pathlib.Path(__file__).name+' '+repr(sys.argv[1:])+'\\n')\n"
    distill_code = metrics_code + "import time\ntime.sleep(1.2)\n"
    root, data = _make_install(tmp_path, metrics_code, distill_code, metrics_code)
    env = os.environ.copy()
    env["CLAUDE_MEM_HOME"] = str(data)
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-File",
         str(root / "bin/clm_librarian_distill_runner.ps1")],
        env=env, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    log = (data / "logs/librarian-distill.log").read_text(encoding="utf-8")
    stamps = re.findall(r"\[(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[^\]]*)\]", log)
    assert len(stamps) >= 3, log
    # A single captured timestamp emits 3 identical stamps. Per-line Get-Date
    # calls sample the clock at each phase (the distill child sleeps 1.2s
    # between "start" and "end").
    assert len(set(stamps)) >= 2, "log timestamps frozen: " + repr(stamps)
    parsed = [datetime.fromisoformat(s) for s in stamps]
    assert parsed == sorted(parsed), "log timestamps not monotonic: " + repr(stamps)



def test_c8_wallclock_watchdog_flags_opcode_starved_stall(metrics, monkeypatch):
    """A sleep UDF runs ~1 opcode per call, so a 1000-opcode progress handler
    does not fire during the stall; the wall-clock watchdog fires at slice_end
    regardless of opcode progress. conn.interrupt() lands at the next opcode
    boundary after the UDF returns, so the sleep itself runs to completion
    (1.5s)."""
    mod, db, out = metrics
    interrupted = {"seen": False}

    def sleep_stall(conn):
        conn.create_function("sleep_udf", 1, lambda x: time.sleep(1.5) or x)
        try:
            conn.execute("SELECT sleep_udf(1)").fetchone()
        except sqlite3.OperationalError:
            interrupted["seen"] = True
        return {t: {"rowcount": 1, "watermark": 1}
                for t in ("raw_turns", "distilled_points", "rag_chunks")}

    monkeypatch.setattr(mod, "collect_db", sleep_stall)
    diagnostics = {}
    started = time.monotonic()
    try:
        mod.refresh_readonly_snapshot(db, out, budget_sec=3.0, diagnostics=diagnostics)
    except TimeoutError:
        pass
    elapsed = time.monotonic() - started
    entry = diagnostics.get("collectors", {}).get("db", {})
    # The slice-overrun flag comes from the wall-clock watchdog; the opcode
    # handler is starved during the sleep.
    assert entry.get("budget_slice_exceeded") is True, diagnostics
    assert "db_budget_exhausted" in diagnostics.get("degraded", []), diagnostics
    # The interrupt is delivered after the UDF returns.
    assert interrupted["seen"] is True, "interrupt was never delivered"
    # The sleep runs to its natural return; the elapsed window is bounded.
    assert 1.4 <= elapsed < 2.8, "unexpected elapsed %.3f" % elapsed


def test_c8_multi_statement_stall_stops_at_slice(tmp_path, monkeypatch):
    """Every table view stalls inside a sleep UDF (~1 opcode per call), so the
    collector runs many short statements back to back. The wall-clock watchdog
    fires at the db slice end; the scenario exercises the collector budget gate
    across the whole table list, not just the statement in flight. The trace
    records each statement start and each interrupt call."""
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    # Replace the fixture tables with stalling views over the full table list.
    setup = sqlite3.connect(db)
    for t in ("raw_turns", "distilled_points", "rag_chunks"):
        setup.execute("DROP TABLE " + t)
    for t in mod.TABLES:
        setup.execute("CREATE VIEW [" + t + "] AS SELECT stall_udf(1) AS id")
    setup.commit()
    setup.close()
    events = []
    real_connect = mod._connect

    class TracingConn:
        def __init__(self, real):
            self._real = real
            real.create_function("stall_udf", 1, lambda x: time.sleep(0.2) or x)

        def execute(self, sql, *a, **k):
            events.append(("exec", time.monotonic(), sql))
            return self._real.execute(sql, *a, **k)

        def interrupt(self):
            events.append(("interrupt", time.monotonic(), ""))
            return self._real.interrupt()

        def __getattr__(self, name):
            return getattr(self._real, name)

    monkeypatch.setattr(mod, "_connect",
                        lambda *a, **k: TracingConn(real_connect(*a, **k)))
    monkeypatch.setattr(mod, "collect_runtime", lambda: {})
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: {})
    diagnostics = {}
    started = time.monotonic()
    mod.refresh_readonly_snapshot(db, out, budget_sec=3.0, diagnostics=diagnostics)
    elapsed = time.monotonic() - started
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert entry.get("budget_slice_exceeded") is True, diagnostics
    assert "db_budget_exhausted" in diagnostics.get("degraded", []), diagnostics
    # The db collector stops at its slice; the whole run covers the slice end
    # plus the remaining collectors.
    assert elapsed < 2.0, "collector walked past its slice: %.3fs" % elapsed
    first_int = next((t for k, t, _ in events if k == "interrupt"), None)
    assert first_int is not None, "watchdog never interrupted"
    # Statements started after the first interrupt: the finally-block flush
    # ("SELECT 1") and the later collectors' own queries; the trace counts
    # collect_db table statements separately.
    db_sql = [sql for k, t, sql in events
              if k == "exec" and t > first_int
              and ("COUNT(*) FROM [" in sql or "MAX(id) FROM [" in sql
                   or "MAX(rowid) FROM [" in sql)]
    assert len(db_sql) <= 1, (
        "collect_db started %d table statements after the interrupt: %r"
        % (len(db_sql), db_sql))


def _stalling_views(mod, db):
    """Replace the fixture tables with views that stall in a sleep UDF."""
    setup = sqlite3.connect(db)
    for t in ("raw_turns", "distilled_points", "rag_chunks"):
        setup.execute("DROP TABLE " + t)
    for t in mod.TABLES:
        setup.execute("CREATE VIEW [" + t + "] AS SELECT stall_udf(1) AS id")
    setup.commit()
    setup.close()


def _install_stall_connect(mod, monkeypatch):
    real_connect = mod._connect

    class StallConn:
        def __init__(self, real):
            self._real = real
            real.create_function("stall_udf", 1, lambda x: time.sleep(0.2) or x)

        def __getattr__(self, name):
            return getattr(self._real, name)

    monkeypatch.setattr(mod, "_connect",
                        lambda *a, **k: StallConn(real_connect(*a, **k)))
    monkeypatch.setattr(mod, "collect_runtime", lambda: {})
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: {})

def _install_recording_mark(mod, monkeypatch):
    """Wrap the single overrun writer and log each recording source.

    The collector-exit checkpoint records the overrun when no earlier path
    did, so the slice flag alone does not identify which path recorded it.
    A path-specific scenario observes the source of the first successful
    recording to tell its own path apart from the exit checkpoint.
    """
    recorded = []
    real_mark = mod._mark_overrun

    def recording_mark(state, budget, within_job, source):
        real_mark(state, budget, within_job, source)
        if budget.get("overrun") and budget.get("source") == source:
            recorded.append(source)

    monkeypatch.setattr(mod, "_mark_overrun", recording_mark)
    return recorded


def test_c8_descheduled_watchdog_gate_records_overrun(tmp_path, monkeypatch):
    """The first watchdog callback is held until after cancel (a descheduled
    thread); the later collectors keep their real timers. The db collector
    runs past its slice end and stops at the statement gate. The scenario
    exercises the gate path of the slice-overrun recording: the collector
    result carries the slice flag and the degraded alarm even though no
    watchdog callback fired during the collector."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    _stalling_views(mod, db)
    _install_stall_connect(mod, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    release = threading.Event()
    real_timer = mod.threading.Timer
    spawned = []

    class MaybeDelayedTimer:
        _fn: Callable[[], object]
        _thread: threading.Thread | None
        daemon: bool
        def __new__(cls, interval, fn):
            spawned.append(1)
            if len(spawned) == 1:
                inst = super().__new__(cls)
                inst._fn = fn
                inst._thread = None
                inst.daemon = True
                return inst
            return real_timer(interval, fn)

        def start(self):
            def run():
                assert release.wait(15), "held callback never released"
                self._fn()
            self._thread = threading.Thread(target=run, daemon=True)
            self._thread.start()

        def cancel(self):
            pass

        def join(self, timeout=None):
            if self._thread is not None:
                self._thread.join(timeout)

    monkeypatch.setattr(mod.threading, "Timer", MaybeDelayedTimer, raising=False)
    diagnostics = {}
    try:
        result = mod.refresh_readonly_snapshot(db, out, budget_sec=6.0,
                                               diagnostics=diagnostics)
    finally:
        release.set()
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert entry.get("budget_slice_exceeded") is True, (
        "gate-stopped collector without slice flag: %r" % diagnostics)
    assert "db_budget_exhausted" in diagnostics.get("degraded", []), (
        "gate-stopped collector without degraded alarm: %r" % diagnostics)
    assert "gate" in recorded, (
        "descheduled-gate overrun recorded by another path: %r" % recorded)
    assert result["status"] == "SNAPSHOT_PUBLISHED"
    published = json.loads(out.read_text(encoding="utf-8"))
    assert len(published["db"]) < len(mod.TABLES), (
        "collector did not stop at its slice: %r" % sorted(published["db"]))


def test_c8_handler_path_records_overrun(tmp_path, monkeypatch):
    """The watchdog callback is held for the whole run; the db collector runs
    a long recursive statement that crosses the slice end on opcode
    boundaries, so the progress handler is the path that records the overrun.
    The collector result carries the slice flag and the degraded alarm."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    release = threading.Event()

    class HeldTimer:
        _fn: Callable[[], object]
        _thread: threading.Thread | None
        daemon: bool
        def __init__(self, interval, fn):
            self._fn = fn
            self._thread = None
            self.daemon = True

        def start(self):
            def run():
                assert release.wait(20), "held callback never released"
                self._fn()
            self._thread = threading.Thread(target=run, daemon=True)
            self._thread.start()

        def cancel(self):
            pass

        def join(self, timeout=None):
            if self._thread is not None:
                self._thread.join(timeout)

    monkeypatch.setattr(mod.threading, "Timer", HeldTimer, raising=False)

    def long_statement(conn):
        try:
            conn.execute(
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n "
                "WHERE x<30000000) SELECT SUM(x) FROM n").fetchone()
        except sqlite3.OperationalError:
            pass
        return {t: {"rowcount": 1, "watermark": 1}
                for t in ("raw_turns", "distilled_points", "rag_chunks")}

    monkeypatch.setattr(mod, "collect_db", long_statement)
    monkeypatch.setattr(mod, "collect_runtime", lambda: {})
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: {})
    diagnostics = {}
    try:
        mod.refresh_readonly_snapshot(db, out, budget_sec=20.0,
                                      diagnostics=diagnostics)
    finally:
        release.set()
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert entry.get("budget_slice_exceeded") is True, (
        "handler-stopped collector without slice flag: %r" % diagnostics)
    assert "db_budget_exhausted" in diagnostics.get("degraded", []), (
        "handler-stopped collector without degraded alarm: %r" % diagnostics)
    assert "progress_handler" in recorded, (
        "handler-path overrun recorded by another path: %r" % recorded)


def test_c8_gate_only_without_any_callback(tmp_path, monkeypatch):
    """The db watchdog callback is held until after cancel and the opcode
    progress handler is disabled on the snapshot connection; each stalling
    statement runs ~1 opcode. The statement gate stops the db collector before
    its exit. The collector result carries the slice flag and the degraded
    alarm, and the overrun is recorded by the gate path."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    _stalling_views(mod, db)
    _install_stall_connect(mod, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    release = threading.Event()
    real_timer = mod.threading.Timer
    spawned = []

    class FirstHeldTimer:
        _fn: Callable[[], object]
        _thread: threading.Thread | None
        daemon: bool
        def __new__(cls, interval, fn):
            spawned.append(1)
            if len(spawned) == 1:
                inst = super().__new__(cls)
                inst._fn = fn
                inst._thread = None
                inst.daemon = True
                return inst
            return real_timer(interval, fn)

        def start(self):
            def run():
                assert release.wait(15), "held callback never released"
                self._fn()
            self._thread = threading.Thread(target=run, daemon=True)
            self._thread.start()

        def cancel(self):
            pass

        def join(self, timeout=None):
            if self._thread is not None:
                self._thread.join(timeout)

    monkeypatch.setattr(mod.threading, "Timer", FirstHeldTimer, raising=False)
    # Disable the opcode progress handler on the snapshot connection: each
    # stalling statement runs ~1 opcode, and the handler is the path this
    # scenario excludes. The statement gate is the path that stops the
    # collector before its exit; the recording-source observation below
    # distinguishes it from the collector-exit checkpoint.
    real_connect = mod._connect

    class NoHandlerConn:
        def __init__(self, real):
            self._real = real

        def set_progress_handler(self, *a, **k):
            pass

        def __getattr__(self, name):
            return getattr(self._real, name)

    monkeypatch.setattr(mod, "_connect",
                        lambda *a, **k: NoHandlerConn(real_connect(*a, **k)))
    diagnostics = {}
    try:
        result = mod.refresh_readonly_snapshot(db, out, budget_sec=6.0,
                                               diagnostics=diagnostics)
    finally:
        release.set()
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert entry.get("budget_slice_exceeded") is True, (
        "gate-only collector without slice flag: %r" % diagnostics)
    assert "db_budget_exhausted" in diagnostics.get("degraded", []), (
        "gate-only collector without degraded alarm: %r" % diagnostics)
    assert "gate" in recorded, (
        "gate-only overrun recorded by another path: %r" % recorded)
    assert result["status"] == "SNAPSHOT_PUBLISHED"
    published = json.loads(out.read_text(encoding="utf-8"))
    assert len(published["db"]) < len(mod.TABLES), (
        "collector did not stop at its slice: %r" % sorted(published["db"]))


def test_c8_last_statement_crosses_slice_with_descheduled_watchdog(tmp_path, monkeypatch):
    """The last table statement starts before the slice end and returns after
    it: COUNT(*) over a one-row view is opcode-free, MAX(id) evaluates a sleep
    UDF per row. The db watchdog callback is held until after cancel and the
    real progress handler stays installed but never reaches its opcode
    threshold. The collector-exit checkpoint is the path that records the
    overrun; the collector result carries the slice flag and the degraded
    alarm."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    setup = sqlite3.connect(db)
    # The three core tables stay fast real tables; a stalling view is appended
    # as the LAST table, so its MAX(id) is the final statement of collect_db.
    setup.execute("CREATE VIEW [slow_tail] AS SELECT stall_udf(1) AS id")
    setup.commit()
    setup.close()
    monkeypatch.setattr(mod, "TABLES",
                        ["raw_turns", "distilled_points", "rag_chunks", "slow_tail"])
    # Lengthen the stall so MAX(id) crosses the 0.5s minimum slice.
    real_connect = mod._connect

    class LongStallConn:
        def __init__(self, real):
            self._real = real
            real.create_function("stall_udf", 1, lambda x: time.sleep(1.2) or x)

        def __getattr__(self, name):
            return getattr(self._real, name)

    monkeypatch.setattr(mod, "_connect",
                        lambda *a, **k: LongStallConn(real_connect(*a, **k)))
    release = threading.Event()
    real_timer = mod.threading.Timer
    spawned = []

    class FirstHeldTimer:
        _fn: Callable[[], object]
        _thread: threading.Thread | None
        daemon: bool
        def __new__(cls, interval, fn):
            spawned.append(1)
            if len(spawned) == 1:
                inst = super().__new__(cls)
                inst._fn = fn
                inst._thread = None
                inst.daemon = True
                return inst
            return real_timer(interval, fn)

        def start(self):
            def run():
                assert release.wait(15), "held callback never released"
                self._fn()
            self._thread = threading.Thread(target=run, daemon=True)
            self._thread.start()

        def cancel(self):
            pass

        def join(self, timeout=None):
            if self._thread is not None:
                self._thread.join(timeout)

    monkeypatch.setattr(mod.threading, "Timer", FirstHeldTimer, raising=False)
    diagnostics = {}
    try:
        result = mod.refresh_readonly_snapshot(db, out, budget_sec=6.0,
                                               diagnostics=diagnostics)
    finally:
        release.set()
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert entry.get("budget_slice_exceeded") is True, (
        "last-statement overrun without slice flag: %r" % diagnostics)
    assert "db_budget_exhausted" in diagnostics.get("degraded", []), (
        "last-statement overrun without degraded alarm: %r" % diagnostics)
    assert result["status"] == "SNAPSHOT_PUBLISHED"
    assert "collector_exit" in recorded, (
        "last-statement overrun recorded by another path: %r" % recorded)


def test_c8_exception_after_slice_records_overrun(tmp_path, monkeypatch):
    """The collector raises after its slice end has passed: a sleep UDF runs
    past the slice inside the last statement, then the collector raises. The
    watchdog callback is held until after cleanup. The collector-exit
    checkpoint runs on the exception path too, and the single serializer
    carries the slice flag and the aggregate degraded alarm into diagnostics
    -- the structure the CLI prints in its FAILED JSON -- before the error
    propagates."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    release = threading.Event()

    class HeldTimer:
        _fn: Callable[[], object]
        _thread: threading.Thread | None
        daemon: bool
        def __init__(self, interval, fn):
            self._fn = fn
            self._thread = None
            self.daemon = True

        def start(self):
            def run():
                assert release.wait(15), "held callback never released"
                self._fn()
            self._thread = threading.Thread(target=run, daemon=True)
            self._thread.start()

        def cancel(self):
            pass

        def join(self, timeout=None):
            if self._thread is not None:
                self._thread.join(timeout)

    monkeypatch.setattr(mod.threading, "Timer", HeldTimer, raising=False)

    def stall_then_raise(conn):
        conn.create_function("stall_udf", 1, lambda x: time.sleep(1.2) or x)
        conn.execute("SELECT stall_udf(1)").fetchone()
        raise RuntimeError("collector failed after the slice")

    monkeypatch.setattr(mod, "collect_db", stall_then_raise)
    monkeypatch.setattr(mod, "collect_runtime", lambda: {})
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: {})
    diagnostics = {}
    try:
        with pytest.raises(RuntimeError, match="collector failed after the slice"):
            mod.refresh_readonly_snapshot(db, out, budget_sec=6.0,
                                           diagnostics=diagnostics)
    finally:
        release.set()
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert entry.get("budget_slice_exceeded") is True, (
        "exception-path overrun without slice flag: %r" % diagnostics)
    assert "collector_exit" in recorded, (
        "exception-path overrun recorded by another path: %r" % recorded)
    assert "db_budget_exhausted" in diagnostics.get("degraded", []), (
        "exception-path overrun without aggregate degraded alarm: %r" % diagnostics)

@pytest.mark.parametrize("mark", ["gate", "progress_handler", "watchdog", "collector_exit"])
@pytest.mark.parametrize("exit_path", ["publish", "exception", "job_deadline"])
def test_c8_soundness_matrix_mark_exit(tmp_path, monkeypatch, mark, exit_path):
    """One-sided soundness across the mark-path x exit-path matrix. Each cell
    forces one recording path (gate / progress handler / watchdog / collector
    exit) and one exit path (published snapshot / collector exception / job
    deadline timeout). The assertions read the real output of each exit: the
    publish exit parses the artifact file the consumer reads and checks the
    collector entry flag plus the degraded alarm there; the exception and
    job-deadline exits leave no artifact behind, so they check the
    diagnostics structure the CLI serializes into its error-status JSON.
    A recorded overrun always carries the slice flag and the aggregate
    degraded alarm in that output."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    release = threading.Event()
    real_timer = mod.threading.Timer
    spawned = []
    hold_watchdog = mark in ("gate", "progress_handler", "collector_exit", "watchdog")
    # The watchdog cell holds its db callback on a separate event released
    # by the collector body after the slice end, so the callback always
    # records at now >= slice_end instead of racing the Timer resolution.
    wd_release = threading.Event()

    class MaybeHeldTimer:
        _fn: Callable[[], object]
        _thread: threading.Thread | None
        daemon: bool
        def __new__(cls, interval, fn):
            spawned.append(1)
            if hold_watchdog and len(spawned) == 1:
                inst = super().__new__(cls)
                inst._fn = fn
                inst._thread = None
                inst.daemon = True
                return inst
            return real_timer(interval, fn)

        def start(self):
            def run():
                gate = wd_release if mark == "watchdog" else release
                assert gate.wait(15), "held callback never released"
                self._fn()
            self._thread = threading.Thread(target=run, daemon=True)
            self._thread.start()

        def cancel(self):
            pass

        def join(self, timeout=None):
            if self._thread is not None:
                self._thread.join(timeout)

    monkeypatch.setattr(mod.threading, "Timer", MaybeHeldTimer, raising=False)
    disable_handler = mark in ("gate", "watchdog", "collector_exit")
    real_connect = mod._connect

    class MaybeNoHandlerConn:
        def __init__(self, real):
            self._real = real

        def set_progress_handler(self, *a, **k):
            if disable_handler:
                return
            return self._real.set_progress_handler(*a, **k)

        def __getattr__(self, name):
            return getattr(self._real, name)

    monkeypatch.setattr(mod, "_connect",
                        lambda *a, **k: MaybeNoHandlerConn(real_connect(*a, **k)))
    monkeypatch.setattr(mod, "collect_runtime", lambda: {})
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: {})

    if mark == "progress_handler":
        def body(conn):
            try:
                conn.execute(
                    "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n "
                    "WHERE x<30000000) SELECT SUM(x) FROM n").fetchone()
            except sqlite3.OperationalError:
                pass
            if exit_path == "exception":
                raise RuntimeError("matrix collector error")
            return {t: {"rowcount": 1, "watermark": 1}
                    for t in ("raw_turns", "distilled_points", "rag_chunks")}
        monkeypatch.setattr(mod, "collect_db", body)
        budget = 20.0 if exit_path != "job_deadline" else 0.6
    else:
        if mark == "gate":
            _stalling_views(mod, db)
            _install_stall_connect(mod, monkeypatch)
        if mark == "watchdog":
            # One opcode-free UDF statement crosses the slice while the
            # held watchdog callback is released after the slice end;
            # there is no inter-statement gate check during the statement,
            # so the watchdog is the path that records the overrun.
            real_connectw = mod._connect

            class WatchdogStallConn:
                def __init__(self, real):
                    self._real = real
                    real.create_function("stall_udf", 1, lambda x: time.sleep(1.2) or x)

                def set_progress_handler(self, *a, **k):
                    if disable_handler:
                        return
                    return self._real.set_progress_handler(*a, **k)

                def __getattr__(self, name):
                    return getattr(self._real, name)

            monkeypatch.setattr(mod, "_connect",
                                lambda *a, **k: WatchdogStallConn(real_connectw(*a, **k)))

            def watchdog_body(conn):
                try:
                    conn.execute("SELECT stall_udf(1)").fetchone()
                except sqlite3.OperationalError:
                    # The watchdog recorded the overrun and interrupted the
                    # statement; the collector swallows the interrupt like
                    # the real table loop does.
                    pass
                # Release the held db watchdog callback once the slice end
                # has passed, so it records at now >= slice_end (a free
                # one-shot Timer can fire a few ms early and stand down
                # under the no-early-mark guard, never re-firing). Then
                # wait until the watchdog path has recorded before the
                # collector returns, so the collector-exit checkpoint
                # cannot win the race.
                slice_end = mod._COLLECTOR_BUDGETS[id(conn)]["end"]
                deadline_wait = time.monotonic() + 10
                while time.monotonic() < slice_end:
                    assert time.monotonic() < deadline_wait, "slice wait stuck"
                    time.sleep(0.005)
                wd_release.set()
                while "watchdog" not in recorded:
                    assert time.monotonic() < deadline_wait, "watchdog never recorded"
                    time.sleep(0.005)
                if exit_path == "exception":
                    raise RuntimeError("matrix collector error")
                return {t: {"rowcount": 1, "watermark": 1}
                        for t in ("raw_turns", "distilled_points", "rag_chunks")}

            monkeypatch.setattr(mod, "collect_db", watchdog_body)
        if mark == "collector_exit":
            # Keep the core tables fast; a stalling view appended as the
            # last table makes its MAX(id) the final statement, so the
            # collector-exit checkpoint (not the gate) records the overrun.
            setup = sqlite3.connect(db)
            setup.execute("CREATE VIEW [slow_tail] AS SELECT stall_udf(1) AS id")
            setup.commit()
            setup.close()
            monkeypatch.setattr(mod, "TABLES",
                                ["raw_turns", "distilled_points", "rag_chunks", "slow_tail"])
            real_connect2 = mod._connect

            class LongStallConn:
                def __init__(self, real):
                    self._real = real
                    real.create_function("stall_udf", 1, lambda x: time.sleep(1.2) or x)

                def set_progress_handler(self, *a, **k):
                    if disable_handler:
                        return
                    return self._real.set_progress_handler(*a, **k)

                def __getattr__(self, name):
                    return getattr(self._real, name)

            monkeypatch.setattr(mod, "_connect",
                                lambda *a, **k: LongStallConn(real_connect2(*a, **k)))
        if exit_path == "exception" and mark != "watchdog":
            real_db = mod.collect_db

            def raising_db(conn):
                real_db(conn)
                raise RuntimeError("matrix collector error")

            monkeypatch.setattr(mod, "collect_db", raising_db)
        budget = 6.0 if exit_path != "job_deadline" else 0.6

    diagnostics = {}
    result = None
    try:
        if exit_path == "exception":
            with pytest.raises(RuntimeError, match="matrix collector error"):
                mod.refresh_readonly_snapshot(db, out, budget_sec=budget,
                                              diagnostics=diagnostics)
        elif exit_path == "job_deadline":
            with pytest.raises(TimeoutError):
                mod.refresh_readonly_snapshot(db, out, budget_sec=budget,
                                              diagnostics=diagnostics)
        else:
            result = mod.refresh_readonly_snapshot(db, out, budget_sec=budget,
                                                   diagnostics=diagnostics)
    finally:
        release.set()
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert entry.get("budget_slice_exceeded") is True, (
        "mark=%s exit=%s: overrun without slice flag: %r" % (mark, exit_path, diagnostics))
    assert mark in recorded, (
        "mark=%s exit=%s: overrun recorded by another path: %r" % (mark, exit_path, recorded))
    assert "db_budget_exhausted" in diagnostics.get("degraded", []), (
        "mark=%s exit=%s: overrun without aggregate degraded alarm: %r"
        % (mark, exit_path, diagnostics))
    if exit_path == "publish":
        assert result is not None
        assert result["status"] == "SNAPSHOT_PUBLISHED"
        # Read the object the consumer reads: the artifact file itself.
        published = json.loads(out.read_text(encoding="utf-8"))
        art_entry = published.get("collectors", {}).get("db", {})
        assert art_entry.get("budget_slice_exceeded") is True, (
            "mark=%s: artifact collector entry without slice flag: %r"
            % (mark, published.get("collectors")))
        assert "db_budget_exhausted" in published.get("degraded", []), (
            "mark=%s: published artifact without budget alarm: %r"
            % (mark, published.get("degraded")))


def test_c8_publish_reread_carries_overrun(tmp_path, monkeypatch):
    """Publish, then re-read the artifact from disk and parse it: the object
    the consumer reads must carry the slice flag in the collector entry and
    the degraded alarm after the write/replace roundtrip, not only in the
    in-process result. The db collector stalls past its slice on a sleep UDF
    view while its watchdog callback is held until after cleanup, so the
    collector-exit checkpoint records the overrun."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    setup = sqlite3.connect(db)
    setup.execute("CREATE VIEW [slow_tail] AS SELECT stall_udf(1) AS id")
    setup.commit()
    setup.close()
    monkeypatch.setattr(mod, "TABLES",
                        ["raw_turns", "distilled_points", "rag_chunks", "slow_tail"])
    real_connect = mod._connect

    class LongStallConn:
        def __init__(self, real):
            self._real = real
            real.create_function("stall_udf", 1, lambda x: time.sleep(1.2) or x)

        def set_progress_handler(self, *a, **k):
            return

        def __getattr__(self, name):
            return getattr(self._real, name)

    monkeypatch.setattr(mod, "_connect",
                        lambda *a, **k: LongStallConn(real_connect(*a, **k)))
    monkeypatch.setattr(mod, "collect_runtime", lambda: {})
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: {})
    release = threading.Event()
    real_timer = mod.threading.Timer
    spawned = []

    class HeldTimer:
        _fn: Callable[[], object]
        _thread: threading.Thread | None
        daemon: bool
        def __new__(cls, interval, fn):
            spawned.append(1)
            if len(spawned) == 1:
                inst = super().__new__(cls)
                inst._fn = fn
                inst._thread = None
                inst.daemon = True
                return inst
            return real_timer(interval, fn)

        def start(self):
            def run():
                assert release.wait(15), "held callback never released"
                self._fn()
            self._thread = threading.Thread(target=run, daemon=True)
            self._thread.start()

        def cancel(self):
            pass

        def join(self, timeout=None):
            if self._thread is not None:
                self._thread.join(timeout)

    monkeypatch.setattr(mod.threading, "Timer", HeldTimer, raising=False)
    diagnostics = {}
    try:
        result = mod.refresh_readonly_snapshot(db, out, budget_sec=6.0,
                                               diagnostics=diagnostics)
    finally:
        release.set()
    assert result["status"] == "SNAPSHOT_PUBLISHED"
    assert "collector_exit" in recorded, (
        "roundtrip overrun recorded by another path: %r" % recorded)
    # Re-read the published file from disk, the way a consumer does.
    republished = json.loads(Path(result["path"]).read_text(encoding="utf-8"))
    art_entry = republished.get("collectors", {}).get("db", {})
    assert art_entry.get("budget_slice_exceeded") is True, (
        "roundtrip artifact collector entry without slice flag: %r"
        % republished.get("collectors"))
    assert "db_budget_exhausted" in republished.get("degraded", []), (
        "roundtrip artifact without budget alarm: %r"
        % republished.get("degraded"))
    assert republished.get("collectors") == result.get("collectors"), (
        "artifact collectors differ from the returned result: %r vs %r"
        % (republished.get("collectors"), result.get("collectors")))

@pytest.mark.parametrize("schedule", ["descheduled", "handler_disabled", "both"])
def test_c8_exit_invariant_across_schedules(tmp_path, monkeypatch, schedule):
    """Invariant: a collector that ends after its slice end carries the
    overrun record, regardless of which background paths ran. Three schedules
    are exercised with the same stalling last statement: the db watchdog
    callback held until after cancel, the opcode progress handler disabled,
    and both together. The assertion is the invariant itself (flag, degraded
    alarm, publish). The recording source is not pinned here: the thread
    schedule may validly record through the watchdog or through the
    collector-exit checkpoint."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    setup = sqlite3.connect(db)
    setup.execute("CREATE VIEW [slow_tail] AS SELECT stall_udf(1) AS id")
    setup.commit()
    setup.close()
    monkeypatch.setattr(mod, "TABLES",
                        ["raw_turns", "distilled_points", "rag_chunks", "slow_tail"])
    real_connect = mod._connect

    class LongStallConn:
        def __init__(self, real):
            self._real = real
            real.create_function("stall_udf", 1, lambda x: time.sleep(1.2) or x)

        def set_progress_handler(self, *a, **k):
            if schedule in ("handler_disabled", "both"):
                return
            return self._real.set_progress_handler(*a, **k)

        def __getattr__(self, name):
            return getattr(self._real, name)

    monkeypatch.setattr(mod, "_connect",
                        lambda *a, **k: LongStallConn(real_connect(*a, **k)))
    monkeypatch.setattr(mod, "collect_runtime", lambda: {})
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: {})
    release = threading.Event()
    real_timer = mod.threading.Timer
    spawned = []

    class FirstHeldTimer:
        _fn: Callable[[], object]
        _thread: threading.Thread | None
        daemon: bool
        def __new__(cls, interval, fn):
            spawned.append(1)
            if schedule in ("descheduled", "both") and len(spawned) == 1:
                inst = super().__new__(cls)
                inst._fn = fn
                inst._thread = None
                inst.daemon = True
                return inst
            return real_timer(interval, fn)

        def start(self):
            def run():
                assert release.wait(15), "held callback never released"
                self._fn()
            self._thread = threading.Thread(target=run, daemon=True)
            self._thread.start()

        def cancel(self):
            pass

        def join(self, timeout=None):
            if self._thread is not None:
                self._thread.join(timeout)

    monkeypatch.setattr(mod.threading, "Timer", FirstHeldTimer, raising=False)
    diagnostics = {}
    try:
        result = mod.refresh_readonly_snapshot(db, out, budget_sec=6.0,
                                               diagnostics=diagnostics)
    finally:
        release.set()
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert entry.get("elapsed_seconds", 0) > 0.5, (
        "collector did not cross its slice: %r" % entry)
    assert entry.get("budget_slice_exceeded") is True, (
        "schedule %s: overrun without slice flag: %r" % (schedule, diagnostics))
    assert "db_budget_exhausted" in diagnostics.get("degraded", []), (
        "schedule %s: overrun without degraded alarm: %r" % (schedule, diagnostics))
    assert result["status"] == "SNAPSHOT_PUBLISHED"
    assert recorded, (
        "schedule %s: collector ended past its slice without any overrun record: %r"
        % (schedule, diagnostics))


def _install_cleanup_timer(mod, monkeypatch, release, entered, join_finished):
    """Subclass the real Timer: cancellation and join stay inherited. Only
    the first timer worker pauses on an Event before entering Timer.run, and
    its join completes after a bounded helper delay, so the cleanup phase of
    the first collector can be placed on either side of the slice end."""
    import threading
    real_timer = mod.threading.Timer
    timers = []

    class CleanupTimer(real_timer):
        def run(self):
            entered.set()
            assert release.wait(10), "held timer worker never released"
            super().run()

        def join(self, timeout=None):
            helper = real_timer(0.8, release.set)
            helper.start()
            try:
                super().join(timeout)
            finally:
                helper.join()
            join_finished.append(time.monotonic())

    def factory(interval, fn):
        cls = CleanupTimer if not timers else real_timer
        timer = cls(interval, fn)
        timers.append(timer)
        return timer

    monkeypatch.setattr(mod.threading, "Timer", factory, raising=False)


@pytest.mark.parametrize("ending", ["return", "exception"])
def test_c8_cleanup_join_crosses_slice_records_overrun(tmp_path, monkeypatch, ending):
    """The collector body finishes before the slice end; the bounded join of
    the descheduled watchdog worker completes after it. The final clock check
    runs after the cleanup, so the overrun is recorded on both the return and
    the exception path."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    release = threading.Event()
    entered = threading.Event()
    join_finished = []
    _install_cleanup_timer(mod, monkeypatch, release, entered, join_finished)
    trace = {}

    def body(conn):
        assert entered.wait(5), "timer worker never entered"
        trace["body_finished"] = time.monotonic()
        trace["budget"] = mod._COLLECTOR_BUDGETS[id(conn)]
        if ending == "exception":
            raise RuntimeError("collector error after a fast body")
        return {t: {"rowcount": 1, "watermark": 1}
                for t in ("raw_turns", "distilled_points", "rag_chunks")}

    monkeypatch.setattr(mod, "collect_db", body)
    monkeypatch.setattr(mod, "collect_runtime", lambda: {})
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: {})
    diagnostics = {}
    result = None
    try:
        if ending == "exception":
            with pytest.raises(RuntimeError, match="collector error after a fast body"):
                mod.refresh_readonly_snapshot(db, out, budget_sec=3.0,
                                              diagnostics=diagnostics)
        else:
            result = mod.refresh_readonly_snapshot(db, out, budget_sec=3.0,
                                                   diagnostics=diagnostics)
    finally:
        release.set()
    budget = trace["budget"]
    assert trace["body_finished"] < budget["end"], (
        "body did not finish before the slice: %r" % trace)
    assert join_finished and join_finished[0] >= budget["end"], (
        "cleanup join did not cross the slice: %r" % join_finished)
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert entry.get("budget_slice_exceeded") is True, (
        "cleanup-crossing collector without slice flag: %r" % diagnostics)
    assert "collector_exit" in recorded, (
        "cleanup-crossing overrun recorded by another path: %r" % recorded)
    if ending == "return":
        assert "db_budget_exhausted" in diagnostics.get("degraded", []), (
            "cleanup-crossing collector without degraded alarm: %r" % diagnostics)
        assert result is not None
        assert result["status"] == "SNAPSHOT_PUBLISHED"


@pytest.mark.parametrize("ending", ["return", "exception"])
def test_c8_fast_body_and_cleanup_leave_no_overrun(tmp_path, monkeypatch, ending):
    """Control schedule: the collector body and the whole cleanup finish
    before the slice end. No overrun is recorded and the result carries no
    slice flag, on both the return and the exception path."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    release = threading.Event()
    entered = threading.Event()
    real_timer = mod.threading.Timer
    timers = []
    cleanup_done = []

    class FastCleanupTimer(real_timer):
        def run(self):
            entered.set()
            assert release.wait(10), "held timer worker never released"
            super().run()

        def join(self, timeout=None):
            helper = real_timer(0.05, release.set)
            helper.start()
            try:
                super().join(timeout)
            finally:
                helper.join()
            cleanup_done.append(time.monotonic())

    def factory(interval, fn):
        cls = FastCleanupTimer if not timers else real_timer
        timer = cls(interval, fn)
        timers.append(timer)
        return timer

    monkeypatch.setattr(mod.threading, "Timer", factory, raising=False)
    trace = {}

    def body(conn):
        assert entered.wait(5), "timer worker never entered"
        trace["body_finished"] = time.monotonic()
        trace["budget"] = mod._COLLECTOR_BUDGETS[id(conn)]
        if ending == "exception":
            raise RuntimeError("collector error before the slice")
        return {t: {"rowcount": 1, "watermark": 1}
                for t in ("raw_turns", "distilled_points", "rag_chunks")}

    monkeypatch.setattr(mod, "collect_db", body)
    monkeypatch.setattr(mod, "collect_runtime", lambda: {})
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: {})
    diagnostics = {}
    result = None
    try:
        if ending == "exception":
            with pytest.raises(RuntimeError, match="collector error before the slice"):
                mod.refresh_readonly_snapshot(db, out, budget_sec=3.0,
                                              diagnostics=diagnostics)
        else:
            result = mod.refresh_readonly_snapshot(db, out, budget_sec=3.0,
                                                   diagnostics=diagnostics)
    finally:
        release.set()
    budget = trace["budget"]
    assert trace["body_finished"] < budget["end"], (
        "body did not finish before the slice: %r" % trace)
    assert cleanup_done and cleanup_done[0] < budget["end"], (
        "cleanup did not finish before the slice: %r" % cleanup_done)
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert not budget["overrun"], "overrun recorded inside the slice: %r" % budget
    assert recorded == [], "recording inside the slice: %r" % recorded
    assert "budget_slice_exceeded" not in entry, (
        "slice flag inside the slice: %r" % entry)
    if ending == "return":
        assert "db_budget_exhausted" not in diagnostics.get("degraded", []), (
            "degraded alarm inside the slice: %r" % diagnostics)
        assert result is not None
        assert result["status"] == "SNAPSHOT_PUBLISHED"


def test_c8_early_timer_callback_does_not_mark(tmp_path, monkeypatch):
    """The watchdog Timer fires before the monotonic slice end (the Timer
    interval and the monotonic clock have different resolutions). The callback
    reads the clock at its recording instant and stands down: no overrun is
    recorded, the collector result carries no slice flag and no degraded alarm."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    real_timer = mod.threading.Timer
    timers = []
    fired_at = []
    fired = threading.Event()

    class EarlyTimer(real_timer):
        def run(self):
            # Fire the callback well before the slice end by shortening the
            # wait, then run the real callback body against the real clock.
            self.finished.wait(0.01)
            fired_at.append(time.monotonic())
            if not self.finished.is_set():
                self.function(*self.args, **self.kwargs)
            self.finished.set()
            fired.set()

    def factory(interval, fn):
        cls = EarlyTimer if not timers else real_timer
        timer = cls(interval, fn)
        timers.append(timer)
        return timer

    monkeypatch.setattr(mod.threading, "Timer", factory, raising=False)
    trace = {}

    def body(conn):
        trace["budget"] = mod._COLLECTOR_BUDGETS[id(conn)]
        # Stay inside the slice: wait for the early fire, then return quickly.
        assert fired.wait(5), "early timer never fired"
        trace["body_finished"] = time.monotonic()
        return {t: {"rowcount": 1, "watermark": 1}
                for t in ("raw_turns", "distilled_points", "rag_chunks")}

    monkeypatch.setattr(mod, "collect_db", body)
    monkeypatch.setattr(mod, "collect_runtime", lambda: {})
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: {})
    diagnostics = {}
    result = mod.refresh_readonly_snapshot(db, out, budget_sec=6.0,
                                           diagnostics=diagnostics)
    budget = trace["budget"]
    assert fired_at[0] < budget["end"], (
        "callback did not fire before the slice end: %r" % (fired_at, budget["end"]))
    assert trace["body_finished"] < budget["end"], (
        "body did not finish before the slice: %r" % trace)
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert not budget["overrun"], "early callback marked overrun: %r" % budget
    assert recorded == [], "early callback recorded: %r" % recorded
    assert "budget_slice_exceeded" not in entry, (
        "early callback set slice flag: %r" % entry)
    assert "db_budget_exhausted" not in diagnostics.get("degraded", []), (
        "early callback raised degraded alarm: %r" % diagnostics)
    assert result["status"] == "SNAPSHOT_PUBLISHED"
    published = json.loads(out.read_text(encoding="utf-8"))
    assert "db_budget_exhausted" not in published.get("degraded", []), (
        "early callback raised an alarm in the artifact: %r"
        % published.get("degraded"))
    art_entry = published.get("collectors", {}).get("db", {})
    assert "budget_slice_exceeded" not in art_entry, (
        "early callback set the slice flag in the artifact: %r" % art_entry)


def test_c8_assembly_deschedule_still_records_overrun(tmp_path, monkeypatch):
    """The collector body and cleanup finish before the slice end; the
    diagnostic assembly (_count_unknown) is then descheduled past it. The
    final clock check runs after the assembly, so the overrun is recorded and
    the published result carries the slice flag and the degraded alarm."""
    import threading
    mod, db, out = _load_metrics(tmp_path, monkeypatch)
    recorded = _install_recording_mark(mod, monkeypatch)
    real_timer = mod.threading.Timer
    timers = []
    entered = threading.Event()
    release = threading.Event()

    class FastTimer(real_timer):
        def run(self):
            entered.set()
            assert release.wait(10), "held timer worker never released"
            super().run()

        def join(self, timeout=None):
            helper = real_timer(0.02, release.set)
            helper.start()
            try:
                super().join(timeout)
            finally:
                helper.join()

    def factory(interval, fn):
        cls = FastTimer if not timers else real_timer
        timer = cls(interval, fn)
        timers.append(timer)
        return timer

    monkeypatch.setattr(mod.threading, "Timer", factory, raising=False)
    trace = {}
    real_count = mod._count_unknown
    first = [True]

    def slow_count(value):
        # The top-level assembly step is descheduled past the slice end.
        if first[0]:
            first[0] = False
            budget = trace.get("budget")
            if budget is not None:
                now = time.monotonic()
                if now < budget["end"]:
                    time.sleep(budget["end"] - now + 0.15)
            trace["assembly_finished"] = time.monotonic()
        return real_count(value)

    monkeypatch.setattr(mod, "_count_unknown", slow_count)

    def body(conn):
        assert entered.wait(5), "timer worker never entered"
        trace["budget"] = mod._COLLECTOR_BUDGETS[id(conn)]
        trace["body_finished"] = time.monotonic()
        return {t: {"rowcount": 1, "watermark": 1}
                for t in ("raw_turns", "distilled_points", "rag_chunks")}

    monkeypatch.setattr(mod, "collect_db", body)
    monkeypatch.setattr(mod, "collect_runtime", lambda: {})
    monkeypatch.setattr(mod, "collect_cleanliness", lambda: {})
    diagnostics = {}
    try:
        result = mod.refresh_readonly_snapshot(db, out, budget_sec=3.0,
                                               diagnostics=diagnostics)
    finally:
        release.set()
    budget = trace["budget"]
    assert trace["body_finished"] < budget["end"], (
        "body did not finish before the slice: %r" % trace)
    assert trace["assembly_finished"] >= budget["end"], (
        "assembly did not cross the slice: %r" % trace)
    assert result["status"] == "SNAPSHOT_PUBLISHED"
    published = json.loads(out.read_text(encoding="utf-8"))
    assert published.get("collectors", {}).get("db", {}).get("budget_slice_exceeded") is True, (
        "assembly-crossing overrun without slice flag in the artifact: %r"
        % published.get("collectors"))
    assert "db_budget_exhausted" in published.get("degraded", []), (
        "assembly-crossing overrun without alarm in the artifact: %r"
        % published.get("degraded"))
    entry = diagnostics.get("collectors", {}).get("db", {})
    assert entry.get("budget_slice_exceeded") is True, (
        "assembly-crossing collector without slice flag: %r" % diagnostics)
    assert "collector_exit" in recorded, (
        "assembly-crossing overrun recorded by another path: %r" % recorded)
    assert "db_budget_exhausted" in diagnostics.get("degraded", []), (
        "assembly-crossing collector without degraded alarm: %r" % diagnostics)

def test_c11_hidden_process_timeout_returns_76(tmp_path):
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    data = tmp_path / "data"
    (data / "logs").mkdir(parents=True)
    logpath = data / "logs/librarian-distill.log"
    # Extract ONLY Invoke-HiddenProcess; dot-sourcing the whole runner would
    # execute the real distill/vector pipeline against these tmp paths.
    text = (SOURCE / "bin/clm_librarian_distill_runner.ps1").read_text(encoding="utf-8-sig")
    start = text.index("function Invoke-HiddenProcess")
    end = text.index("function Invoke-WriterProcess")
    func = text[start:end]
    py = sys.executable.replace("'", "''")
    marker = data / "finished.txt"
    child = tmp_path / "sleeper.py"
    child.write_text(
        "import time, pathlib, os\n"
        "time.sleep(10)\n"
        "pathlib.Path(os.environ['CLAUDE_MEM_HOME'], 'finished.txt').write_text('done')\n")
    outp = data / "child.stdout.tmp"
    errp = data / "child.stderr.tmp"
    ps = (
        "$ErrorActionPreference='Stop'\n"
        "$env:CLAUDE_MEM_HOME='" + str(data).replace("'", "''") + "'\n"
        "$LogPath='" + str(logpath).replace("'", "''") + "'\n"
        + func + "\n"
        "$code = Invoke-HiddenProcess -FilePath '" + py + "' -Arguments @('" + str(child).replace("'", "''") + "') -StdOutPath '" + str(outp).replace("'", "''") + "' -StdErrPath '" + str(errp).replace("'", "''") + "' -TimeoutMs 1500\n"
        "Write-Output \"RETURN=$code\"\n")
    psfile = tmp_path / "drive.ps1"
    psfile.write_text(ps, encoding="utf-8")
    env = os.environ.copy()
    env["CLAUDE_MEM_HOME"] = str(data)
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-File", str(psfile)],
        env=env, capture_output=True, text=True, timeout=60)
    assert "RETURN=76" in result.stdout, result.stdout + result.stderr
    log = logpath.read_text(encoding="utf-8")
    assert "child timeout" in log, log
    time.sleep(0.5)
    assert not marker.exists(), "child was not killed"


def _pid_alive(pid):
    """Windows process-existence probe by PID (OpenProcess + wait)."""
    import ctypes
    kernel32 = ctypes.windll.kernel32
    handle = kernel32.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
    if not handle:
        return False
    try:
        return kernel32.WaitForSingleObject(handle, 0) == 0x00000102  # WAIT_TIMEOUT
    finally:
        kernel32.CloseHandle(handle)


def test_c11_timeout_kills_grandchild_process_tree(tmp_path):
    """The timeout path stops the whole process tree of the spawned child.
    A grandchild holds the redirected pipe open and sleeps past the timeout;
    after the runner returns 76 the grandchild PID must be gone, not only the
    parent. The finally block stops any surviving tree so the scenario leaves
    no orphan process behind."""
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    data = tmp_path / "data"
    (data / "logs").mkdir(parents=True)
    logpath = data / "logs/librarian-distill.log"
    text = (SOURCE / "bin/clm_librarian_distill_runner.ps1").read_text(encoding="utf-8-sig")
    start = text.index("function Invoke-HiddenProcess")
    end = text.index("function Invoke-WriterProcess")
    func = text[start:end]
    py = sys.executable.replace("'", "''")
    pidfile = tmp_path / "grandchild.pid"
    marker = data / "grandchild_finished.txt"
    grandchild = tmp_path / "grandchild.py"
    grandchild.write_text(
        "import time, pathlib, os\n"
        "time.sleep(30)\n"
        "pathlib.Path(os.environ['SG_GC_MARKER']).write_text('done')\n")
    child = tmp_path / "parent.py"
    child.write_text(
        "import subprocess, sys, time, pathlib\n"
        "p = subprocess.Popen([sys.executable, r'" + str(grandchild) + "'])\n"
        "pathlib.Path(r'" + str(pidfile) + "').write_text(str(p.pid))\n"
        "time.sleep(30)\n")
    outp = data / "child.stdout.tmp"
    errp = data / "child.stderr.tmp"
    ps = (
        "$ErrorActionPreference='Stop'\n"
        "$env:CLAUDE_MEM_HOME='" + str(data).replace("'", "''") + "'\n"
        "$LogPath='" + str(logpath).replace("'", "''") + "'\n"
        + func + "\n"
        "$code = Invoke-HiddenProcess -FilePath '" + py + "' -Arguments @('" + str(child).replace("'", "''") + "') -StdOutPath '" + str(outp).replace("'", "''") + "' -StdErrPath '" + str(errp).replace("'", "''") + "' -TimeoutMs 1500\n"
        "Write-Output \"RETURN=$code\"\n")
    psfile = tmp_path / "drive.ps1"
    psfile.write_text(ps, encoding="utf-8")
    env = os.environ.copy()
    env["CLAUDE_MEM_HOME"] = str(data)
    env["SG_GC_MARKER"] = str(marker)
    gcpid = None
    try:
        result = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-File", str(psfile)],
            env=env, capture_output=True, text=True, timeout=60)
        assert "RETURN=76" in result.stdout, result.stdout + result.stderr
        assert pidfile.exists(), "grandchild never recorded its PID"
        gcpid = int(pidfile.read_text().strip())
        deadline = time.monotonic() + 10
        while _pid_alive(gcpid) and time.monotonic() < deadline:
            time.sleep(0.1)
        assert not _pid_alive(gcpid), (
            "grandchild PID %d still alive after the timeout return" % gcpid)
        assert not marker.exists(), "grandchild ran to completion after the timeout"
    finally:
        if gcpid is not None and _pid_alive(gcpid):
            subprocess.run(["taskkill.exe", "/T", "/F", "/PID", str(gcpid)],
                           capture_output=True, timeout=15)


def _run_full_runner(tmp_path, distill_code, vector_code):
    """Build a fixture install and run the WHOLE runner against it."""
    metrics_code = ("import os,sys,pathlib\n"
                    "d=pathlib.Path(os.environ['CLAUDE_MEM_HOME'])\n"
                    "with (d/'calls').open('a') as f:\n"
                    "    f.write(pathlib.Path(__file__).name+' '+repr(sys.argv[1:])+'\\n')\n")
    root, data = _make_install(tmp_path, metrics_code, distill_code, vector_code)
    env = os.environ.copy()
    env["CLAUDE_MEM_HOME"] = str(data)
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-File",
         str(root / "bin/clm_librarian_distill_runner.ps1")],
        env=env, capture_output=True, text=True, timeout=90)
    return result, data


def _gc_pid(pidfile):
    if pidfile.exists():
        try:
            return int(pidfile.read_text().strip())
        except ValueError:
            return None
    return None


def _stop_tree_if_alive(gcpid):
    if gcpid is not None and _pid_alive(gcpid):
        subprocess.run(["taskkill.exe", "/T", "/F", "/PID", str(gcpid)],
                       capture_output=True, timeout=15)


def _assert_pid_dead(gcpid, label):
    deadline = time.monotonic() + 10
    while _pid_alive(gcpid) and time.monotonic() < deadline:
        time.sleep(0.1)
    assert not _pid_alive(gcpid), (
        "%s: grandchild PID %d still alive after the runner returned" % (label, gcpid))


def _gc_fixture(tmp_path):
    """Grandchild sleeps 30s holding the inherited pipe, then writes a marker."""
    pidfile = tmp_path / "gc.pid"
    marker = tmp_path / "gc_done.txt"
    grandchild = tmp_path / "gc.py"
    grandchild.write_text(
        "import time, pathlib, os\n"
        "time.sleep(30)\n"
        "pathlib.Path(os.environ['SG_GC_MARKER']).write_text('done')\n")
    return pidfile, marker, grandchild


def _vector_marker_code():
    return ("import pathlib, os\n"
            "pathlib.Path(os.environ['CLAUDE_MEM_HOME'], 'vector_ran.txt').write_text('yes')\n")


def test_c11_drain_timeout_kills_descendant_and_stops_vector(tmp_path):
    """Normal-exit drain-timeout: the distill child exits 0 at once while its
    grandchild keeps the inherited pipe open. The runner returns 77, the
    grandchild must be dead, and the vector stage must not start."""
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    pidfile, marker, grandchild = _gc_fixture(tmp_path)
    distill_code = (
        "import subprocess, sys, pathlib\n"
        "p = subprocess.Popen([sys.executable, r'" + str(grandchild) + "'])\n"
        "pathlib.Path(r'" + str(pidfile) + "').write_text(str(p.pid))\n")
    gcpid = None
    try:
        os.environ["SG_GC_MARKER"] = str(marker)
        result, data = _run_full_runner(tmp_path, distill_code, _vector_marker_code())
        assert result.returncode == 77, result.stdout + result.stderr
        gcpid = _gc_pid(pidfile)
        assert gcpid is not None, "grandchild never recorded its PID"
        _assert_pid_dead(gcpid, "drain-timeout")
        assert not marker.exists(), "grandchild ran to completion after the return"
        assert not (data / "vector_ran.txt").exists(), "vector ran after an unknown distill outcome"
        calls = (data / "calls").read_text().splitlines()
        assert calls[0].startswith("metrics_snapshot.py"), calls
        assert not (data / "vector_ran.txt").exists(), calls
    finally:
        os.environ.pop("SG_GC_MARKER", None)
        _stop_tree_if_alive(gcpid)


def test_c11_child_timeout_stops_vector(tmp_path):
    """Child-timeout (76): the distill child hangs past the timeout with a
    grandchild holding the pipe. The runner returns 76, the grandchild must be
    dead, and the vector stage must not start. The fixture install's runner
    copy carries a shortened TimeoutMs default so the scenario is bounded."""
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    pidfile, marker, grandchild = _gc_fixture(tmp_path)
    distill_code = (
        "import subprocess, sys, pathlib, time\n"
        "p = subprocess.Popen([sys.executable, r'" + str(grandchild) + "'])\n"
        "pathlib.Path(r'" + str(pidfile) + "').write_text(str(p.pid))\n"
        "time.sleep(30)\n")
    metrics_code = ("import os,sys,pathlib\n"
                    "d=pathlib.Path(os.environ['CLAUDE_MEM_HOME'])\n"
                    "with (d/'calls').open('a') as f:\n"
                    "    f.write(pathlib.Path(__file__).name+' '+repr(sys.argv[1:])+'\\n')\n")
    root, data = _make_install(tmp_path, metrics_code, distill_code, _vector_marker_code())
    runner = root / "bin/clm_librarian_distill_runner.ps1"
    text = runner.read_text(encoding="utf-8-sig")
    assert "[int]$TimeoutMs = 1800000" in text
    runner.write_text(text.replace("[int]$TimeoutMs = 1800000", "[int]$TimeoutMs = 1500"),
                      encoding="utf-8")
    env = os.environ.copy()
    env["CLAUDE_MEM_HOME"] = str(data)
    env["SG_GC_MARKER"] = str(marker)
    gcpid = None
    try:
        result = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-File", str(runner)],
            env=env, capture_output=True, text=True, timeout=90)
        assert result.returncode == 76, result.stdout + result.stderr
        gcpid = _gc_pid(pidfile)
        assert gcpid is not None, "grandchild never recorded its PID"
        _assert_pid_dead(gcpid, "child-timeout")
        assert not marker.exists(), "grandchild ran to completion after the return"
        assert not (data / "vector_ran.txt").exists(), "vector ran after an unknown distill outcome"
        calls = (data / "calls").read_text().splitlines()
        assert calls[0].startswith("metrics_snapshot.py"), calls
        assert not (data / "vector_ran.txt").exists(), calls
    finally:
        os.environ.pop("SG_GC_MARKER", None)
        _stop_tree_if_alive(gcpid)


def test_c11_known_nonzero_distill_still_runs_vector(tmp_path):
    """A KNOWN nonzero distill code is pinned schedule behavior: metrics runs
    first, vector still runs, and the runner propagates the distill code."""
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    distill_code = "import sys\nsys.exit(9)\n"
    result, data = _run_full_runner(tmp_path, distill_code, _vector_marker_code())
    assert result.returncode == 9, result.stdout + result.stderr
    assert (data / "vector_ran.txt").exists(), "vector did not run after a known nonzero distill code"
    calls = (data / "calls").read_text().splitlines()
    assert calls[0].startswith("metrics_snapshot.py"), calls
    assert (data / "vector_ran.txt").exists(), calls


def test_c11_zero_distill_runs_vector(tmp_path):
    """Control: a successful distill stage must not be blocked; vector runs
    and the runner exits 0."""
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    distill_code = "pass\n"
    result, data = _run_full_runner(tmp_path, distill_code, _vector_marker_code())
    assert result.returncode == 0, result.stdout + result.stderr
    assert (data / "vector_ran.txt").exists(), "vector did not run after a successful distill"
    calls = (data / "calls").read_text().splitlines()
    assert calls[0].startswith("metrics_snapshot.py"), calls
    assert (data / "vector_ran.txt").exists(), calls


def test_c11_exception_after_start_kills_descendant(tmp_path):
    """An exception after Start (the capture setup throws) propagates out of
    Invoke-HiddenProcess; the try/finally must still stop the child's whole
    process tree so no descendant survives the call. The fixture injects the
    throw at the first capture line of an extracted copy of the function."""
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    text = (SOURCE / "bin/clm_librarian_distill_runner.ps1").read_text(encoding="utf-8-sig")
    start = text.index("function Invoke-HiddenProcess")
    end = text.index("function Invoke-WriterProcess")
    func = text[start:end]
    needle = "    $stdoutTask = $proc.StandardOutput.ReadToEndAsync()\n"
    assert needle in func
    pidfile = tmp_path / "gc.pid"
    # Wait until the child has spawned its grandchild before the
    # injected throw, so the descendant demonstrably exists when the
    # exception fires (a throw before the spawn would leave nothing
    # to contain and could not distinguish a missing finally kill).
    wait = (
        "    $deadline = (Get-Date).AddSeconds(10)\n"
        "    while (-not (Test-Path -LiteralPath '" + str(pidfile).replace("'", "''") + "') -and (Get-Date) -lt $deadline) { Start-Sleep -Milliseconds 20 }\n"
        "    throw 'injected capture failure'\n")
    func = func.replace(needle, wait, 1)
    grandchild = tmp_path / "gc.py"
    grandchild.write_text("import time\ntime.sleep(30)\n")
    child = tmp_path / "parent.py"
    child.write_text(
        "import subprocess, sys, pathlib, time\n"
        "p = subprocess.Popen([sys.executable, r'" + str(grandchild) + "'])\n"
        "pathlib.Path(r'" + str(pidfile) + "').write_text(str(p.pid))\n"
        "time.sleep(30)\n")
    py = sys.executable.replace("'", "''")
    data = tmp_path / "data"
    (data / "logs").mkdir(parents=True)
    logpath = data / "logs/librarian-distill.log"
    ps = (
        "$ErrorActionPreference='Stop'\n"
        "$env:CLAUDE_MEM_HOME='" + str(data).replace("'", "''") + "'\n"
        "$LogPath='" + str(logpath).replace("'", "''") + "'\n"
        + func + "\n"
        "try {\n"
        "  $code = Invoke-HiddenProcess -FilePath '" + py + "' -Arguments @('" + str(child).replace("'", "''") + "') -StdOutPath '" + str(data / "o.tmp").replace("'", "''") + "' -StdErrPath '" + str(data / "e.tmp").replace("'", "''") + "' -TimeoutMs 10000\n"
        "  Write-Output \"RETURN=$code\"\n"
        "} catch {\n"
        "  Write-Output \"THREW=$($_.Exception.Message)\"\n"
        # Probe the grandchild aliveness HERE, inside the catch: the
        # redirected pipe stays open while a descendant lives, so
        # powershell.exe -File would not return until the grandchild
        # exits naturally; checking after subprocess.run would always
        # see a dead PID and could not distinguish a missing kill.
        "  $gcpid = Get-Content -LiteralPath '" + str(pidfile).replace("'", "''") + "' -Raw\n"
        "  $alive = [bool](Get-Process -Id $gcpid -ErrorAction SilentlyContinue)\n"
        "  Write-Output \"GC_ALIVE=$alive\"\n"
        # Clean up the tree so the pipe closes and the host can exit
        # without waiting out the grandchild's sleep.
        "  taskkill.exe /T /F /PID $gcpid 2>&1 | Out-Null\n"
        "}\n")
    psfile = tmp_path / "drive.ps1"
    psfile.write_text(ps, encoding="utf-8")
    env = os.environ.copy()
    env["CLAUDE_MEM_HOME"] = str(data)
    gcpid = None
    try:
        result = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-File", str(psfile)],
            env=env, capture_output=True, text=True, timeout=60)
        assert "THREW=injected capture failure" in result.stdout, result.stdout + result.stderr
        assert "GC_ALIVE=False" in result.stdout, (
            "grandchild survived the exception after Start: " + result.stdout)
        gcpid = _gc_pid(pidfile)
        assert gcpid is not None, "grandchild never recorded its PID"
        _assert_pid_dead(gcpid, "exception-after-start")
    finally:
        _stop_tree_if_alive(gcpid)


def test_c12_scheduled_readonly_rejects_samples(tmp_path):
    env = os.environ.copy()
    env["CLAUDE_MEM_HOME"] = str(tmp_path)
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "PYVENV_LAUNCHER", "__PYVENV_LAUNCHER__"):
        env.pop(key, None)
    with sqlite3.connect(tmp_path / "librarian.db") as c:
        for t in ("raw_turns", "distilled_points", "rag_chunks"):
            c.execute("CREATE TABLE " + t + "(id INTEGER PRIMARY KEY)")
    result = subprocess.run(
        [sys.executable, str(SOURCE / "scripts/metrics_snapshot.py"),
         "--scheduled-readonly", "--samples", "5"],
        env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode != 0
    assert "--samples" in result.stderr or "latency" in result.stderr


def test_c12_scheduled_readonly_rejects_latency_timeout(tmp_path):
    env = os.environ.copy()
    env["CLAUDE_MEM_HOME"] = str(tmp_path)
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "PYVENV_LAUNCHER", "__PYVENV_LAUNCHER__"):
        env.pop(key, None)
    with sqlite3.connect(tmp_path / "librarian.db") as c:
        for t in ("raw_turns", "distilled_points", "rag_chunks"):
            c.execute("CREATE TABLE " + t + "(id INTEGER PRIMARY KEY)")
    result = subprocess.run(
        [sys.executable, str(SOURCE / "scripts/metrics_snapshot.py"),
         "--scheduled-readonly", "--latency-timeout", "9"],
        env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode != 0


def test_c7_stale_threshold_unchanged_and_comment_documents_real_cadence():
    """The 1800s stale threshold is pinned behavior; the comment documents the
    real producer rhythm.

    tests/test_room_0309_observability.py pins 1200s/1800s fresh and 2400s
    stale; STALE_AFTER_SECONDS stays 1800.
    """
    import importlib.util
    src = (SOURCE / "bin/clm_lib/observability.py").read_text(encoding="utf-8-sig")
    spec = importlib.util.spec_from_file_location(
        "c7_obs", SOURCE / "bin/clm_lib/observability.py")
    assert spec is not None and spec.loader is not None
    obs = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(obs)
    assert obs.STALE_AFTER_SECONDS == 1800
    head = src[:src.index("def utc_now")]
    # Normalize the comment prose: strip '#' and collapse newlines so assertions
    # test what the comment SAYS, not where it happens to wrap.
    prose = " ".join(head.replace("#", " ").split())
    # The live trigger is PT10M and is NOT versioned in this repo.
    assert "PT10M" in prose, prose
    assert "not versioned" in prose.lower(), prose
    # 1800s is three 10-minute cadences of grace.
    assert "three" in prose.lower(), prose
    # dashboard_publisher READS the artifact; it never rewrites it.
    assert "dashboard_publisher" in prose, prose


def test_c2_postwrite_timeout_cleans_own_pending(metrics, monkeypatch):
    """A deadline is crossed during write/fsync; the scenario exercises cleanup
    of the pending file this run created."""
    mod, db, out = metrics
    out.write_text('{"ts_utc":"old"}')
    real_fsync = mod.os.fsync

    def slow_fsync(fd):
        time.sleep(0.2)
        real_fsync(fd)

    monkeypatch.setattr(mod.os, "fsync", slow_fsync)
    with pytest.raises(TimeoutError, match="METRICS_DEADLINE_EXCEEDED"):
        mod.refresh_readonly_snapshot(db, out, budget_sec=0.1)
    assert out.read_text() == '{"ts_utc":"old"}'
    assert list(out.parent.glob("*.pending")) == []


def test_c2_replace_failure_cleans_own_pending(metrics, monkeypatch):
    mod, db, out = metrics
    out.write_text("prior")

    def fail(*a):
        raise OSError("replace blocked")

    monkeypatch.setattr(mod.os, "replace", fail)
    with pytest.raises(OSError, match="replace blocked"):
        mod.refresh_readonly_snapshot(db, out)
    assert out.read_text() == "prior"
    assert list(out.parent.glob("*.pending")) == []


def test_c11_timeout_bounded_even_when_pipe_held_open(tmp_path):
    """Child spawns a grandchild that inherits the stdout pipe; Kill(child) does
    not close the pipe. The scenario exercises the timeout path with the pipe
    still held. Limitation: the grandchild keeps running after the test (it
    sleeps 30s then exits)."""
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    data = tmp_path / "data"
    (data / "logs").mkdir(parents=True)
    logpath = data / "logs/librarian-distill.log"
    text = (SOURCE / "bin/clm_librarian_distill_runner.ps1").read_text(encoding="utf-8-sig")
    func = text[text.index("function Invoke-HiddenProcess"):text.index("function Invoke-WriterProcess")]
    py = sys.executable.replace("'", "''")
    grandchild = tmp_path / "holder.py"
    grandchild.write_text("import time\ntime.sleep(30)\n")
    child = tmp_path / "parent.py"
    child.write_text(
        "import subprocess, sys, time\n"
        "subprocess.Popen([sys.executable, r'" + str(grandchild) + "'])\n"
        "time.sleep(30)\n")
    outp = data / "child.stdout.tmp"
    errp = data / "child.stderr.tmp"
    ps = (
        "$ErrorActionPreference='Stop'\n"
        "$LogPath='" + str(logpath).replace("'", "''") + "'\n"
        + func + "\n"
        "$code = Invoke-HiddenProcess -FilePath '" + py + "' -Arguments @('" + str(child).replace("'", "''") + "') -StdOutPath '" + str(outp).replace("'", "''") + "' -StdErrPath '" + str(errp).replace("'", "''") + "' -TimeoutMs 1500\n"
        "Write-Output \"RETURN=$code\"\n")
    psfile = tmp_path / "drive.ps1"
    psfile.write_text(ps, encoding="utf-8")
    started = time.monotonic()
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-File", str(psfile)],
        capture_output=True, text=True, timeout=25)
    elapsed = time.monotonic() - started
    assert "RETURN=76" in result.stdout, result.stdout + result.stderr
    assert elapsed < 20, "timeout path not bounded: %.1fs" % elapsed
    log = logpath.read_text(encoding="utf-8")
    assert "child timeout" in log, log


def test_f1_watchdog_callback_cannot_interrupt_next_collector(metrics, monkeypatch):
    """Timer.cancel() does not wait for an already-started callback. The
    tracked callback is held at its pre-call gate and released by the bounded
    join, after the collector has finished. The call-site ledger attributes
    each interrupt to the invocation that issued it."""
    import threading
    mod, db, out = metrics
    gate = threading.Event()
    attr = _InterruptAttribution(mod, monkeypatch, gate=gate, open_gate_on_join=True)

    def collector_a(conn):
        assert attr.tracked_started.wait(5), "watchdog callback never started"
        return {t: {"rowcount": 1, "watermark": 1}
                for t in ("raw_turns", "distilled_points", "rag_chunks")}

    def collector_b(conn, **kwargs):
        # The A callback was released at join before this collector started.
        # The B collector returns promptly; its watchdog fires afterwards.
        return {}

    monkeypatch.setattr(mod, "collect_db", collector_a)
    monkeypatch.setattr(mod, "collect_quality", collector_b)
    diagnostics = {}
    try:
        mod.refresh_readonly_snapshot(db, out, budget_sec=3.5, diagnostics=diagnostics)
    except (TimeoutError, ValueError):
        pass
    gate.set()
    assert attr.tracked_done.wait(15), "tracked callback never completed"
    attr.release_all()
    for inv in attr.invocations:
        assert inv["done"].wait(15), "watchdog %d never completed" % inv["ordinal"]
    attr.assert_distinct_tokens()
    assert attr.stale_interrupt["seen"] is False, (
        "stale watchdog callback issued an interrupt during the next collector")


def test_f2_normal_exit_bounded_drain_with_pipe_holder(tmp_path):
    """Direct child spawns a grandchild inheriting stdout, then EXITS promptly.
    WaitForExit returns true but the pipe stays open; the scenario exercises
    the normal-exit drain with the pipe still held. Limitation: the grandchild
    keeps running 30s then exits."""
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    data = tmp_path / "data"
    (data / "logs").mkdir(parents=True)
    logpath = data / "logs/librarian-distill.log"
    text = (SOURCE / "bin/clm_librarian_distill_runner.ps1").read_text(encoding="utf-8-sig")
    func = text[text.index("function Invoke-HiddenProcess"):text.index("function Invoke-WriterProcess")]
    py = sys.executable.replace("'", "''")
    grandchild = tmp_path / "holder.py"
    grandchild.write_text("import time\ntime.sleep(30)\n")
    child = tmp_path / "parent.py"
    child.write_text(
        "import subprocess, sys\n"
        "subprocess.Popen([sys.executable, r'" + str(grandchild) + "'])\n"
        "sys.exit(7)\n")
    outp = data / "child.stdout.tmp"
    errp = data / "child.stderr.tmp"
    ps = (
        "$ErrorActionPreference='Stop'\n"
        "$LogPath='" + str(logpath).replace("'", "''") + "'\n"
        + func + "\n"
        "$code = Invoke-HiddenProcess -FilePath '" + py + "' -Arguments @('" + str(child).replace("'", "''") + "') -StdOutPath '" + str(outp).replace("'", "''") + "' -StdErrPath '" + str(errp).replace("'", "''") + "' -TimeoutMs 20000\n"
        "Write-Output \"RETURN=$code\"\n")
    psfile = tmp_path / "drive.ps1"
    psfile.write_text(ps, encoding="utf-8")
    # Captures from a previous attempt are in place before this call; the
    # drain-timeout path clears them.
    outp.write_text("STALE_STDOUT", encoding="utf-8")
    errp.write_text("STALE_STDERR", encoding="utf-8")
    started = time.monotonic()
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-File", str(psfile)],
        capture_output=True, text=True, timeout=25)
    elapsed = time.monotonic() - started
    assert "RETURN=77" in result.stdout, (
        "drain-timeout fail-stop code missing: " + result.stdout + result.stderr)
    # The bounded drain really ran: the pipe stayed open past the 5s wait.
    assert elapsed >= 5.0, "drain wait did not run: %.3fs" % elapsed
    log = logpath.read_text(encoding="utf-8")
    assert "drain timed out" in log, log
    assert outp.read_text(encoding="utf-8") == "", "stale stdout capture left in place"
    assert errp.read_text(encoding="utf-8") == "", "stale stderr capture left in place"


def test_m1_stale_watchdog_cannot_interrupt_after_join_timeout(metrics, monkeypatch):
    """A watchdog callback outlives the bounded join timeout. Timeline: the B
    watchdog thread starts and is held at its pre-call gate; the A callback is
    released only while the B callback thread is still live, then the B
    callback is released. Each interrupt call-site record carries the identity
    of the invocation that issued it."""
    import threading
    mod, db, out = metrics
    hold = threading.Event()          # A pre-call gate; opened after join timeout
    b_gate = threading.Event()        # B pre-call gate; keeps B live while A runs
    attr = _InterruptAttribution(mod, monkeypatch, gate=hold, later_gate=b_gate)

    def collector_a(conn):
        assert attr.tracked_started.wait(5), "watchdog callback never started"
        return {t: {"rowcount": 1, "watermark": 1}
                for t in ("raw_turns", "distilled_points", "rag_chunks")}

    def collector_b(conn, **kwargs):
        # The bounded join in the A finally has timed out; A is still held at
        # its gate. The B watchdog thread is live but gated. Open the A gate
        # first, wait for the A callback to complete, then open the B gate.
        assert attr.b_started.wait(5), "B watchdog never started"
        hold.set()
        assert attr.tracked_done.wait(15), "old callback never completed"
        b_gate.set()
        assert attr.invocation(3)["done"].wait(15), "B watchdog never completed"
        return {}

    monkeypatch.setattr(mod, "collect_db", collector_a)
    monkeypatch.setattr(mod, "collect_quality", collector_b)
    diagnostics = {}
    try:
        mod.refresh_readonly_snapshot(db, out, budget_sec=3.5, diagnostics=diagnostics)
    except TimeoutError:
        pass
    hold.set()
    b_gate.set()
    assert attr.tracked_done.wait(15)
    assert attr.invocation(3)["done"].wait(15)
    attr.assert_distinct_tokens()
    a_records = attr.stale_records()
    b_records = [r for r in attr.ledger if r["ordinal"] == 3]
    assert len(a_records) == 0, "stale watchdog interrupted the next collector: %r" % attr.ledger
    assert len(b_records) == 1, "B legitimate watchdog interrupt missing: %r" % attr.ledger
    assert attr.stale_interrupt["seen"] is False


def test_m3_adapter_publishes_status_and_keeps_guarded_route(monkeypatch):
    """The adapter docstring publishes the no-live-coordinator status and the
    retained guarded contract, and the logic routes through
    p3_hooks.scheduled_snapshot(scheduled=True)."""
    import importlib.util
    import sys as _sys
    import types
    spec = importlib.util.spec_from_file_location(
        "m3_metrics", SOURCE / "scripts/metrics_snapshot.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    doc = mod.scheduled_snapshot.__doc__ or ""
    assert "no live coordinator caller" in doc.lower(), doc
    assert "refresh_readonly_snapshot" in doc, doc
    assert "Retained as the guarded contract entry" in doc, doc
    # Guard logic unchanged: route through clm_lib.p3_hooks with scheduled=True.
    calls = {}

    def fake_guarded(**kwargs):
        calls.update(kwargs)
        return "guarded-result"

    pkg = types.ModuleType("clm_lib")
    pkg.__path__ = []
    hooks = types.ModuleType("clm_lib.p3_hooks")
    setattr(hooks, "scheduled_snapshot", fake_guarded)
    monkeypatch.setitem(_sys.modules, "clm_lib", pkg)
    monkeypatch.setitem(_sys.modules, "clm_lib.p3_hooks", hooks)
    sentinel_window = object()
    sentinel_build = object()
    result = mod.scheduled_snapshot(acquire_window=sentinel_window,
                                    build=sentinel_build, publish=None,
                                    p5_active=False)
    assert result == "guarded-result"
    assert calls["scheduled"] is True
    assert calls["acquire_window"] is sentinel_window
    assert calls["build"] is sentinel_build


def test_drain_timeout_does_not_replay_executed_work(tmp_path):
    """Attempt 1 returns skipped_overlap; attempt 2 executes real work, spawns a
    pipe-holding descendant and exits 0 while the drain times out. The scenario
    exercises the admission loop after a drain timeout. Limitation: the
    descendant sleeps 30s then exits."""
    if os.name != "nt":
        pytest.skip("Windows scheduled runner")
    data = tmp_path / "data"
    (data / "logs").mkdir(parents=True)
    logpath = data / "logs/librarian-distill.log"
    text = (SOURCE / "bin/clm_librarian_distill_runner.ps1").read_text(encoding="utf-8-sig")
    start = text.index("function Invoke-HiddenProcess")
    end = text.index("# PATH python is NOT the contract")
    funcs = text[start:end]
    py = sys.executable.replace("'", "''")
    calls = data / "calls.txt"
    work = data / "work.txt"
    grandchild = tmp_path / "holder.py"
    grandchild.write_text("import time\ntime.sleep(30)\n")
    child = tmp_path / "child.py"
    child.write_text(
        "import json, os, pathlib, subprocess, sys\n"
        "d = pathlib.Path(os.environ['SG_DATA'])\n"
        "with (d/'calls.txt').open('a') as f:\n"
        "    f.write('call\\n')\n"
        "n = len((d/'calls.txt').read_text().splitlines())\n"
        "if n == 1:\n"
        "    print(json.dumps({'skipped_overlap': True}))\n"
        "    sys.exit(0)\n"
        "with (d/'work.txt').open('a') as f:\n"
        "    f.write('work\\n')\n"
        "subprocess.Popen([sys.executable, r'" + str(grandchild) + "'])\n"
        "print(json.dumps({'ok': True}))\n"
        "sys.exit(0)\n")
    outp = data / "child.stdout.tmp"
    errp = data / "child.stderr.tmp"
    ps = (
        "$ErrorActionPreference='Stop'\n"
        "$env:SG_DATA='" + str(data).replace("'", "''") + "'\n"
        "$LogPath='" + str(logpath).replace("'", "''") + "'\n"
        + funcs + "\n"
        "$code = Invoke-WriterProcess -FilePath '" + py + "' -Arguments @('" + str(child).replace("'", "''") + "') -StdOutPath '" + str(outp).replace("'", "''") + "' -StdErrPath '" + str(errp).replace("'", "''") + "' -WaitBudgetSec 30\n"
        "Write-Output \"RESULT=$code\"\n")
    psfile = tmp_path / "drive.ps1"
    psfile.write_text(ps, encoding="utf-8")
    env = os.environ.copy()
    env["SG_DATA"] = str(data)
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-File", str(psfile)],
        env=env, capture_output=True, text=True, timeout=90)
    assert "RESULT=77" in result.stdout, (
        "drain-timeout fail-stop code missing: " + result.stdout + result.stderr)
    assert "RESULT=75" not in result.stdout, "executed work reported as admission-deferred: " + result.stdout
    assert calls.exists(), "no child attempt was ever started"
    assert work.exists(), "the second attempt never executed real work"
    n_calls = len(calls.read_text().splitlines())
    n_work = len(work.read_text().splitlines())
    assert n_calls == 2, "expected exactly 2 attempts (defer + work), got %d" % n_calls
    assert n_work == 1, "expected exactly 1 work execution, got %d" % n_work
    log = logpath.read_text(encoding="utf-8")
    assert "drain timed out" in log, log
    # The fail-stop attempt invalidated its capture files.
    assert outp.read_text(encoding="utf-8") == "", "stale stdout capture left in place"
    assert errp.read_text(encoding="utf-8") == "", "stale stderr capture left in place"


def test_pending_collision_keeps_foreign_file(metrics, monkeypatch):
    """An exclusive-create collision leaves the pre-existing file in place;
    cleanup removes only a pending file this run created."""
    mod, db, out = metrics
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("prior")
    fixed_hex = "e" * 32
    foreign = out.with_name(out.name + "." + fixed_hex + ".pending")
    foreign.write_bytes(b"FOREIGN_PENDING")

    class FixedUuid:
        hex = fixed_hex

    monkeypatch.setattr(mod.uuid, "uuid4", lambda: FixedUuid())
    with pytest.raises(FileExistsError):
        mod.refresh_readonly_snapshot(db, out)
    assert foreign.exists(), "foreign pending was deleted by cleanup"
    assert foreign.read_bytes() == b"FOREIGN_PENDING"


def test_f1_descheduled_other_watchdog_is_not_stale(metrics, monkeypatch):
    """Scenario: the B watchdog callback is delayed past its slice (a
    descheduled thread) and fires while the B collector is active, after the
    A callback was released at join. The interrupt call-site record carries
    the identity of the invocation that issued it."""
    import threading
    mod, db, out = metrics
    gate = threading.Event()
    b_gate = threading.Event()
    attr = _InterruptAttribution(mod, monkeypatch, gate=gate,
                                 open_gate_on_join=True, later_gate=b_gate)

    def collector_a(conn):
        assert attr.tracked_started.wait(5), "watchdog callback never started"
        return {t: {"rowcount": 1, "watermark": 1}
                for t in ("raw_turns", "distilled_points", "rag_chunks")}

    def collector_b(conn, **kwargs):
        # The B watchdog is descheduled: it fires only after the B collector
        # opens its gate, while the B collector is still active. The A callback
        # was released at join before the B collector started.
        assert attr.b_started.wait(5), "B watchdog never started"
        b_gate.set()
        assert attr.invocation(3)["done"].wait(15), "B watchdog never completed"
        return {}

    monkeypatch.setattr(mod, "collect_db", collector_a)
    monkeypatch.setattr(mod, "collect_quality", collector_b)
    diagnostics = {}
    try:
        mod.refresh_readonly_snapshot(db, out, budget_sec=3.5, diagnostics=diagnostics)
    except (TimeoutError, ValueError):
        pass
    gate.set()
    b_gate.set()
    assert attr.tracked_done.wait(15)
    assert attr.invocation(3)["done"].wait(15)
    attr.assert_distinct_tokens()
    b_records = [r for r in attr.ledger if r["ordinal"] == 3]
    assert len(b_records) == 1, "B legitimate watchdog interrupt missing: %r" % attr.ledger
    assert b_records[0]["is_tracked"] is False
    assert attr.stale_interrupt["seen"] is False, (
        "a descheduled legitimate watchdog was misattributed as the stale callback")


def test_m1_descheduled_other_watchdog_is_not_stale(metrics, monkeypatch):
    """Scenario: the tracked callback is held past the join timeout while the
    B watchdog fires during the B collector (a descheduled thread delayed past
    its slice). The interrupt call-site record carries the identity of the
    invocation that issued it."""
    import threading
    mod, db, out = metrics
    hold = threading.Event()
    b_gate = threading.Event()
    attr = _InterruptAttribution(mod, monkeypatch, gate=hold, later_gate=b_gate)

    def collector_a(conn):
        assert attr.tracked_started.wait(5), "watchdog callback never started"
        return {t: {"rowcount": 1, "watermark": 1}
                for t in ("raw_turns", "distilled_points", "rag_chunks")}

    def collector_b(conn, **kwargs):
        # The A bounded join has timed out; A is still held at its gate. Open
        # the B pre-call gate while the B collector is active, then open the
        # A gate after the B callback has completed.
        assert attr.b_started.wait(5), "B watchdog never started"
        b_gate.set()
        assert attr.invocation(3)["done"].wait(15), "B watchdog never completed"
        hold.set()
        assert attr.tracked_done.wait(15), "old callback never completed"
        return {}

    monkeypatch.setattr(mod, "collect_db", collector_a)
    monkeypatch.setattr(mod, "collect_quality", collector_b)
    diagnostics = {}
    try:
        mod.refresh_readonly_snapshot(db, out, budget_sec=3.5, diagnostics=diagnostics)
    except TimeoutError:
        pass
    hold.set()
    b_gate.set()
    assert attr.invocation(3)["done"].wait(15)
    assert attr.tracked_done.wait(15)
    attr.assert_distinct_tokens()
    b_records = [r for r in attr.ledger if r["ordinal"] == 3]
    assert len(b_records) == 1, "B legitimate watchdog interrupt missing: %r" % attr.ledger
    assert b_records[0]["is_tracked"] is False
    assert attr.stale_interrupt["seen"] is False, (
        "a descheduled legitimate watchdog was misattributed as the stale callback")


def test_overlap_stale_a_and_b_keep_own_identity(metrics, monkeypatch):
    """Two invocation callbacks run in parallel: the B callback is held live
    inside the wrapper after delegating its interrupt, while the A callback
    fires. Each call-site ledger record carries the identity of the invocation
    that issued it (ordinal / is_tracked / token)."""
    import threading
    mod, db, out = metrics
    a_gate = threading.Event()
    b_gate = threading.Event()
    b_delegated = threading.Event()
    release_b = threading.Event()

    def post_interrupt(ordinal, is_tracked):
        if not is_tracked and ordinal == 3:
            # B has delegated its interrupt; hold the callback live so the A
            # callback fires while the B callback is still inside the wrapper.
            b_delegated.set()
            assert release_b.wait(15), "B never released"

    attr = _InterruptAttribution(mod, monkeypatch, gate=a_gate, later_gate=b_gate,
                                 post_interrupt=post_interrupt)

    def collector_a(conn):
        assert attr.tracked_started.wait(5), "watchdog callback never started"
        return {t: {"rowcount": 1, "watermark": 1}
                for t in ("raw_turns", "distilled_points", "rag_chunks")}

    def collector_b(conn, **kwargs):
        assert attr.b_started.wait(5), "B watchdog never started"
        b_gate.set()                       # open the B pre-call gate
        assert b_delegated.wait(15), "B watchdog never delegated"
        a_gate.set()                       # release A while B is still live
        assert attr.invocation(1)["quiescent"].wait(15), "A never issued or finished"
        assert attr.tracked_done.wait(15), "A callback never completed"
        release_b.set()                    # let B finish
        assert attr.invocation(3)["done"].wait(15), "B watchdog never completed"
        return {}

    monkeypatch.setattr(mod, "collect_db", collector_a)
    monkeypatch.setattr(mod, "collect_quality", collector_b)
    diagnostics = {}
    try:
        mod.refresh_readonly_snapshot(db, out, budget_sec=6.0, diagnostics=diagnostics)
    except (TimeoutError, ValueError):
        pass
    a_gate.set()
    b_gate.set()
    release_b.set()
    assert attr.tracked_done.wait(15)
    assert attr.invocation(3)["done"].wait(15)
    attr.assert_distinct_tokens()
    a_records = attr.stale_records()
    b_records = [r for r in attr.ledger if r["ordinal"] == 3]
    if a_records:
        # A fires while the B callback is still live; each record keeps its own
        # invocation identity.
        assert len(a_records) == 1, "A interrupt count wrong: %r" % attr.ledger
        assert len(b_records) == 1, "B interrupt count wrong: %r" % attr.ledger
        assert a_records[0]["is_tracked"] is True
        assert b_records[0]["is_tracked"] is False
        assert a_records[0]["token"] is attr.tokens[0]
        assert b_records[0]["token"] is attr.tokens[2]
        pytest.fail("stale A callback interrupted the next collector (A=1): %r" % attr.ledger)
    # No call-site record from the tracked invocation was appended.
    assert len(b_records) == 1, "B legitimate watchdog interrupt missing: %r" % attr.ledger
    assert attr.stale_interrupt["seen"] is False


def test_overlap_wrappers_record_own_identity_in_parallel(metrics, monkeypatch):
    """Two production-shaped watchdog closures are cloned through the same
    Timer factory path and run in parallel against a fake base connection.
    The production watchdog_lock is held across interrupt(), so two production
    callbacks never interrupt simultaneously; this scenario exercises the
    attribution wrapper itself. A Barrier releases both right before
    delegating, in both orders (first=1 and first=2). Each wrapper records the
    identity of its own invocation at the interrupt call-site (ordinal /
    is_tracked / token)."""
    import threading
    mod, db, out = metrics

    class FakeConn:
        def __init__(self):
            self.calls = 0

        def interrupt(self):
            self.calls += 1

    for first in (1, 2):
        barrier = threading.Barrier(2)
        order = []

        def pre_delegate(ordinal, is_tracked):
            # Block right before delegating so the two wrappers overlap, then
            # release in a deterministic order.
            barrier.wait(15)
            if ordinal != first:
                assert attr.invocation(first)["done"].wait(15), "first wrapper stuck"
            order.append(ordinal)

        attr = _InterruptAttribution(mod, monkeypatch, pre_delegate=pre_delegate)
        fake = FakeConn()
        invs = []
        for i in (1, 2):
            token = object()
            aw = [token]
            invs.append(attr.make_watchdog(
                fake, token, aw, threading.Lock(), {"slice": False},
                time.monotonic() + 60.0, gate=None))
        for inv in invs:
            assert inv["done"].wait(15), "wrapper %d never completed" % inv["ordinal"]
        assert len(attr.ledger) == 2, "expected 2 records: %r" % attr.ledger
        by_ord = {r["ordinal"]: r for r in attr.ledger}
        assert set(by_ord) == {1, 2}
        assert by_ord[1]["is_tracked"] is True
        assert by_ord[2]["is_tracked"] is False
        assert by_ord[1]["token"] is attr.tokens[0]
        assert by_ord[2]["token"] is attr.tokens[1]
        assert by_ord[1]["thread"] != by_ord[2]["thread"], "wrappers ran on one thread"
        assert fake.calls == 2, "fake base interrupt count wrong: %d" % fake.calls
        assert order[0] == first, "release order not honored: %r" % order
        assert attr.tokens[0] is not attr.tokens[1], "probe tokens not distinct"
