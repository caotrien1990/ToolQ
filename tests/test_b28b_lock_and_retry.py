"""B28b L2: a lock is reclaimed only on PROOF, and a retry class names the fault.

Why these tests exist:
  * qsleep.lock was reclaimed whenever the PID probe FAILED. tasklist returning a
    nonzero exit, or no output, is not evidence that the owner died, so a failed
    probe stole the lock from a LIVE QSleep and two passes ran at once.
  * A PID is reused. A lock recording only ``written_at`` cannot tell its owner
    from a new process that inherited the number, so ownership needs the process
    creation time.
  * ``remove_lock`` trusted a matching PID. After a restart the same PID is a
    different process, so release needs a per-claim token held in THIS process.
  * The runner charges a raw group toward quarantine on an ``invalid`` outcome.
    A refused gate, a dead wire or a lost lease says nothing about the raw data,
    so the kick must say ``attempted: False`` / ``retry_kind: recoverable`` and a
    published queue must keep saying ``published`` whatever fails after it
    (FIX_TOOLQ_1809 #44).
"""
from __future__ import annotations

import importlib.util
import json
import sys
import time
from pathlib import Path
from urllib.error import URLError

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "qsleep" / "bin"
CTRL = ROOT / "qsleep" / "controller"


def _load(name, path):
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    for sub in ("controller", "ledger", "schema"):
        sub_path = str(ROOT / "qsleep" / sub)
        if sub_path not in sys.path:
            sys.path.insert(0, sub_path)
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture()
def core():
    return _load("qsleep_core_b28b", CTRL / "qsleep_core.py")


@pytest.fixture()
def kick():
    return _load("kick_qsleep_b28b", CTRL / "kick_qsleep.py")


@pytest.fixture()
def adjudication():
    return _load("adjudication_client_b28b", CTRL / "adjudication_client.py")


def _write_lock_file(path, payload):
    (path / "qsleep.lock").write_text(json.dumps(payload), encoding="utf-8")


def test_unreadable_or_incomplete_lock_blocks_and_is_kept(core, tmp_path):
    # A lock we cannot reason about is NOT a stale lock: deleting it is how two
    # QSleep passes ended up running at once.
    for payload in ({}, {"pid": 0}, {"pid": True, "create_time": 1.0},
                    {"pid": 4242}, {"pid": 4242, "create_time": "nope"},
                    {"pid": 4242, "create_time": float("inf")}):
        _write_lock_file(tmp_path, payload)
        ok, why = core.check_lock(str(tmp_path))
        assert ok is False, payload
        assert "unknown" in why or "invalid" in why, (payload, why)
        assert (tmp_path / "qsleep.lock").exists(), payload
    (tmp_path / "qsleep.lock").write_text("{not json", encoding="utf-8")
    ok, why = core.check_lock(str(tmp_path))
    assert (ok, (tmp_path / "qsleep.lock").exists()) == (False, True), why


def test_live_owner_blocks_and_recycled_pid_is_reclaimed(core, tmp_path):
    import os
    me = os.getpid()
    born = core.process_create_time(me)
    assert born is not None, "process_create_time must answer for our own PID"

    _write_lock_file(tmp_path, {"pid": me, "create_time": born})
    ok, why = core.check_lock(str(tmp_path))
    assert ok is False and str(me) in why
    assert (tmp_path / "qsleep.lock").exists()

    # Same PID, a DIFFERENT process: the recorded birth does not match ours.
    _write_lock_file(tmp_path, {"pid": me, "create_time": born - 500.0})
    ok, why = core.check_lock(str(tmp_path))
    assert ok is True, why
    assert not (tmp_path / "qsleep.lock").exists()


def test_written_at_only_lock_reclaims_a_process_born_after_it(core, tmp_path):
    import os
    me = os.getpid()
    born = core.process_create_time(me)
    # Legacy lock shape: our process started AFTER the lock was written, so the
    # number was recycled.
    _write_lock_file(tmp_path, {"pid": me, "written_at": born - 60.0})
    assert core.check_lock(str(tmp_path))[0] is True
    assert not (tmp_path / "qsleep.lock").exists()
    # A lock written after we were born may still be ours: block.
    _write_lock_file(tmp_path, {"pid": me, "written_at": born + 60.0})
    assert core.check_lock(str(tmp_path))[0] is False
    assert (tmp_path / "qsleep.lock").exists()


def test_release_needs_this_process_claim_not_just_a_matching_pid(core, tmp_path):
    import os
    me = os.getpid()
    # A lock file carrying OUR pid that we never claimed: after a restart the
    # same number is a different process, so releasing it is theft.
    _write_lock_file(tmp_path, {"pid": me, "written_at": time.time()})
    assert core.remove_lock(str(tmp_path)) is False
    assert (tmp_path / "qsleep.lock").exists()

    (tmp_path / "qsleep.lock").unlink()
    core.write_lock(str(tmp_path))
    recorded = json.loads((tmp_path / "qsleep.lock").read_text(encoding="utf-8"))
    assert recorded["pid"] == me
    assert recorded.get("owner_token"), "write_lock must record a per-claim token"
    # Someone replaced the file under us: the token no longer matches.
    _write_lock_file(tmp_path, {"pid": me, "owner_token": "other",
                                "written_at": time.time()})
    assert core.remove_lock(str(tmp_path)) is False
    assert (tmp_path / "qsleep.lock").exists()


def test_write_lock_records_process_identity(core, tmp_path):
    import os
    core.write_lock(str(tmp_path))
    data = json.loads((tmp_path / "qsleep.lock").read_text(encoding="utf-8"))
    assert data["pid"] == os.getpid()
    assert "create_time" in data, "a PID without its birth cannot prove ownership"
    assert data["create_time"] == core.process_create_time(os.getpid())



def _kick_call(kick, tmp_path):
    return kick.run_one_cluster("q", str(tmp_path / "qsleep"),
                                str(tmp_path / "skills"), str(tmp_path / "queue"))


def test_gate_refusal_is_not_an_attempt(kick, tmp_path, monkeypatch):
    # The runner must stop the pass, not charge the group: nothing read the raw.
    monkeypatch.setattr(kick.qsleep_core, "gate_all",
                        lambda ledger_dir: {"gate": "blocked", "reason": "ram_low"})
    out = _kick_call(kick, tmp_path)
    assert out["attempted"] is False, out
    assert out["skipped"] == "ram_low", out

    monkeypatch.setattr(kick.qsleep_core, "gate_all", lambda d: {"gate": "ok"})
    monkeypatch.setattr(kick.qsleep_core, "check_lock", lambda d: (False, "busy"))
    out = _kick_call(kick, tmp_path)
    assert (out.get("attempted"), out.get("skipped")) == (
        False, "qsleep_already_running"), out


def test_a_dead_wire_is_recoverable_and_our_lock_is_released(kick, tmp_path,
                                                             monkeypatch):
    seen = {}
    monkeypatch.setattr(kick.qsleep_core, "gate_all", lambda d: {"gate": "ok"})
    monkeypatch.setattr(kick.qsleep_core, "check_lock", lambda d: (True, ""))
    monkeypatch.setattr(kick.qsleep_core, "write_lock",
                        lambda d: seen.__setitem__("locked", True))
    monkeypatch.setattr(kick.qsleep_core, "remove_lock",
                        lambda *a, **k: seen.__setitem__("unlocked", True))
    monkeypatch.setattr(kick.qwake, "reclaim_expired_leases", lambda d: None)
    monkeypatch.setattr(kick.qwake, "gc_orphan_runs", lambda d: None)

    def dead_wire(*a, **k):
        raise URLError("connection refused")

    monkeypatch.setattr(kick.cluster_runner, "run_cluster_scope", dead_wire)
    out = _kick_call(kick, tmp_path)
    assert out["ok"] is False, out
    assert out.get("retry_kind") == "recoverable", out
    assert seen.get("locked") is True and seen.get("unlocked") is True, seen


def test_adjudicate_names_the_transport_fault(adjudication, monkeypatch):
    # A librarian that never answered did not judge the candidate: the caller
    # must be able to tell a dead wire from a verdict on the data.
    def dead(*a, **k):
        raise URLError("connection refused")

    monkeypatch.setattr(adjudication, "_ka_post_json", dead)
    out = adjudication.adjudicate({"raw_ids": [1]}, {"id": "c1"},
                                  base_url="http://127.0.0.1:1")
    assert out["ok"] is False
    assert out.get("transport_kind") == "connection", out


def test_queue_builder_has_no_silent_schema_fallback():
    # A try/except ImportError fallback silently downgraded validation, so a
    # broken SOT import shipped unvalidated queue items.
    import ast
    src = (CTRL / "queue_builder.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    def _names(nodes):
        return [n.module for n in nodes
                if isinstance(n, ast.ImportFrom) and n.module == "clm_candidate_queue"]

    top = _names(tree.body)
    assert top, "queue_builder must import the canonical schema at module level"
    guarded = [m for t in ast.walk(tree) if isinstance(t, ast.Try)
               for m in _names(list(ast.walk(t)))]
    assert guarded == [], "the canonical schema import must not be fallback-guarded"
    assert "_canon_validate" in src


def test_state_io_pid_probes_never_spawn_a_process():
    # Every tasklist spawn flashed a console window AND read its own failure as
    # 'process dead', which stole live locks.
    src = code_only(ROOT / "qsleep" / "state_io.py")
    assert "tasklist" not in src, "state_io must not spawn tasklist"
    assert "subprocess" not in src, "state_io must not spawn a child process"
    # The WHY must survive in prose, naming what was removed.
    raw = (ROOT / "qsleep" / "state_io.py").read_text(encoding="utf-8")
    assert "tasklist" in raw, "keep the WHY for the removal"


def code_only(path):
    """Source with comments and docstrings removed.

    A WHY-comment is allowed - required, even - to NAME the banned call it
    replaced. Grepping raw source then fails on its own documentation, so every
    'this call must be gone' assertion reads code, never prose.
    """
    import ast
    import io
    import tokenize
    src = Path(path).read_text(encoding="utf-8")
    out = []
    prev_end = (1, 0)
    prev_type = tokenize.INDENT
    for tok in tokenize.generate_tokens(io.StringIO(src).readline):
        if tok.type == tokenize.COMMENT:
            continue
        if (tok.type == tokenize.STRING
                and prev_type in (tokenize.INDENT, tokenize.NEWLINE,
                                  tokenize.NL, tokenize.DEDENT, tokenize.ENCODING)):
            continue  # a bare string statement = a docstring
        if tok.start != prev_end:
            out.append(" ")
        out.append(tok.string)
        prev_end = tok.end
        if tok.type not in (tokenize.NL, tokenize.COMMENT):
            prev_type = tok.type
    text = "".join(out)
    ast.parse(src)  # the stripper must not have been handed broken source
    return text


def test_every_http_deadline_name_adjudication_imports_exists_at_runtime():
    """The scoped pyright suppressions in adjudication_client must stay SAFE.

    qsleep/controller/_http_deadline.py re-exports only 3 names for pyright
    while adjudication_client imports 5; the other 2 arrive via
    globals().update from the SOT. The suppression is honest only while the
    runtime really does resolve all 5, so measure it instead of trusting it.
    """
    import ast
    src = (CTRL / "adjudication_client.py").read_text(encoding="utf-8")
    wanted = sorted(a.name for n in ast.parse(src).body
                    if isinstance(n, ast.ImportFrom)
                    and n.module == "_http_deadline" for a in n.names)
    assert len(wanted) >= 5, wanted
    mod = _load("http_deadline_b28b", CTRL / "_http_deadline.py")
    missing = [n for n in wanted if getattr(mod, n, None) is None]
    assert missing == [], missing


def test_queue_builder_defines_no_canonical_fallback_names():
    # Measured gap: banning a guarded IMPORT is not enough. The fallback this
    # removed also DEFINED the _canon_* names itself, so a try/except that
    # re-binds them is the same validation downgrade under a new shape.
    import ast
    src = (CTRL / 'queue_builder.py').read_text(encoding='utf-8')
    rebound = []
    for node in ast.walk(ast.parse(src)):
        if not isinstance(node, ast.Try):
            continue
        for inner in ast.walk(node):
            name = None
            if isinstance(inner, ast.FunctionDef):
                name = inner.name
            elif isinstance(inner, ast.Name) and isinstance(inner.ctx, ast.Store):
                name = inner.id
            if name and name.lower().startswith('_canon'):
                rebound.append(name)
    assert rebound == [], rebound


def test_a_lock_we_cannot_read_blocks_and_is_kept(core, tmp_path, monkeypatch):
    # Measured gap: every other case wrote a READABLE lock, so the OSError
    # path was never exercised. A share violation or an ACL denial says
    # nothing about the owner, and reclaiming on it is how two passes ran.
    lock = tmp_path / 'qsleep.lock'
    lock.write_text('{}', encoding='utf-8')
    real = Path.read_bytes

    def denied(self, *a, **k):
        if self.name == 'qsleep.lock':
            raise PermissionError('share violation')
        return real(self, *a, **k)

    monkeypatch.setattr(Path, 'read_bytes', denied)
    ok, why = core.check_lock(str(tmp_path))
    monkeypatch.undo()
    assert ok is False, why
    assert 'unreadable' in why or 'unknown' in why, why
    assert lock.exists()


def test_a_failed_or_empty_pid_probe_keeps_the_lock(core, tmp_path, monkeypatch):
    # Measured gap: the tasklist fallback only runs when the identity probe
    # answers None, which no other test reaches. tasklist failing, or printing
    # nothing, is the exact signal the old code read as the owner is dead.
    import subprocess as sp

    class Fake:
        def __init__(self, rc, out):
            self.returncode = rc
            self.stdout = out
            self.stderr = ''

    _write_lock_file(tmp_path, {'pid': 424242, 'create_time': 1.0})
    monkeypatch.setattr(core, 'process_create_time', lambda pid: None)
    for rc, out in ((1, ''), (0, ''), (0, '   '), (1, 'INFO: no tasks')):
        monkeypatch.setattr(sp, 'run', lambda *a, **k: Fake(rc, out))
        ok, why = core.check_lock(str(tmp_path))
        assert ok is False, (rc, out, why)
        assert (tmp_path / 'qsleep.lock').exists(), (rc, out)
