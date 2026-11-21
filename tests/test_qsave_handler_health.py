# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""WHY (S8(C), draft §15.8 / plan S8(C)): handler errors are observed passively -
never probed, never flipping ok; the additive /health field carries a bounded,
visible count with a fence and a merge that cannot corrupt the stored pair.

Recorder contract: draft §10.1(a)-(i). Field composition: plan S8(A)3-6.
Lands at S8 with the routes_read/api edits (module created by S3 with seed proof).
"""
import builtins
import io
import json
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from clm_lib import handler_health as hh
from clm_lib import retrieval_health as rh
from clm_lib import routes_read as rr

ROOT = Path(__file__).resolve().parents[1]


def _health_fixture(monkeypatch, tmp_path):
    """Mirror tests/test_audit12_retrieval_contracts.py:13-25 (_health_route)."""
    db = tmp_path / "health.db"
    sqlite3.connect(db).close()
    monkeypatch.setattr(rr, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(rr, "DB_PATH", db, raising=False)
    monkeypatch.setattr(rr, "Path", Path, raising=False)
    monkeypatch.setattr(rr, "connect_readonly", lambda: sqlite3.connect(db), raising=False)
    monkeypatch.setattr(rr, "get_log_event_status", lambda: (0, None), raising=False)
    monkeypatch.setattr(rr, "semantic_capability",
                        lambda: {"semantic_ready": True, "last_semantic_error": None})
    monkeypatch.setattr(rr, "_active_api_module",
                        lambda: type("M", (), {"__file__": __file__})())
    for name, value in (("DEFAULT_PORT", 8082), ("RUNTIME_SOURCE_SHA256", "fixture")):
        monkeypatch.setattr(rr, name, value, raising=False)
    monkeypatch.setattr(rr, "source_sha256", lambda: "fixture", raising=False)


def _seed_retrieval_healthy():
    rh._RECENT = rh.RetrievalHealth()
    for _ in range(5):
        rh._RECENT.record({"ok": True}, elapsed_ms=10, budget_s=15)


def _fresh_handler(monkeypatch):
    rec = hh.HandlerHealth()
    monkeypatch.setattr(hh, "_RECENT", rec)
    return rec


def test_d23_20_four_unknown_fifth_degraded_ok_never_flips(monkeypatch, tmp_path):
    _health_fixture(monkeypatch, tmp_path)
    _seed_retrieval_healthy()
    rec = _fresh_handler(monkeypatch)
    for i in range(4):
        rec.record("/qagent_save", "ModuleNotFoundError")
        result = rr.handle_health()
        assert result["ok"] is True
        assert result["handler_errors"]["status"] == "unknown"
        assert result["handler_errors"]["samples"] == i + 1
        assert result["status"] == "healthy"
    rec.record("/qagent_save", "ModuleNotFoundError")
    result = rr.handle_health()
    assert result["ok"] is True
    assert result["status"] == "degraded"       # handler signal ALONE drives it (A389)
    snap = result["handler_errors"]
    assert snap["status"] == "degraded"
    assert snap["samples"] == 5 and snap["degraded_packets"] == 0
    assert snap["by_path"] == {"/qagent_save": 5}
    assert snap["scope"] == "handler" and snap["passive"] is True
    assert snap["window_s"] == 300 and snap["min_samples"] == 5
    assert snap["max_samples"] == 1000


def test_degraded_bucket_separates_and_never_counts(monkeypatch):
    rec = hh.HandlerHealth()
    for _ in range(5):
        rec.record("/qagent_save", "ModuleNotFoundError", degraded=True)
    snap = rec.snapshot()
    assert snap["status"] == "unknown" and snap["samples"] == 0
    assert snap["degraded_packets"] == 5
    assert all(s[3] is True for s in rec._degraded)   # degraded-store flag always True (§10.1(b))


def test_or_term_retrieval_degraded_and_unknown_converse(monkeypatch, tmp_path):
    _health_fixture(monkeypatch, tmp_path)
    rh._RECENT = rh.RetrievalHealth()
    for _ in range(5):
        rh._RECENT.record({"ok": False}, elapsed_ms=10, budget_s=15)   # bad/n = 1.0 >= 0.5
    _fresh_handler(monkeypatch)
    result = rr.handle_health()
    assert result["ok"] is True and result["status"] == "degraded"
    # converse: unknown handler snapshot + unknown retrieval -> existing rule decides
    rh._RECENT = rh.RetrievalHealth()
    result = rr.handle_health()
    assert result["ok"] is True and result["status"] == "healthy"


def test_window_boundary_prune_and_per_bucket_eviction():
    clock = [0.]
    h = hh.HandlerHealth(clock=lambda: clock[0])
    for _ in range(5):
        h.record("/p", "E")
    assert h.snapshot()["status"] == "degraded"
    clock[0] = 300.
    assert h.snapshot()["samples"] == 5          # exactly-300s sample is KEPT (>)
    clock[0] = 300.001
    assert h.snapshot()["samples"] == 0
    assert h.snapshot()["status"] == "unknown"
    for _ in range(1001):
        h.record("/p", "E")
    snap = h.snapshot()
    # Eviction is AT INSERT per bucket (§10.1(e)); window-expiry pruning never
    # touches the stores (§10.1(f)). The 5 pre-window samples stay in the deque,
    # so the 1001-sample flood evicts 5 old + 1 new = 6 (not 1).
    assert snap["samples"] == 1000 and snap["evicted"] == 6
    for _ in range(1001):
        h.record("/q", "E", degraded=True)
    snap = h.snapshot()
    assert snap["degraded_packets"] == 1000      # cross-bucket isolation
    assert snap["samples"] == 1000               # flood never evicted counted samples
    assert snap["evicted"] == 7                  # +1 eviction in the degraded bucket


def test_non_string_drop_counts_lifetime_and_never_coerces():
    h = hh.HandlerHealth()
    h.record(None, "E")          # type: ignore[arg-type]
    h.record("/p", 123)          # type: ignore[arg-type]
    snap = h.snapshot()
    assert snap["dropped"] == 2 and snap["samples"] == 0
    h.record("/p", "E")
    assert h.snapshot()["dropped"] == 2          # lifetime-cumulative, never windowed


def test_five_tuple_shape_and_routing_predicate():
    h = hh.HandlerHealth(clock=lambda: 42.)
    h.record("/p", "E")
    h.record("/q", "E2", degraded=True, committed=True)
    assert list(h._counted) == [(42., "/p", "E", False, False)]
    assert list(h._degraded) == [(42., "/q", "E2", True, True)]


def test_snapshot_never_raises_last_good_deepcopy_and_no_pair(monkeypatch):
    clock = [0.]
    h = hh.HandlerHealth(clock=lambda: clock[0])
    for _ in range(5):
        h.record("/p", "E")
    good = h.snapshot()
    assert good["status"] == "degraded"
    good["by_path"]["mutated"] = 1               # served dict is NOT the stored pair

    def boom(*a, **k):
        raise RuntimeError("fixture aggregation failure")

    monkeypatch.setattr(h, "_aggregate", boom)
    failed = h.snapshot()
    assert failed["status"] == "degraded"        # pair's STORED status governs (precedence)
    assert failed["snapshot_failures"] == 1
    assert "mutated" not in failed["by_path"]    # deep-copy separation (nested probe)
    failed["by_path"]["mutated"] = 2
    again = h.snapshot()
    assert again["snapshot_failures"] == 2       # one increment per failed serve
    assert "mutated" not in again["by_path"]     # stored pair counters/nesting unchanged
    # reverse direction: in-age UNKNOWN pair governs even with >=5 live samples
    clock[0] = 1.
    h2 = hh.HandlerHealth(clock=lambda: clock[0])
    h2.snapshot()                                # stores an unknown pair at t=1
    for _ in range(5):
        h2.record("/p", "E")
    monkeypatch.setattr(h2, "_aggregate", boom)
    assert h2.snapshot()["status"] == "unknown"
    # NO-PAIR branch: zeroed window aggregates + CURRENT lifetime counters
    fresh = hh.HandlerHealth(clock=lambda: 0.)
    fresh.record(None, "E")      # type: ignore[arg-type]  -> dropped = 1
    monkeypatch.setattr(fresh, "_aggregate", boom)
    empty = fresh.snapshot()
    assert empty["status"] == "unknown"
    assert empty["samples"] == 0 and empty["degraded_packets"] == 0 and empty["by_path"] == {}
    assert empty["dropped"] == 1 and empty["snapshot_failures"] == 1
    empty["by_path"]["pollution"] = 1
    assert fresh.snapshot()["by_path"] == {}     # fresh dict per serve (A390)
    # pair expiry: failed serve beyond WINDOW_S serves the empty shape
    clock[0] = 302.
    expired = h.snapshot()
    assert expired["status"] == "unknown" and expired["samples"] == 0


def test_fence_merge_conjunction_two_plus_two(monkeypatch, tmp_path):
    _health_fixture(monkeypatch, tmp_path)
    _seed_retrieval_healthy()
    rec = _fresh_handler(monkeypatch)
    monkeypatch.setattr(rr, "_HANDLER_SNAPSHOT_FAILURES", 0, raising=False)
    real_import = builtins.__import__
    blocked = [False]

    def maybe_block(name, *args, **kwargs):
        if blocked[0] and name == "clm_lib.handler_health":
            raise ImportError("fixture: handler_health unavailable")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", maybe_block)
    blocked[0] = True
    for expected in (1, 2):
        snap = rr.handle_health()["handler_errors"]
        assert snap["status"] == "unknown" and snap["samples"] == 0
        assert snap["by_path"] == {} and snap["dropped"] == 0 and snap["evicted"] == 0
        assert snap["snapshot_failures"] == expected  # fence serve carries the fallback counter
    assert rr._HANDLER_SNAPSHOT_FAILURES == 2    # one fallback increment per import failure
    blocked[0] = False
    for _ in range(5):
        rec.record("/p", "E")
    served = rr.handle_health()["handler_errors"]   # success serve stores the pair
    assert served["status"] == "degraded"

    def boom(*a, **k):
        raise RuntimeError("fixture aggregation failure")

    monkeypatch.setattr(rec, "_aggregate", boom)
    rr.handle_health()                           # recorder internal failure #1
    served = rr.handle_health()["handler_errors"]  # failure #2 with in-age pair
    assert served["snapshot_failures"] == 4      # recorder 2 + fallback 2 (A167 merge)
    assert served["status"] == "degraded"        # stored status governs the failed serve


def test_resolve_once_noop_binding_is_startup_visible():
    """v9 N4-N10: pre-seed sys.modules with a record-less stub BEFORE importing
    routes_write; the binding resolves to a no-op, stderr line emitted ONCE."""
    script = (
        "import sys, types\n"
        "import clm_lib\n"
        "stub = types.ModuleType('clm_lib.handler_health')\n"
        "stub.snapshot = lambda: {'status': 'unknown'}\n"
        "sys.modules['clm_lib.handler_health'] = stub\n"
        "import clm_lib.routes_write as rw\n"
        "assert rw._HANDLER_RECORD_NOOP is True\n"
        "rw._record_handler_error('/p', 'E')\n"
        "rw._record_handler_error('/p', 'E', degraded=True)\n"
        "print('RESOLVE_ONCE_OK')\n"
    )
    result = subprocess.run([sys.executable, "-c", script], cwd=ROOT / "bin",
                            capture_output=True, text=True, encoding="utf-8", errors="replace")
    assert result.returncode == 0, result.stderr
    assert "RESOLVE_ONCE_OK" in result.stdout
    assert result.stderr.count(
        "HANDLER_HEALTH_RECORD_UNAVAILABLE module=routes_write error=record") == 1


def _dispatcher_obj(api, path, body_bytes):
    """§15.8 harness: bypass BaseHTTPRequestHandler.__init__ via __new__."""
    obj = api.Handler.__new__(api.Handler)
    obj.path = path
    obj.headers = {"Content-Length": str(len(body_bytes)), "Host": "127.0.0.1:8082"}
    obj.rfile = io.BytesIO(body_bytes)
    obj.wfile = io.BytesIO()
    obj.client_address = ("127.0.0.1", 9999)
    sent = []
    obj._send = lambda status, packet, *a, **k: sent.append((status, packet))
    obj._write_response = lambda *a, **k: True
    obj.send_response = lambda *a, **k: None
    obj.send_header = lambda *a, **k: None
    obj.end_headers = lambda *a, **k: None
    return obj, sent


def test_pre_dispatch_400_records_nothing(monkeypatch):
    import clm_librarian_api as api
    rec = _fresh_handler(monkeypatch)
    obj, sent = _dispatcher_obj(api, "/qagent_save", b"{ not json")
    obj.do_POST()
    assert sent and sent[0][0] == 400
    assert rec.snapshot()["samples"] == 0        # pre-dispatch failure NEVER recorded


def test_marked_pre_put_escape_plain_500_no_retryable_and_one_record(monkeypatch):
    import clm_librarian_api as api
    from clm_lib import routes_write as rw
    rec = _fresh_handler(monkeypatch)

    def marked(*a, **k):
        exc = ModuleNotFoundError("No module named 'qsleep'")
        setattr(exc, "_qsave_exec_phase", True)
        raise exc

    monkeypatch.setattr(rw, "_read_provider_marker", marked)
    monkeypatch.setattr(rw, "_qagent_control_refusal", lambda *a, **k: None)
    obj, sent = _dispatcher_obj(api, "/qagent_save", json.dumps({}).encode())
    obj.do_POST()
    assert sent and sent[0][0] == 500
    packet = sent[0][1]
    assert packet["error"] == "internal_server_error"
    assert packet["error_name"] == "ModuleNotFoundError"
    assert "retryable" not in packet             # v7 N2-01 override WITHDRAWN
    snap = rec.snapshot()
    assert snap["samples"] == 1                  # M15 record lands in the 500 arm



def test_static_census_no_dispatch_names_in_routes_read(monkeypatch):
    """§15.8 static census: handlers never imported into the read module."""
    import subprocess
    names = ("handle_qagent_save|handle_qagent_status|handle_qnight_backend|"
             "handle_qagent_probe|handle_qagent_mode")
    quoted = json.dumps(names)
    pat = r"git grep -n -E " + quoted + r" -- bin/clm_lib/routes_read.py"
    empty = subprocess.run(pat, cwd=ROOT, shell=True, capture_output=True, text=True,
                           encoding="utf-8", errors="replace")
    assert empty.returncode == 1 and empty.stdout.strip() == ""  # 0 hits
    control = subprocess.run(r"git grep -n -E " + quoted + r" -- bin/",
                             cwd=ROOT, shell=True, capture_output=True, text=True,
                             encoding="utf-8", errors="replace")
    assert control.returncode == 0 and control.stdout.strip() != ""  # positive control


def test_single_count_invariant_one_set_marker_failure(monkeypatch, tmp_path):
    """§15.8: one marker failure records exactly one counted sample."""
    from clm_lib import routes_write as rw
    rec = _fresh_handler(monkeypatch)
    monkeypatch.setattr(rw, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(rw, "_qagent_control_refusal", lambda *a, **k: None)
    monkeypatch.setattr(rw, "_provider_markers",
                        lambda *a, **k: (_ for _ in ()).throw(
                            rw._ProviderMarkerError(Path("/fixture-ledger/x"), committed=False)))
    monkeypatch.setattr(rw, "HOME", tmp_path, raising=False)
    body = {"target": "qnight", "model": "m"}
    result = rw.handle_qagent_save(body, control_token="x")
    assert result.get("ok") is False
    snap = rec.snapshot()
    assert snap["samples"] == 1
    assert snap["by_path"] == {"/qagent_save": 1}


def test_post_dispatch_400_records(monkeypatch):
    """Converse of pre-dispatch exclusion: after dispatch_reached, a 400 records."""
    import clm_librarian_api as api
    rec = _fresh_handler(monkeypatch)
    obj, sent = _dispatcher_obj(api, "/qagent_save", json.dumps({}).encode())

    def raising(*a, **k):
        raise ValueError("fixture: invalid after dispatch")

    monkeypatch.setattr(api, "handle_qagent_save", raising)
    obj.do_POST()
    assert sent and sent[0][0] == 400
    snap = rec.snapshot()
    assert snap["samples"] == 1
    assert snap["by_path"] == {"/qagent_save": 1}


def test_m15_integration_leg_status_binding_patch_unknown_to_degraded(monkeypatch):
    """§15.8 M15: patch the API module's imported binding (the defining-module
    patch is VACUOUS), drive 5 POST /qagent_status, watch handler_errors flip."""
    import clm_librarian_api as api
    rec = _fresh_handler(monkeypatch)
    calls = {"n": 0}

    def boom(*a, **k):
        calls["n"] += 1
        raise RuntimeError("fixture: forced status failure")

    monkeypatch.setattr(api, "handle_qagent_status", boom)
    statuses = []
    for _ in range(5):
        obj, sent = _dispatcher_obj(api, "/qagent_status", json.dumps({}).encode())
        obj.do_POST()
        assert sent and sent[0][0] == 500
        statuses.append(rec.snapshot()["status"])
    assert statuses == ["unknown", "unknown", "unknown", "unknown", "degraded"]
    snap = rec.snapshot()
    assert snap["by_path"] == {"/qagent_status": 5}
    assert calls["n"] == 5


def test_snapshot_importerror_propagates_without_fallback(monkeypatch, tmp_path):
    _health_fixture(monkeypatch, tmp_path)
    _seed_retrieval_healthy()
    _fresh_handler(monkeypatch)
    monkeypatch.setattr(rr, "_HANDLER_SNAPSHOT_FAILURES", 0)

    def broken_snapshot():
        raise ImportError("fixture: snapshot calculation failed")

    monkeypatch.setattr(hh, "snapshot", broken_snapshot)
    with pytest.raises(ImportError, match="snapshot calculation failed"):
        rr.handle_health()
    assert rr._HANDLER_SNAPSHOT_FAILURES == 0
