# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""Room 0309 audit regressions: malformed graph data must not mis-anchor memory."""
from __future__ import annotations
import importlib.util
import io
import json
import sys
import threading
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import pytest

BIN = Path(__file__).resolve().parents[1] / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

def fresh(name, path):
    spec = importlib.util.spec_from_file_location(name, BIN / path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

def symbol(name="alpha", file="mod.py", start=1, end=5, **kw):
    return dict(name=name, qualified_name=name, file=file, kind="function",
                line_start=start, line_end=end, **kw)

def dto(symbols=None):
    return {"dto": "cbm.graph/v1", "symbols": symbols if symbols is not None else [symbol()],
            "edges": [], "provenance": {"index_tool": "test", "commit_or_mtime": "1",
                                       "counts": {"symbols": 1, "edges": 0, "files": 1}}}

@pytest.fixture
def ga(monkeypatch):
    monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
    return fresh("audit_ga", "clm_lib/graph_adapter.py")

@pytest.mark.parametrize("payload", [None, [], {"graph_state":"online","symbols":None,"edges":None},
    {"graph_state":"online","symbols":[None, {"file":None}],"edges":[None, {"source":None}]}])
def test_graph_query_malformed_is_safe(ga, payload):
    assert ga.query_symbols(payload, file_contains="mod") == []
    assert ga.query_edges(payload, source_contains="mod") == []

def test_dto_pathlike_bom(ga, tmp_path):
    p = tmp_path / "dto.json"
    p.write_text(json.dumps(dto()), encoding="utf-8-sig")
    assert ga.load_dto(p).get("dto") == "cbm.graph/v1"

@pytest.mark.parametrize("payload", [[], "bad", 42])
def test_dto_json_scalar_degrades(ga, tmp_path, payload):
    p = tmp_path / "dto.json"
    p.write_text(json.dumps(payload))
    assert ga.load_dto(str(p))["graph_state"] == "offline"

def test_dto_bad_fields_and_bounded_errors(ga):
    bad = dto([symbol(start=0), symbol(file=None)])
    assert ga.validate_dto(bad)
    assert len(ga.validate_dto(dto([{}] * 10000))) <= 65

def test_null_envelope_survives_projection(ga):
    assert ga.project_graph({"graph_state":"null","symbols":[],"edges":[],
                             "provenance":{},"error":None})["graph_state"] == "null"

def test_anchor_projected_order_independent():
    a = fresh("audit_anchor_order", "clm_lib/anchor.py")
    symbols = [dict(anchor=n, file="mod.py", kind="function", line_start=1, line_end=5)
               for n in ["z", "a"]]
    assert a.anchor_point_to_symbol("mod.py", 2, symbols) == ("a", "ok")
    assert a.anchor_point_to_symbol("mod.py", 2, list(reversed(symbols))) == ("a", "ok")

@pytest.mark.parametrize("start", [0, None, -1])
def test_anchor_invalid_start_never_contains(start):
    a = fresh("audit_anchor_start", "clm_lib/anchor.py")
    assert a.anchor_point_to_symbol("mod.py", 2, [symbol(start=start)])[0] is None

def test_anchor_exact_file_beats_suffix_and_unnamed():
    a = fresh("audit_anchor_exact", "clm_lib/anchor.py")
    assert a.anchor_point_to_symbol("mod.py", 2, [
        symbol("wrong", "other/mod.py", 2, 2), symbol("right", end=5)
    ]) == ("right", "ok")
    assert a.anchor_point_to_symbol("mod.py", 2, [
        symbol("", start=2, end=2), symbol("right")
    ]) == ("right", "ok")

def test_anchor_generator_failure_degrades():
    a = fresh("audit_anchor_iter", "clm_lib/anchor.py")
    def broken():
        yield symbol()
        raise OSError("incomplete graph")
    assert a.anchor_point_to_symbol("mod.py", 2, broken())[0] is None
    assert a.anchor_point_to_symbol("mod.py", 2, iter([])) == (None, "no_symbols")

def test_coverage_ignores_phantom_spans(tmp_path):
    m = fresh("audit_coverage", "clm_anchor_coverage.py")
    p = tmp_path / "dto.json"
    p.write_text(json.dumps(dto([symbol(start=0,end=0), symbol(file=""), None])))
    assert m.load_spans(p) == {}

def test_bridge_invalid_environment_is_safe(monkeypatch):
    monkeypatch.setenv("GRAPH_BRIDGE_TIMEOUT_S", "bad")
    monkeypatch.setenv("GRAPH_BRIDGE_COOLDOWN_S", "nan")
    m = fresh("audit_bridge_env", "graph_bridge.py")
    assert 0 < m.GRAPH_BRIDGE_TIMEOUT_S < 60
    assert m.GRAPH_BRIDGE_COOLDOWN_S >= 0

def test_bridge_pathlike_and_bad_path(monkeypatch):
    m = fresh("audit_bridge_path", "graph_bridge.py")
    monkeypatch.setattr(m, "_post", lambda *a: {"results":[]})
    assert m.graph_query(Path("repo"), "foo") == []
    assert m.graph_query(123, "foo", return_status=True)["graph_status"] == "error"

def test_bridge_healthy_requests_can_overlap(monkeypatch):
    m = fresh("audit_bridge_concurrency", "graph_bridge.py")
    barrier = threading.Barrier(2)
    class Response:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self, *args):
            barrier.wait(timeout=2)
            return b'{"results":[{"id":1}]}'
    monkeypatch.setattr(m.urllib.request, "urlopen", lambda *a, **k: Response())
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: m.graph_query("repo", "foo"), range(2)))
    assert all(len(x) == 1 for x in results)

def test_bridge_http_missing_retains_status(monkeypatch):
    m = fresh("audit_bridge_http", "graph_bridge.py")
    def fail(*args, **kw):
        raise urllib.error.HTTPError("http://localhost", 404, "missing", {},
            io.BytesIO(b'{"graph_status":"missing","error":"index absent"}'))
    monkeypatch.setattr(m.urllib.request, "urlopen", fail)
    result = m.graph_query("repo", "foo", return_status=True)
    assert result["graph_status"] == "missing"
    assert m._CIRCUIT_OPEN_UNTIL == 0

def test_bridge_context_canonical_timeout(monkeypatch):
    m = fresh("audit_bridge_status", "graph_bridge.py")
    monkeypatch.setattr(m, "_post", lambda *args: None)
    assert m.graph_context_for_council("repo","foo")["graph_status"] == "timeout"
