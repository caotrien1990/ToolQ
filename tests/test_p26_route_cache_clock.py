"""WHY: dashboard probe caches/rates must not freeze or spike on a UTC correction."""
import ast
import io
import json
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any

import pytest
from clm_lib import dashboard_publisher as pub
from test_p26_runtime_clocks import Clock


def load_function(name, clock, values):
    source = Path(__file__).resolve().parents[1] / "bin/clm_lib/routes_read.py"
    tree = ast.parse(source.read_text(encoding="utf-8-sig"))
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    # Inject the clock at the module's explicit local import seam; keep real function body.
    fn.body = [n for n in fn.body if not (isinstance(n, ast.Import)
               and any(a.name == "time" for a in n.names))]
    clock.localtime = lambda *args: time.localtime(args[0] if args else clock.wall)
    clock.strftime = time.strftime
    ns: dict[str, Any] = {"_t": clock, "json": json, "Any": Any, **values}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(source), "exec"), ns)
    return ns[name]


@pytest.mark.parametrize("jump", [-100_000, 100_000])
def test_gateway_cache_uses_elapsed_ttl_and_preserves_last_ok_clock(monkeypatch, tmp_path, jump):
    clock = Clock()
    calls = []
    def request(*args, **kwargs):
        calls.append(args)
        return io.BytesIO(b'{"ok":true,"model":"fixture"}')
    monkeypatch.setattr(urllib.request, "urlopen", request)
    cache = {"ts": 0, "data": None}
    fn = load_function("_qgen_heartbeat", clock, {"_QGEN_HB_CACHE": cache})
    first = fn(tmp_path)
    assert first["last_ok_at"] == time.strftime("%H:%M:%S", time.localtime(clock.wall))
    clock.wall += jump
    clock.mono += 1
    assert fn(tmp_path) is first
    assert len(calls) == 1
    clock.mono += 10
    assert fn(tmp_path) is not first
    assert len(calls) == 2


@pytest.mark.parametrize("jump", [-100_000, 100_000])
def test_throughput_ttl_and_rate_use_same_monotonic_clock(monkeypatch, jump):
    clock = Clock()
    calls = []
    pairs = [100]
    def request(url, **kwargs):
        calls.append(url)
        body = {"pairs": pairs[0]} if "/v1/stats" in url else []
        return io.BytesIO(json.dumps(body).encode())
    monkeypatch.setattr(urllib.request, "urlopen", request)
    cache = {"ts": 0, "data": None}
    fn = load_function("_embed_throughput", clock,
                       {"_EMBED_TP_CACHE": cache, "_EMBED_TP_LOCK": threading.Lock()})
    first = fn()
    clock.wall += jump
    clock.mono += 1
    assert fn() is first
    assert len(calls) == 2
    clock.mono += 10
    pairs[0] = 122
    result = fn()
    assert len(calls) == 4
    assert result["reranker"]["pairs_per_s"] == 2


def test_publisher_keeps_distill_progress_dictionary_contract(monkeypatch):
    monkeypatch.setattr(pub, "collect", lambda *_: {"published_at": 1000, "counts_source": "fixture"})
    publisher = pub.Publisher("unused.db", "unused.json")
    publisher.refresh()
    assert isinstance(publisher._snapshot, dict), "routes_read._distill_progress consumes this dict"
    assert publisher._snapshot["counts_source"] == "fixture"
