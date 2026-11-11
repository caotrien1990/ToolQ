"""PkgC-a (residual (a) of Q-5): _service_health must not swallow the
text status that handle_health declares.

Bug: the api tile was built as
    {"ok": bool(api_health.get("ok")),
     "status": 200 if api_health.get("ok") else 503}
so when handle_health returned ok=True with status="degraded"
(semantic not ready, or retrieval degraded - routes_read.handle_health),
the tile showed a full ok and the FE header counted it as one full ok
in "{ok}/6 dau kiem tra suc khoe" (the FE counts tiles by `ok` only).

Contract after the fix:
- tile["ok"] is False whenever handle_health declares "degraded";
- tile["status"] keeps the TEXT status from handle_health
  ("healthy" / "degraded" / "unavailable");
- tile["http_status"] keeps the numeric code the tile used to carry
  in "status" (200 when the api process itself answers, else 503);
- tile["degraded"] is True exactly in the degraded case;
- healthy stays a full ok; unavailable stays not-ok;
- a handle_health payload without a text status (legacy mocks) falls
  back from `ok`: True -> "healthy", False -> "unavailable";
- the set of 6 tiles and the key->tile mapping do not change.
"""
from __future__ import annotations

import importlib.util
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def load_api():
    spec = importlib.util.spec_from_file_location(
        "toolq_api_pkgc_a_test", BIN / "clm_librarian_api.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(spec.name, None)
    return module


class FakeHandler:
    """Stand-in for Handler: every non-api probe reports healthy."""

    def _probe_local_service(self, port, _path):
        return {"ok": True, "status": 200, "model": "aux",
                "state": "ready", "loading": False}

    def _probe_gateway_health(self, _port):
        return {"local_ok": True, "status": 200, "upstream_ok": True}


def _services(monkeypatch, health_payload):
    api = load_api()
    import mode_manager
    monkeypatch.setattr(api, "handle_health", lambda: dict(health_payload))
    monkeypatch.setattr(mode_manager, "llama_status",
                        lambda: {"state": "ready"})
    return api.Handler._service_health(FakeHandler())["services"]


def _fe_ok_count(services):
    # The FE header formula (refreshServices): ok = tiles with .ok truthy.
    return sum(1 for tile in services.values() if tile and tile.get("ok"))


def test_api_tile_degraded_is_not_full_ok(monkeypatch):
    services = _services(monkeypatch, {
        "ok": True, "status": "degraded",
        "semantic_ready": False, "last_semantic_error": "snapshot_cold",
    })
    tile = services["api"]
    assert tile["ok"] is False, tile
    assert tile["status"] == "degraded", tile
    assert tile.get("degraded") is True, tile
    # The api process itself still answers: numeric code is preserved.
    assert tile.get("http_status") == 200, tile
    # Set of 6 tiles unchanged; FE ok-count must drop to 5/6.
    assert set(services) == {
        "api", "qwen", "bge", "bge_8094", "qgen", "reranker"}, services.keys()
    assert _fe_ok_count(services) == 5, services


def test_api_tile_degraded_via_retrieval_also_not_full_ok(monkeypatch):
    services = _services(monkeypatch, {
        "ok": True, "status": "degraded", "semantic_ready": True,
        "retrieval": {"status": "degraded"},
    })
    tile = services["api"]
    assert tile["ok"] is False, tile
    assert tile["status"] == "degraded", tile


def test_api_tile_healthy_stays_full_ok(monkeypatch):
    services = _services(monkeypatch, {"ok": True, "status": "healthy"})
    tile = services["api"]
    assert tile["ok"] is True, tile
    assert tile["status"] == "healthy", tile
    assert tile.get("degraded") is False, tile
    assert tile.get("http_status") == 200, tile
    assert _fe_ok_count(services) == 6, services


def test_api_tile_unavailable_stays_not_ok(monkeypatch):
    services = _services(monkeypatch, {"ok": False, "status": "unavailable"})
    tile = services["api"]
    assert tile["ok"] is False, tile
    assert tile["status"] == "unavailable", tile
    assert tile.get("degraded") is False, tile
    assert tile.get("http_status") == 503, tile
    assert _fe_ok_count(services) == 5, services


def test_api_tile_missing_text_status_falls_back_from_ok(monkeypatch):
    # Legacy shape used by older mocks: {"ok": True} with no status text.
    services = _services(monkeypatch, {"ok": True})
    tile = services["api"]
    assert tile["ok"] is True, tile
    assert tile["status"] == "healthy", tile
    assert tile.get("http_status") == 200, tile

    services = _services(monkeypatch, {"ok": False})
    tile = services["api"]
    assert tile["ok"] is False, tile
    assert tile["status"] == "unavailable", tile
    assert tile.get("http_status") == 503, tile
