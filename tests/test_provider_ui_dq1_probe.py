import email.message
import importlib.util
import io
import json
import pathlib
import sys
from typing import Any
import urllib.error
import urllib.parse

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def load_api():
    spec = importlib.util.spec_from_file_location("toolq_api_dq1_test", BIN / "clm_librarian_api.py")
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


class Response:
    def __init__(self, status: int, body: bytes):
        self.status = status
        self._body = body

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self, _limit: int = -1):
        return self._body


def raise_http(status: int, body: bytes):
    def _raise(*_args, **_kwargs):
        raise urllib.error.HTTPError(
            "http://127.0.0.1:8088/v1/models",
            status,
            "probe",
            email.message.Message(),
            io.BytesIO(body),
        )

    return _raise


def make_fake_urlopen(table: dict[tuple, Any], record: Any = None):
    def fake(url, timeout=None, **_kwargs):
        parsed = urllib.parse.urlparse(url)
        key = (parsed.port, parsed.path)
        if record is not None:
            record.append(url)
        if key not in table:
            raise AssertionError(f"unexpected probe request: {url}")
        behavior = table[key]
        if behavior == "healthy":
            if key[1] == "/v1/models":
                model_id = "qwen" if key[0] == 8088 else "aux"
                return Response(200, json.dumps({"data": [{"id": model_id}]}).encode())
            return Response(200, json.dumps({"upstream_ok": True}).encode())
        if isinstance(behavior, dict):
            return Response(200, json.dumps(behavior).encode())
        if callable(behavior):
            exc = behavior()
            if isinstance(exc, BaseException):
                raise exc
            raise AssertionError(f"expected an exception from probe behavior for {key}: {exc!r}")
        if isinstance(behavior, tuple) and behavior[0] == "http_error":
            raise_http(behavior[1], behavior[2])()
        if isinstance(behavior, tuple) and behavior[0] == "raw":
            return Response(behavior[1], behavior[2])
        raise AssertionError(f"unknown behavior for {key}: {behavior!r}")

    return fake


def build_tile(monkeypatch, v1_8088: Any = "healthy", health_8088: Any = "healthy", health_8090: Any = "healthy", owner: Any = "ready", aux: Any = "healthy", record: Any = None):
    api = load_api()
    import mode_manager

    table = {
        (8088, "/v1/models"): v1_8088,
        (8088, "/health"): health_8088,
        (8090, "/health"): health_8090,
        (8089, "/v1/models"): aux,
        (8094, "/v1/models"): aux,
        (8093, "/v1/models"): aux,
    }
    if owner == "ready":
        owner_status = {"state": "ready"}
    elif owner == "loading-confirmed":
        owner_status = {
            "state": "loading",
            "pid": 123,
            "generation": "123:boot-a",
            "process_name": "llama-server.exe",
            "model_expected": "expected.gguf",
            "model_observed": "",
            "reason": "LOADING_MODEL",
        }
    else:
        owner_status = owner
    monkeypatch.setattr(api, "handle_health", lambda: {"ok": True})
    monkeypatch.setattr(mode_manager, "llama_status", lambda: dict(owner_status))
    monkeypatch.setattr(api.urlrequest, "urlopen", make_fake_urlopen(table, record))
    response = api.Handler._service_health(api.Handler.__new__(api.Handler))
    services = response["services"]
    n = len(record) if record is not None else 0
    qwen_gw = api.Handler._probe_gateway_health(8088)
    if record is not None:
        del record[n:]
    return services, qwen_gw


def test_dq1_missing_field_yields_presence_false_and_local_only_via_flag(monkeypatch):
    services, qwen_gw = build_tile(monkeypatch, health_8088={})
    tile = services["qwen"]
    gw = qwen_gw
    assert gw["upstream_present"] is False
    assert gw["upstream_ok"] is None
    assert tile["local_only"] is True
    assert tile["upstream_ok"] is None
    assert tile["ok"] is True
    assert tile["state"] == "ready"


def test_dq1_null_field_keeps_unknown_face_without_local_only(monkeypatch):
    # Render half (ui_provider_control.test.cjs L287): null -> the "chưa rõ" face; this test asserts the tile only.
    services, qwen_gw = build_tile(monkeypatch, health_8088={"upstream_ok": None})
    tile = services["qwen"]
    gw = qwen_gw
    assert gw["upstream_present"] is True
    assert tile["local_only"] is False
    assert tile["upstream_ok"] is None
    assert tile["ok"] is True
    assert tile["state"] == "ready"


def test_dq1_false_flips_tile_but_keeps_state_and_sets_error(monkeypatch):
    services, qwen_gw = build_tile(monkeypatch, health_8088={"upstream_ok": False}, health_8090={"upstream_ok": False})
    tile = services["qwen"]
    gw = qwen_gw
    assert tile["ok"] is False
    assert tile["error"] == "upstream down"
    assert tile["state"] == "ready"
    assert tile["upstream_ok"] is False
    assert services["qgen"]["ok"] is False


@pytest.mark.parametrize(
    "behavior,expected_state,expected_reason",
    [
        (lambda: urllib.error.URLError("connection refused"), "down", "CONNECTION_ERROR"),
        (lambda: ValueError("synthetic"), "unknown", "PROBE_ERROR"),
        (("raw", 200, b"not-json"), "unknown", "INVALID_JSON"),
    ],
)
def test_dq1_local_probe_death_modes_yield_down_or_unknown_without_gateway_probe(monkeypatch, behavior, expected_state, expected_reason):
    record = []
    services, qwen_gw = build_tile(monkeypatch, v1_8088=behavior, record=record)
    tile = services["qwen"]
    gw = qwen_gw
    assert tile["state"] == expected_state
    assert tile["reason"] == expected_reason
    assert tile["ok"] is False
    assert not any(u == "http://127.0.0.1:8088/health" for u in record)
    assert "local_only" not in tile
    assert "upstream_ok" not in tile


def test_dq1_owner_loading_confirmed_keeps_loading_tile(monkeypatch):
    services, qwen_gw = build_tile(
        monkeypatch,
        v1_8088=("http_error", 503, b'{"error":{"message":"Loading model"}}'),
        owner="loading-confirmed",
    )
    tile = services["qwen"]
    gw = qwen_gw
    assert tile["loading"] is True
    assert tile["state"] == "loading"
    assert tile["reason"] == "LOADING_MODEL"
    assert tile["pid"] == 123
    assert tile["generation"] == "123:boot-a"


@pytest.mark.parametrize(
    "owner,expected_state",
    [
        ({}, "unknown"),
        ({"state": "unknown"}, "unknown"),
        ({"state": "down"}, "down"),
    ],
)
def test_dq1_owner_unverified_downgrades_loading_to_unknown(monkeypatch, owner, expected_state):
    services, qwen_gw = build_tile(
        monkeypatch,
        v1_8088=("http_error", 503, b'{"error":{"message":"Loading model"}}'),
        owner=owner,
    )
    tile = services["qwen"]
    gw = qwen_gw
    assert tile["state"] == expected_state
    assert tile["loading"] is False
    assert tile["ok"] is False
    assert tile["reason"] == "LOADING_OWNER_UNVERIFIED"
    assert tile["error"] == "loading owner could not be verified"


def test_dq1_owner_gate_blocks_local_only_when_owner_not_ready(monkeypatch):
    services, qwen_gw = build_tile(monkeypatch, health_8088={}, owner={"state": "unknown"})
    tile = services["qwen"]
    gw = qwen_gw
    assert tile["ok"] is True
    assert tile["state"] == "ready"
    assert tile["local_only"] is False
    assert tile["upstream_ok"] is None


@pytest.mark.parametrize(
    "behavior",
    [
        lambda: OSError("synthetic"),
        ("raw", 200, b"invalid"),
    ],
)
def test_dq1_gateway_exception_dict_has_no_upstream_keys(monkeypatch, behavior):
    api = load_api()
    table = {
        (8088, "/v1/models"): "healthy",
        (8088, "/health"): behavior,
        (8090, "/health"): "healthy",
        (8089, "/v1/models"): "healthy",
        (8094, "/v1/models"): "healthy",
        (8093, "/v1/models"): "healthy",
    }
    monkeypatch.setattr(api.urlrequest, "urlopen", make_fake_urlopen(table))
    gw = api.Handler._probe_gateway_health(8088)
    assert set(gw.keys()) == {"local_ok", "url", "error"}
    assert "upstream_present" not in gw
    assert "upstream_ok" not in gw


def test_dq1_ok_true_implies_ready_across_probe_matrix(monkeypatch):
    # QGEN EXCLUDED: the :3281-3290 tile carries no "state" key (K9 trigger 2).
    tiles = []
    for payload in ({}, {"upstream_ok": None}, {"upstream_ok": False}, {"upstream_ok": True}):
        for owner in ("ready", {"state": "unknown"}):
            services, qwen_gw = build_tile(monkeypatch, health_8088=payload, owner=owner)
            tile = services["qwen"]
            gw = qwen_gw
            tiles.append(tile)
    for behavior in (
        lambda: urllib.error.URLError("connection refused"),
        lambda: ValueError("synthetic"),
        ("raw", 200, b"not-json"),
    ):
        services, qwen_gw = build_tile(monkeypatch, v1_8088=behavior)
        tile = services["qwen"]
        gw = qwen_gw
        tiles.append(tile)
    services, qwen_gw = build_tile(
        monkeypatch,
        v1_8088=("http_error", 503, b'{"error":{"message":"Loading model"}}'),
        owner="loading-confirmed",
    )
    tile = services["qwen"]
    gw = qwen_gw
    tiles.append(tile)
    services, qwen_gw = build_tile(
        monkeypatch,
        v1_8088=("http_error", 503, b'{"error":{"message":"Loading model"}}'),
        owner={},
    )
    tile = services["qwen"]
    gw = qwen_gw
    tiles.append(tile)
    assert len(tiles) == 13
    for tile in tiles:
        if tile["ok"] is True:
            assert tile["state"] == "ready"


def test_dq1_service_health_keeps_legacy_tile_keys(monkeypatch):
    services, qwen_gw = build_tile(monkeypatch)
    tile = services["qwen"]
    gw = qwen_gw
    # qwen baseline (:3142-3151, 8 keys incl. body_preview at :3150).
    assert {"ok", "status", "model", "url", "state", "loading", "reason", "body_preview"} <= tile.keys()
    # qgen baseline (:3281-3290).
    assert {"ok", "status", "url", "model", "upstream_ok", "upstream_stale", "upstream_error_class", "upstream_last_error"} <= services["qgen"].keys()
    # api baseline (:3307-3313).
    assert {"ok", "status", "http_status", "state", "degraded"} <= services["api"].keys()
    # bge/bge_8094/reranker: raw healthy-probe dicts (:3317-3318 + :3320); 8-key set as qwen.
    probe_keys = {"ok", "status", "model", "url", "state", "loading", "reason", "body_preview"}
    for name in ("bge", "bge_8094", "reranker"):
        assert probe_keys <= services[name].keys()


@pytest.mark.parametrize(
    "behavior,is_parsed_non_2xx",
    [
        (lambda: urllib.error.URLError("connection refused"), False),
        (("raw", 404, b'{"upstream_ok": true}'), True),
    ],
)
def test_dq1_gateway_failure_yields_ok_tile_without_upstream_keys(monkeypatch, behavior, is_parsed_non_2xx):
    services, qwen_gw = build_tile(monkeypatch, health_8088=behavior)
    tile = services["qwen"]
    gw = qwen_gw
    assert tile["ok"] is True
    assert tile["state"] == "ready"
    assert "upstream_ok" not in tile
    assert "local_only" not in tile
    assert "upstream_present" not in tile
    if is_parsed_non_2xx:
        assert gw["local_ok"] is False
        assert gw["upstream_present"] is True
        assert gw["upstream_ok"] is True
