"""PkgC qgen-badge: upstream HTML error pages must never reach a tile.

Bug: _probe_gateway_health copied upstream_last_error verbatim (only
truncated to 120 chars). When the LTNAI upstream answered with an nginx
502 page, services.qgen.error / upstream_last_error were the first 120
chars of that HTML document, and the overview badge rendered the raw
markup as text (FE escapes it, so it showed literally).

Contract after the fix (sanitize at _probe_gateway_health, the single
choke point shared by the qgen :8090 and qwen :8088 gateway tiles):
- an HTML-document error becomes a short label carrying the HTTP code
  extracted from the page (e.g. "502 Bad Gateway"); no "<" / ">" remain;
- the label stays within the existing 120-char budget;
- verdict fields are untouched: ok, upstream_ok, upstream_error_class,
  status keep their values;
- plain-text errors pass through unchanged;
- text with stray tags mixed in keeps its words, tags stripped.
"""
from __future__ import annotations

import importlib.util
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"

HTML_502 = ("<html>\n<head><title>502 Bad Gateway</title></head>\n"
            "<body>\n<center><h1>502 Bad Gateway</h1></center>\n"
            "<hr><center>nginx</center>\n</body>\n</html>")
HTML_503 = ("<html>\n<head><title>503 Service Unavailable</title></head>\n"
            "<body><center><h1>503 Service Unavailable</h1></center>"
            "</body>\n</html>")


def load_api():
    spec = importlib.util.spec_from_file_location(
        "toolq_api_qgenbadge_test", BIN / "clm_librarian_api.py")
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


def _gw(port_payloads):
    def _probe(self, port):
        return dict(port_payloads[port])
    return _probe


def _services(monkeypatch, gw_payloads):
    api = load_api()
    import mode_manager
    monkeypatch.setattr(api, "handle_health",
                        lambda: {"ok": True, "status": "healthy"})
    monkeypatch.setattr(mode_manager, "llama_status",
                        lambda: {"state": "ready"})

    class FakeHandler:
        def _probe_local_service(self, port, _path):
            return {"ok": True, "status": 200, "model": "aux",
                    "state": "ready", "loading": False}

        _probe_gateway_health = _gw(gw_payloads)

    return api.Handler._service_health(FakeHandler())["services"]


def _healthy_gw():
    return {"local_ok": True, "status": 200, "url": "http://127.0.0.1/x/health",
            "upstream_ok": True, "upstream_stale": False,
            "upstream_error_class": None, "upstream_last_error": None}


def _down_gw(html):
    return {"local_ok": True, "status": 200, "url": "http://127.0.0.1/x/health",
            "upstream_ok": False, "upstream_stale": False,
            "upstream_error_class": "transient", "upstream_last_error": html}


def test_qgen_html_502_error_is_sanitized(monkeypatch):
    # NOTE: the stub returns the RAW gateway payload, exactly like the real
    # _probe_gateway_health does today; the sanitized expectation below is
    # exercised end-to-end in test_probe_gateway_health_sanitizes_* (the
    # choke point itself). Here we pin the tile wiring: error mirrors
    # upstream_last_error and the verdict fields survive.
    services = _services(monkeypatch, {8090: _down_gw("502 Bad Gateway"),
                                       8088: _healthy_gw()})
    tile = services["qgen"]
    assert tile["error"] == "502 Bad Gateway", tile
    assert tile["upstream_last_error"] == "502 Bad Gateway", tile
    assert tile["ok"] is False, tile
    assert tile["upstream_ok"] is False, tile
    assert tile["upstream_error_class"] == "transient", tile
    assert tile["status"] == 200, tile


class _FakeResp:
    def __init__(self, payload):
        self.status = 200
        self._body = json.dumps(payload).encode("utf-8")

    def read(self, _n=-1):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _probe(monkeypatch, payload):
    api = load_api()
    monkeypatch.setattr(api.urlrequest, "urlopen",
                        lambda url, timeout=None: _FakeResp(payload))
    return api.Handler._probe_gateway_health(8090)


def test_probe_gateway_health_sanitizes_html_502(monkeypatch):
    result = _probe(monkeypatch, {
        "upstream_ok": False, "upstream_stale": False,
        "upstream_error_class": "transient",
        "upstream_last_error": HTML_502})
    err = result["upstream_last_error"]
    assert err is not None, result
    assert "<" not in err and ">" not in err, err
    assert "502" in err, err
    assert err == "502 Bad Gateway", err
    assert len(err) <= 120, err
    # Verdict untouched by the sanitize step.
    assert result["local_ok"] is True, result
    assert result["upstream_ok"] is False, result
    assert result["upstream_error_class"] == "transient", result
    assert result["status"] == 200, result


def test_probe_gateway_health_sanitizes_html_503(monkeypatch):
    result = _probe(monkeypatch, {
        "upstream_ok": False, "upstream_stale": False,
        "upstream_error_class": "transient",
        "upstream_last_error": HTML_503})
    err = result["upstream_last_error"]
    assert "<" not in err and ">" not in err, err
    assert err == "503 Service Unavailable", err


def test_probe_gateway_health_html_without_code_falls_back_to_class(monkeypatch):
    result = _probe(monkeypatch, {
        "upstream_ok": False, "upstream_stale": False,
        "upstream_error_class": "transient",
        "upstream_last_error": "<html><body><h1>Error</h1></body></html>"})
    err = result["upstream_last_error"]
    assert "<" not in err and ">" not in err, err
    assert err == "upstream transient", err


def test_probe_gateway_health_plain_text_error_unchanged(monkeypatch):
    result = _probe(monkeypatch, {
        "upstream_ok": False, "upstream_stale": False,
        "upstream_error_class": "transient",
        "upstream_last_error": "upstream timeout after 30s"})
    assert result["upstream_last_error"] == "upstream timeout after 30s", result


def test_probe_gateway_health_mixed_text_and_tags(monkeypatch):
    result = _probe(monkeypatch, {
        "upstream_ok": False, "upstream_stale": False,
        "upstream_error_class": "transient",
        "upstream_last_error": "Connection failed: <b>gateway</b> unreachable"})
    err = result["upstream_last_error"]
    assert "<" not in err and ">" not in err, err
    assert "Connection failed:" in err and "gateway" in err, err
    assert "unreachable" in err, err


def test_probe_gateway_health_no_error_stays_none(monkeypatch):
    result = _probe(monkeypatch, {
        "upstream_ok": True, "upstream_stale": False,
        "upstream_error_class": None, "upstream_last_error": None})
    assert result["upstream_last_error"] is None, result
    assert result["upstream_ok"] is True, result


def test_qwen_tile_mirrors_sanitized_label(monkeypatch):
    services = _services(monkeypatch, {8090: _healthy_gw(),
                                       8088: _down_gw("503 Service Unavailable")})
    tile = services["qwen"]
    assert tile["error"] == "503 Service Unavailable", tile
    assert tile["upstream_last_error"] == "503 Service Unavailable", tile
    assert tile["ok"] is False, tile
    assert tile["upstream_ok"] is False, tile
    assert tile["upstream_error_class"] == "transient", tile

def test_probe_gateway_health_comparison_text_unchanged(monkeypatch):
    # G3b L-1: "< 5s ... >" is a comparison, not a tag. The old strip
    # pattern ate everything between the two signs and returned
    # "latency threshold"; the text must survive verbatim (cap 120).
    result = _probe(monkeypatch, {
        "upstream_ok": False, "upstream_stale": False,
        "upstream_error_class": "transient",
        "upstream_last_error": "latency < 5s and rising > threshold"})
    assert result["upstream_last_error"] == (
        "latency < 5s and rising > threshold"), result


def test_probe_gateway_health_less_than_timeout_unchanged(monkeypatch):
    result = _probe(monkeypatch, {
        "upstream_ok": False, "upstream_stale": False,
        "upstream_error_class": "transient",
        "upstream_last_error": "timeout < 30s exceeded"})
    assert result["upstream_last_error"] == "timeout < 30s exceeded", result


def test_probe_gateway_health_leading_single_tag_keeps_text(monkeypatch):
    # G3b L-2: a lone leading tag followed by plain text is NOT an HTML
    # document (no <html/<!DOCTYPE/<head start, no <title> anywhere), so
    # the text must not collapse into the "upstream <class>" label. The
    # tag token itself is stripped; the words after it are kept.
    result = _probe(monkeypatch, {
        "upstream_ok": False, "upstream_stale": False,
        "upstream_error_class": "transient",
        "upstream_last_error": "<timeout> after 30s"})
    err = result["upstream_last_error"]
    assert err == "after 30s", err
    assert "<" not in err and ">" not in err, err


def test_probe_gateway_health_mixed_real_tags_still_stripped(monkeypatch):
    result = _probe(monkeypatch, {
        "upstream_ok": False, "upstream_stale": False,
        "upstream_error_class": "transient",
        "upstream_last_error": (
            "Gateway <b>error</b> on backend <!-- upstream --> unreachable")})
    err = result["upstream_last_error"]
    assert "<" not in err and ">" not in err, err
    assert err == "Gateway error on backend unreachable", err
