"""Legacy compatibility shell: transparent loopback proxy (spec 14, 16 phase 4/6).

After the port-8082 cutover Q Agent owns the port and must keep every legacy
route and the same-origin UI byte-compatible. Instead of duplicating the
mature monolith handlers, non-/api/v2 requests are forwarded 1:1 to the
legacy runtime (moved to a side port during cutover). Routes then migrate to
in-process core adapters one at a time, driven by usage evidence — the proxy
guarantees zero contract drift in the meantime, and rollback is trivial.

Loopback-only on both ends. Hop-by-hop headers are stripped.
"""
from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any, Callable

_HOP_HEADERS = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
                "te", "trailers", "transfer-encoding", "upgrade", "content-length", "host"}

# transport: (method, url, headers, body|None, timeout) -> (status, headers_dict, body_bytes)
def _urllib_raw(method: str, url: str, headers: dict[str, str],
                body: bytes | None, timeout: float) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k.lower(): v for k, v in (exc.headers or {}).items()}, exc.read()


class CompatProxy:
    def __init__(self, legacy_base_url: str, *,
                 transport: Callable[..., tuple[int, dict[str, str], bytes]] | None = None,
                 timeout: float = 120.0):
        self.base = legacy_base_url.rstrip("/")
        self.transport = transport or _urllib_raw
        self.timeout = float(timeout)

    def forward(self, method: str, path_with_query: str,
                headers: dict[str, str], body: bytes | None) -> tuple[int, dict[str, str], bytes]:
        fwd_headers = {k: v for k, v in headers.items()
                       if k.lower() not in _HOP_HEADERS}
        url = self.base + path_with_query
        try:
            status, resp_headers, resp_body = self.transport(
                method, url, fwd_headers, body, self.timeout)
        except Exception as exc:
            payload = json.dumps({
                "ok": False,
                "error": {"code": "LEGACY_UPSTREAM_UNREACHABLE",
                          "message": f"legacy runtime unreachable: {type(exc).__name__}",
                          "retryable": True, "details": {"upstream": self.base}},
            }, ensure_ascii=False).encode("utf-8")
            return 502, {"content-type": "application/json; charset=utf-8"}, payload
        if not isinstance(status, int):
            payload = json.dumps({
                "ok": False,
                "error": {"code": "LEGACY_UPSTREAM_BAD_STATUS",
                          "message": f"legacy runtime returned no HTTP status: {status!r}",
                          "retryable": True, "details": {"upstream": self.base}},
            }, ensure_ascii=False).encode("utf-8")
            return 502, {"content-type": "application/json; charset=utf-8"}, payload
        out_headers = {k: v for k, v in resp_headers.items()
                       if k.lower() not in _HOP_HEADERS}
        return status, out_headers, resp_body


def proxy_stats_note() -> dict[str, Any]:
    """Route-usage measurement rides on the legacy runtime's own logs
    (query_log.jsonl + log_event) — evidence for later route migration
    without instrumenting the hot monolith."""
    return {"usage_evidence": ["qsleep/ledger/query_log.jsonl", "session log_event stream"]}
