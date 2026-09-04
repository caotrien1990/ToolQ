"""API v2 HTTP layer on a loopback staging port (spec 13).

Thin by design: parse, authenticate local access, call services, serialize
envelopes. No provider/job/lifecycle logic lives here (spec 4.1).
"""
from __future__ import annotations

import json
import re
import threading
import uuid
from urllib.parse import parse_qs, urlsplit
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .errors import (BAD_REQUEST, NOT_FOUND, NOT_IMPLEMENTED,
                     QAgentError, error_envelope, ok_envelope, redact)
from .service import QAgentService

MAX_BODY_BYTES = 1_000_000
_JOB_ID_RE = re.compile(r"^/api/v2/jobs/([0-9a-f]{32})(/cancel)?$")


def _swallow(fn):
    """Background operation wrapper: outcomes land in durable state files,
    never in a dead thread's traceback."""
    try:
        fn()
    except Exception:
        pass

# Actions executable through the guard in phase 1. Real dangerous actions
# (repair/purge/migration) arrive with the pipeline phases.
_KNOWN_ACTIONS = {"noop"}


class QAgentAPIHandler(BaseHTTPRequestHandler):
    server_version = "QAgentAPI/0.1"
    service: QAgentService | None = None  # injected by build_server

    # ---- plumbing ---------------------------------------------------------
    def _deny_non_loopback(self) -> bool:
        host = self.client_address[0]
        if host not in ("127.0.0.1", "::1"):
            self._send_json(403, {"ok": False, "error": {
                "code": "FORBIDDEN", "message": "loopback only", "retryable": False,
                "details": {}}, "request_id": "", "state_version": 0})
            return True
        return False

    def _read_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > MAX_BODY_BYTES:
            raise QAgentError(BAD_REQUEST, "request body too large")
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise QAgentError(BAD_REQUEST, "body must be JSON object") from exc
        if not isinstance(data, dict):
            raise QAgentError(BAD_REQUEST, "body must be JSON object")
        return data

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:  # redacted, quiet server log
        return

    def _proxy(self, method: str) -> None:
        """Compat shell: forward a legacy route verbatim (spec 14)."""
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length > 0 else None
        svc = self.service
        if svc is None or svc.compat is None:
            raise QAgentError("INTERNAL", "compat proxy not injected")
        status, headers, payload = svc.compat.forward(
            method, self.path, dict(self.headers.items()), body)
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _dispatch(self, method: str) -> None:
        if self._deny_non_loopback():
            return
        if self.service is None:
            self._send_json(503, {"ok": False, "error": {
                "code": "SERVICE_UNAVAILABLE",
                "message": "service not injected", "retryable": True,
                "details": {}}, "request_id": "", "state_version": 0})
            return
        if not self.path.startswith("/api/v2") \
                and getattr(self.service, "compat", None) is not None:
            try:
                return self._proxy(method)
            except Exception:
                return  # client went away mid-proxy; nothing to salvage
        request_id = uuid.uuid4().hex[:16]
        svc = self.service
        try:
            state_version = svc.config_store.state_version()
        except QAgentError:
            state_version = 0
        try:
            body = self._read_body() if method in ("POST", "PUT", "DELETE") else {}
            parsed = urlsplit(self.path)
            query = parse_qs(parsed.query)
            if "target" in query and "target" not in body:
                body["target"] = query["target"][0]
            status, payload = self._route(method, parsed.path, body)
            self._send_json(status, ok_envelope(payload, request_id,
                                                svc.config_store.state_version()))
        except QAgentError as err:
            self._send_json(err.http_status, error_envelope(err, request_id, state_version))
        except Exception as exc:  # never leak internals unredacted
            err = QAgentError("INTERNAL", f"{type(exc).__name__}: {redact(str(exc))}")
            self._send_json(500, error_envelope(err, request_id, state_version))

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")

    def do_PUT(self):
        self._dispatch("PUT")

    def do_DELETE(self):
        self._dispatch("DELETE")

    # ---- routes (spec 13) --------------------------------------------------
    def _route(self, method: str, path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        svc = self.service
        if svc is None:
            raise QAgentError("INTERNAL", "service not injected")
        if method == "GET" and path == "/api/v2/status":
            return 200, svc.status()

        if path == "/api/v2/provider/config":
            if method == "GET":
                return 200, {"provider": svc.provider.status(body.get("target"))}
            if method == "PUT":
                saved = svc.provider.save_config_transactional(
                    base_url=body.get("base_url", ""),
                    model=body.get("model", ""),
                    submitted_key=body.get("key"),
                    target=body.get("target"))
                svc.preflight()  # config change re-evaluates readiness
                return 200, {"provider": saved}
            if method == "DELETE":
                deleted = svc.secret_store.delete()
                cfg = svc.config_store.save({"base_url": "", "model": ""})
                svc.preflight()
                return 200, {"deleted_secret": deleted,
                             "state_version_after": cfg["state_version"]}

        if method == "GET" and path == "/api/v2/provider/models":
            return 200, {"models": svc.provider.list_models(body.get("target"))}

        if method == "POST" and path == "/api/v2/provider/probe":
            result = svc.provider.probe(
                body.get("target"),
                base_url=body.get("base_url"),
                model=body.get("model"),
                submitted_key=body.get("key"))
            svc.preflight()
            return 200, result

        if method == "POST" and path == "/api/v2/circuit/reset":
            # _dispatch already rejects non-loopback clients; POST is required.
            return 200, svc.provider.reset_circuit(body.get("target"))
        if method == "POST" and path == "/api/v2/query":
            question = str(body.get("question") or body.get("q") or "")
            try:
                top_k = max(1, min(int(body.get("top_k", 8)), 10))
            except (TypeError, ValueError):
                top_k = 8
            zones = body.get("zones") if isinstance(body.get("zones"), list) else None
            return 200, svc.answer_service.answer(question, top_k=top_k, zones=zones)

        if method == "GET" and path == "/api/v2/jobs":
            return 200, {"jobs": svc.jobs.list(status=None, limit=100),
                         "backlog": svc.jobs.backlog()}

        m = _JOB_ID_RE.match(path)
        if m:
            job_id, cancel = m.group(1), m.group(2)
            if method == "GET" and not cancel:
                return 200, {"job": svc.jobs.get(job_id)}
            if method == "POST" and cancel:
                job = svc.jobs.transition(
                    job_id, "cancelled",
                    expected_state_version=body.get("expected_state_version"),
                    attempt_note=f"cancel via api (idempotency_key="
                                 f"{body.get('idempotency_key', '')})",
                    terminal_reason="cancelled_by_operator")
                return 200, {"job": job}

        if method == "POST" and path in ("/api/v2/pipeline/pause", "/api/v2/pipeline/resume"):
            pause = path.endswith("/pause")
            svc.pipeline_paused = pause
            return 200, {"pipeline": {"paused": svc.pipeline_paused}}

        if method == "GET" and path == "/api/v2/diagnostics":
            return 200, {
                "scope": "q_agent",
                "preflight": svc.preflight_report or svc.preflight(),
                "provider": svc.provider.status(),
                "backlog": svc.jobs.backlog(),
            }

        if method == "POST" and path == "/api/v2/actions/dry-run":
            action = str(body.get("action", ""))
            if action not in _KNOWN_ACTIONS:
                raise QAgentError(NOT_IMPLEMENTED,
                                  f"action '{action}' not available in phase 1",
                                  details={"known": sorted(_KNOWN_ACTIONS)})
            plan = svc.guard.dry_run(
                action=action,
                scope=body.get("scope") or {},
                expected_state_version=svc.config_store.state_version(),
                impact={"description": "no-op scaffolding action", "rows_affected": 0})
            return 200, plan

        if method == "POST" and path == "/api/v2/actions/execute":
            action = str(body.get("action", ""))
            plan = body.get("plan") or {}
            svc.guard.validate_and_consume(
                token=str(body.get("confirmation_token", "")),
                action=action, plan=plan,
                current_state_version=svc.config_store.state_version())
            if action == "noop":
                return 200, {"executed": "noop"}
            raise QAgentError(NOT_IMPLEMENTED, f"action '{action}' has no executor yet")

        if method == "POST" and path == "/api/v2/gateway/start":
            from pathlib import Path as _Path
            from .gateway import (DEFAULT_GATEWAY_PORT, build_gateway,
                                  serve_gateway_in_thread, write_mode)
            if svc.gateway_server is not None:
                return 200, {"gateway": {"running": True, "already_running": True,
                                         "port": svc.gateway_server.server_address[1]}}
            try:
                # explicit port wins even when 0 (ephemeral — used by tests);
                # only an ABSENT field falls back to config/default 8088
                port = int(body["port"]) if "port" in body else int(
                    svc.config_store.load().get("gateway_port", DEFAULT_GATEWAY_PORT))
            except (TypeError, ValueError):
                port = DEFAULT_GATEWAY_PORT
            prov = svc.provider.status()
            if not prov.get("configured"):
                raise QAgentError("SECRET_NOT_CONFIGURED",
                                  "configure provider (base_url + key + model) "
                                  "before switching to cloud mode")
            try:
                server = build_gateway(svc.provider, port=port)
            except OSError as exc:
                raise QAgentError(
                    "STATE_CONFLICT",
                    f"port {port} busy - local Qwen (llama-server) is likely still "
                    f"running; stop it first (mode switch does this): {exc}",
                    http_status=409) from exc
            svc.gateway_server = server
            serve_gateway_in_thread(server)
            bound_port = server.server_address[1]
            root = _Path(svc.home).resolve().parent
            if (root / "qsleep").is_dir():
                write_mode(root, "cloud", gateway_port=bound_port)
            return 200, {"gateway": {"running": True, "port": bound_port,
                                     "mode_marker": "cloud"}}

        if method == "POST" and path == "/api/v2/gateway/stop":
            from pathlib import Path as _Path
            from .gateway import write_mode
            server = svc.gateway_server
            if server is not None:
                server.shutdown()
                server.server_close()
                svc.gateway_server = None
            root = _Path(svc.home).resolve().parent
            if (root / "qsleep").is_dir():
                write_mode(root, "local")
            return 200, {"gateway": {"running": False, "mode_marker": "local",
                                     "hint": "bật lại Qwen local qua ops mode (mid/full) "
                                             "nếu muốn chạy local"}}

        if method == "GET" and path == "/api/v2/fallback/status":
            fb = svc.fallback.status() if svc.fallback else {"state": "unavailable"}
            return 200, {"fallback": fb, "allowed": svc.allowed_actions()}

        if method == "POST" and path == "/api/v2/fallback/enable":
            if svc.fallback is None:
                raise QAgentError(NOT_IMPLEMENTED, "no fallback controller on this host")
            if not bool(body.get("confirm")):
                raise QAgentError(BAD_REQUEST,
                                  "fallback enable requires explicit operator "
                                  "confirmation (confirm=true)")
            state = svc.fallback.status().get("state")
            if state in ("ready", "starting"):
                raise QAgentError("STATE_CONFLICT", f"fallback already {state}",
                                  http_status=409)
            # model startup is long: 202 + poll /api/v2/fallback/status (spec 13.2);
            # a failed enable lands back in state=off with a note.
            op_id = uuid.uuid4().hex[:12]
            threading.Thread(
                target=lambda fb=svc.fallback: _swallow(lambda: fb.enable(confirm=True)),
                daemon=True, name=f"fallback-enable-{op_id}").start()
            return 202, {"operation": "fallback_enable", "operation_id": op_id,
                         "poll": "/api/v2/fallback/status"}

        if method == "POST" and path == "/api/v2/fallback/disable":
            if svc.fallback is None:
                raise QAgentError(NOT_IMPLEMENTED, "no fallback controller on this host")
            op_id = uuid.uuid4().hex[:12]
            threading.Thread(
                target=lambda fb=svc.fallback: _swallow(lambda: fb.disable()),
                daemon=True, name=f"fallback-disable-{op_id}").start()
            return 202, {"operation": "fallback_disable", "operation_id": op_id,
                         "poll": "/api/v2/fallback/status"}

        raise QAgentError(NOT_FOUND, f"no route {method} {path}")


def build_server(service: QAgentService, port: int = 0,
                 host: str = "127.0.0.1") -> ThreadingHTTPServer:
    handler = type("BoundQAgentAPIHandler", (QAgentAPIHandler,), {"service": service})
    return ThreadingHTTPServer((host, port), handler)


def serve_forever_in_thread(server: ThreadingHTTPServer) -> threading.Thread:
    thread = threading.Thread(target=server.serve_forever, daemon=True,
                              name="q-agent-api-v2")
    thread.start()
    return thread
