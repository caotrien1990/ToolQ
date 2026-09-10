# pyright: reportAttributeAccessIssue=false, reportArgumentType=false, reportIncompatibleMethodOverride=false, reportAssignmentType=false
# Justification: GatewayHandler late-binds `provider: ProviderService = None` (injected by
# build_gateway at runtime), which pyright flags as None-not-assignable; log_message
# intentionally overrides BaseHTTPRequestHandler's signature. All pre-existing before the
# 2026-08-07 import-hygiene edit; other files remain fully type-checked.
"""OpenAI-compatible local gateway (2026-07-17, Anh's drop-in contract).

The cloud provider must behave EXACTLY like local Qwen did for every
consumer: callers keep POSTing plain OpenAI chat payloads to a loopback
endpoint and Q routes the prompt itself. This gateway is that endpoint —
a pure prompt→completion passthrough:

    POST /v1/chat/completions   -> LTNAI via ProviderService (circuit-gated)
    GET  /v1/models             -> the one configured model
    GET  /health                -> gateway + provider snapshot

No job ledger, no rewriting of prompts: whatever QNight/ask/rerank/verify
sent to llama-server is forwarded as-is, so behaviour matches local mode in
every phase. Streaming is answered non-streamed (existing ToolQ callers all
read the full JSON body).

Loopback only. The API key never appears in any response or log line.
"""
from __future__ import annotations

import json
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from .errors import QAgentError, redact
from .provider import ProviderService

MAX_BODY_BYTES = 32 * 1024 * 1024
GEN_BACKEND_FILE = "qgen_backend.json"        # under <root>/qsleep/ledger/
# QNight/Ask default = FREE laguna-s-2.1-free. deepseek-v4-pro is reserved for QSleep audit
# (direct CLI in loop_orchestrator) - not the gateway default.
COMMANDCODE_MODEL = "laguna-s-2.1-free"
COMMANDCODE_FALLBACK_MODEL = ""               # no paid auto-fallback on gateway
# Substrings that mean "primary model unusable — try the free fallback".
_QUOTA_SIGNS = ("quota", "rate limit", "rate-limit", "429", "exceeded",
                "insufficient", "limit reached", "out of credit", "payment",
                "too many requests", "unauthorized", "403")


def gen_backend_path(root) -> "Path":
    from pathlib import Path
    return Path(root) / "qsleep" / "ledger" / GEN_BACKEND_FILE


def read_gen_backend(root) -> str:
    """'api' (LTNAI direct, default) or 'cli' (commandcode CLI worker)."""
    try:
        data = json.loads(gen_backend_path(root).read_text(encoding="utf-8"))
        if isinstance(data, dict) and data.get("backend") in ("api", "cli"):
            return data["backend"]
    except (OSError, ValueError):
        pass
    return "api"


def read_gen_cli_model(root) -> str:
    """Optional 'model' override for the cli backend. Default = laguna-s-2.1-free
    (QNight/Ask). deepseek-v4-pro is only used by QSleep audit phase."""
    try:
        data = json.loads(gen_backend_path(root).read_text(encoding="utf-8"))
        m = data.get("model") if isinstance(data, dict) else None
        if isinstance(m, str) and m.strip():
            return m.strip()
    except (OSError, ValueError):
        pass
    return COMMANDCODE_MODEL


def write_gen_backend(root, backend: str, model: str = "") -> dict:
    data = {"backend": "cli" if backend == "cli" else "api",
            "updated_at": time.strftime("%Y-%m-%dT%H:%M:%S")}
    model = (model or "").strip()
    if model:
        data["model"] = model
    p = gen_backend_path(root)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    tmp.replace(p)
    return data


def _commandcode_entry():
    """Resolve the node entrypoint for command-code, bypassing the .cmd shim
    (cmd.exe truncates a multi-line -p argument at the first newline)."""
    import os
    import shutil
    appdata = os.environ.get("APPDATA", "")
    entry = os.path.join(appdata, "npm", "node_modules", "command-code",
                         "dist", "index.mjs") if appdata else ""
    node = shutil.which("node") or "node"
    if entry and os.path.exists(entry):
        return node, entry, None
    return None, None, (shutil.which("commandcode") or "commandcode")


def _run_commandcode_once(messages, model: str, max_turns: int,
                          timeout: float) -> tuple[str, str, int]:
    import subprocess
    prompt = "\n\n".join(f"{m.get('role', 'user')}: {m.get('content', '')}"
                         for m in messages if m.get("content"))
    node, entry, shim = _commandcode_entry()
    flags = ["-m", model, "--trust", "--auto-accept", "--yolo",
             "--skip-onboarding", "--max-turns", str(max_turns)]
    if node and entry:
        argv = [node, entry, "-p", prompt] + flags
    else:
        argv = [shim, "-p", prompt.replace("\n", "  |  ")] + flags
    proc = subprocess.run(argv, capture_output=True, text=True,
                          encoding="utf-8", errors="replace", timeout=timeout)
    return (proc.stdout or "").strip(), (proc.stderr or ""), proc.returncode


def _looks_quota_exhausted(out: str, err: str, rc: int) -> bool:
    if rc != 0 and not out:
        return True
    blob = (err + " " + out).lower()
    return any(sign in blob for sign in _QUOTA_SIGNS)


def commandcode_generate(messages, *, model: str = COMMANDCODE_MODEL,
                         fallback_model: str = COMMANDCODE_FALLBACK_MODEL,
                         max_turns: int = 2, timeout: float = 200.0) -> str:
    """One completion via the commandcode CLI worker (LTNAI-authed).

    Primary defaults to FREE laguna-s-2.1-free. Paid fallback is off by default so
    QNight/Ask never silently burn deepseek quota; QSleep audit calls deepseek
    directly via loop_orchestrator, not this gateway path."""
    out, err, rc = _run_commandcode_once(messages, model, max_turns, timeout)
    if out and not _looks_quota_exhausted(out, err, rc):
        return out
    if fallback_model and fallback_model != model:
        fb_out, fb_err, fb_rc = _run_commandcode_once(
            messages, fallback_model, max_turns, timeout)
        if fb_out:
            return fb_out
        if not out:
            raise QAgentError(
                "PROVIDER_UNAVAILABLE",
                f"commandcode primary+fallback failed: {redact(err or fb_err, 200)}")
    if out:
        return out
    raise QAgentError("PROVIDER_UNAVAILABLE",
                      f"commandcode CLI failed: {redact(err, 200)}")
# Drop-in contract: in cloud mode the gateway owns the SAME port local Qwen
# used, so every existing consumer (QNight distill, ask, rerank, verify)
# keeps its URL untouched. Local and cloud are mutually exclusive on 8088;
# the mode switch stops one owner before starting the other.
DEFAULT_GATEWAY_PORT = 8088
MODE_FILE = "qbackend_mode.json"          # under <root>/qsleep/ledger/


def mode_path(root) -> "Path":
    from pathlib import Path
    return Path(root) / "qsleep" / "ledger" / MODE_FILE


def read_mode(root) -> dict[str, Any]:
    try:
        data = json.loads(mode_path(root).read_text(encoding="utf-8"))
        if isinstance(data, dict) and data.get("mode") in ("cloud", "local"):
            return data
    except (OSError, ValueError):
        pass
    return {"mode": "local"}


def write_mode(root, mode: str, **extra: Any) -> dict[str, Any]:
    data = {"mode": "cloud" if mode == "cloud" else "local",
            "updated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "owner": "q_agent_gateway", **extra}
    p = mode_path(root)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    tmp.replace(p)
    return data


class GatewayHandler(BaseHTTPRequestHandler):
    server_version = "QAgentGateway/0.1"
    provider: ProviderService = None  # injected by build_gateway
    root = None                       # ToolQ root for the gen-backend marker
    allow_cli = False                 # only the gen gateway (8090) serves cli

    def log_message(self, fmt, *args):
        pass

    def _deny_non_loopback(self) -> bool:
        if self.client_address[0] not in ("127.0.0.1", "::1"):
            self._send(403, {"error": {"message": "loopback only", "type": "forbidden"}})
            return True
        return False

    def _send(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # ---- OpenAI error shape (what llama.cpp/openai clients expect) --------
    def _send_openai_error(self, status: int, message: str, code: str) -> None:
        self._send(status, {"error": {"message": redact(message), "type": code.lower(),
                                      "code": code}})

    def do_GET(self):
        if self._deny_non_loopback():
            return
        path = self.path.split("?", 1)[0]
        if path == "/v1/models":
            cfg = self.provider.config_store.load()
            model = cfg.get("model") or "unconfigured"
            self._send(200, {"object": "list",
                             "data": [{"id": model, "object": "model",
                                       "owned_by": "ltnai-via-q-agent"}]})
            return
        if path == "/health":
            st = self.provider.status()
            circuit_open = st.get("circuit", {}).get("state") == "open"
            # Upstream probe (2026-08-08): "api up" must mean the provider is
            # reachable, not just the local process alive. upstream_ok=None is
            # unknown-at-startup: do NOT degrade on it (the probe thread may
            # still be on its first cycle).
            upstream_ok = st.get("upstream_ok")
            upstream_stale = bool(st.get("upstream_stale"))
            upstream_down = (upstream_ok is False)
            degraded = circuit_open or upstream_down
            self._send(200, {"ok": not degraded,
                             "service": "q-agent-gateway",
                             "readiness": "degraded" if degraded else "ready",
                             "degraded": degraded,
                             "generation_unavailable": degraded,
                             "mode": "cloud-passthrough",
                             "model": st.get("model", ""),
                             "configured": st.get("configured", False),
                             "circuit": st.get("circuit", {}),
                             "upstream_ok": upstream_ok,
                             "upstream_stale": upstream_stale,
                             "upstream_last_check_ts": st.get("upstream_last_check_ts"),
                             "upstream_last_success_ts": st.get("upstream_last_success_ts"),
                             "upstream_error_class": st.get("upstream_error_class"),
                             "upstream_last_error": st.get("upstream_last_error")})
            return
        self._send_openai_error(404, f"no route {path}", "NOT_FOUND")

    def do_POST(self):
        if self._deny_non_loopback():
            return
        path = self.path.split("?", 1)[0]
        if path not in ("/v1/chat/completions", "/chat/completions"):
            self._send_openai_error(404, f"no route {path}", "NOT_FOUND")
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0 or length > MAX_BODY_BYTES:
                self._send_openai_error(400, "missing or oversized body", "BAD_REQUEST")
                return
            try:
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                self._send_openai_error(400, "body must be JSON", "BAD_REQUEST")
                return
            messages = payload.get("messages")
            if not isinstance(messages, list) or not messages:
                self._send_openai_error(400, "messages[] is required", "BAD_REQUEST")
                return
            clean_messages = []
            for m in messages:
                if not isinstance(m, dict):
                    continue
                # Vision (2026-08-18): OpenAI typed content is a list of parts
                # ([{"type":"text"...},{"type":"image_url"...}]). Preserve the list
                # so image parts survive to llama-server; only coerce to str when
                # content is a scalar (the text-only path, unchanged).
                _c = m.get("content")
                _content = _c if isinstance(_c, list) else str(_c or "")
                clean_messages.append({"role": str(m.get("role") or "user"),
                                       "content": _content})
            try:
                max_tokens = int(payload.get("max_tokens") or 1600)
            except (TypeError, ValueError):
                max_tokens = 1600
            try:
                temperature = float(payload.get("temperature", 0.3))
            except (TypeError, ValueError):
                temperature = 0.3

            started = time.time()
            hdr_backend = (self.headers.get("X-QGen-Backend") or "").strip().lower()
            hdr_model = (self.headers.get("X-QGen-Model") or "").strip()
            hdr_target = (self.headers.get("X-QGen-Target") or "").strip().lower()
            hdr_reason = (self.headers.get("X-QGen-Reasoning") or "").strip().lower()
            if self.allow_cli and hdr_backend in ("api", "cli"):
                backend = hdr_backend
            elif self.allow_cli and self.root:
                backend = read_gen_backend(self.root)
            else:
                backend = "api"
            if backend == "cli":
                primary = hdr_model or (read_gen_cli_model(self.root) if self.root
                                        else COMMANDCODE_MODEL)
                content = commandcode_generate(clean_messages, model=primary,
                                               timeout=240.0)
                model_id = "commandcode/" + primary
                _reason = ""
                _finish = "stop"
                _usage = {"prompt_tokens": None, "completion_tokens": None,
                          "total_tokens": None}
            else:
                # Ask/Query set X-QGen-Reasoning=1 ? omit reasoning_effort.
                # QNight/QSleep (no header) keep default "none".
                _re = None if hdr_reason in ("1", "true", "on") else "none"
                gen = self.provider.generate(
                    clean_messages, max_tokens=max(1, min(max_tokens, 8192)),
                    temperature=temperature, target=hdr_target or None,
                    requested_model=hdr_model or None,
                    reasoning_effort=_re)
                content = gen["content"]
                model_id = gen.get("model", "")
                _reason = gen.get("reasoning_content") or ""
                _finish = gen.get("finish_reason") or "stop"
                _usage = gen.get("usage") or {"prompt_tokens": None,
                                             "completion_tokens": None,
                                             "total_tokens": None}
            _msg = {"role": "assistant", "content": content}
            if _reason:
                _msg["reasoning_content"] = _reason
            self._send(200, {
                "id": "qgw-" + uuid.uuid4().hex[:24],
                "object": "chat.completion",
                "created": int(started),
                "model": model_id,
                "choices": [{
                    "index": 0,
                    "message": _msg,
                    "finish_reason": _finish,
                }],
                "usage": _usage,
                "provider": "ltnai-via-q-agent",
            })
        except QAgentError as exc:
            status = {  # map to what OpenAI-style clients survive gracefully
                "CIRCUIT_OPEN": 503,
                "PROVIDER_RATE_LIMITED": 429,
                "PROVIDER_AUTH_FAILED": 401,
                "PROVIDER_MODEL_MISSING": 503,
                "SECRET_NOT_CONFIGURED": 503,
                "CONFIG_INVALID": 503,
            }.get(exc.code, 502)
            self._send_openai_error(status, exc.message, exc.code)
        except Exception as exc:
            self._send_openai_error(500, f"{type(exc).__name__}: {exc}", "INTERNAL")


def build_gateway(provider: ProviderService, port: int = DEFAULT_GATEWAY_PORT,
                  host: str = "127.0.0.1", *, root=None,
                  allow_cli: bool = False) -> ThreadingHTTPServer:
    handler = type("BoundGatewayHandler", (GatewayHandler,),
                   {"provider": provider, "root": root, "allow_cli": allow_cli})
    return ThreadingHTTPServer((host, port), handler)


def serve_gateway_in_thread(server: ThreadingHTTPServer) -> threading.Thread:
    thread = threading.Thread(target=server.serve_forever, daemon=True,
                              name="q-agent-gateway")
    thread.start()
    return thread
