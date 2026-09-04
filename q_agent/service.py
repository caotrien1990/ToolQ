"""Q Agent service: preflight, readiness, status snapshot (spec 5.3, 13.1).

A failed generation preflight does not prevent read-only startup: the service
starts degraded, exposes diagnostics/status, and pauses generation work.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import urllib.request
from typing import Any, Callable
from http.server import ThreadingHTTPServer

from pathlib import Path

from . import __version__, API_VERSION
from .answer import AnswerService
from .config import ConfigStore
from .errors import QAgentError
from .fallback import FallbackController
from .guard import OperationGuard
from .jobs import JobStore, QUEUED, RUNNING, RETRY_WAIT
from .provider import ProviderService
from .retrieval import HTTPLegacyRetrieval
from .secret_store import SecretStore

BGE_URL_DEFAULT = "http://127.0.0.1:8089"
BGE_EXPECTED_DIM = 1024


def _str_or(value: Any, default: str) -> str:
    """Config is operator-editable JSON: only a non-empty str is usable as a URL."""
    return value if isinstance(value, str) and value else default


def default_bge_probe(base_url: str = BGE_URL_DEFAULT, timeout: float = 5.0) -> dict[str, Any]:
    """Real readiness: an actual embedding with exactly 1024 dims (spec 11).
    Port ownership or /health alone is insufficient."""
    try:
        req = urllib.request.Request(
            base_url.rstrip("/") + "/embedding",
            data=json.dumps({"input": "q-agent readiness probe"}).encode("utf-8"),
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        return {"ready": False, "dimension": None, "error": f"{type(exc).__name__}: {exc}"}
    vec = None
    if isinstance(data, list) and data and isinstance(data[0], dict):
        vec = data[0].get("embedding")
    elif isinstance(data, dict):
        vec = data.get("embedding") or ((data.get("data") or [{}])[0].get("embedding")
                                        if isinstance(data.get("data"), list) else None)
    if isinstance(vec, list) and vec and isinstance(vec[0], list):
        vec = vec[0]  # llama.cpp pooled shape [[...]]
    dim = len(vec) if isinstance(vec, list) else None
    return {"ready": dim == BGE_EXPECTED_DIM, "dimension": dim,
            "error": None if dim == BGE_EXPECTED_DIM else f"unexpected dimension {dim}"}


class QAgentService:
    def __init__(self, home: str, *, provider_service: ProviderService | None = None,
                 bge_probe: Callable[[], dict[str, Any]] | None = None,
                 retrieval: HTTPLegacyRetrieval | None = None,
                 fallback: FallbackController | None = None):
        self.home = home
        self.config_store = ConfigStore(home)
        self.secret_store = SecretStore(home)
        self.provider = provider_service or ProviderService(self.config_store, self.secret_store)
        self.jobs = JobStore(home)
        self.guard = OperationGuard()
        cfg = self.config_store.load()
        self.bge_probe = bge_probe or (lambda: default_bge_probe(
            _str_or(cfg.get("bge_url"), BGE_URL_DEFAULT)))
        self.retrieval = retrieval or HTTPLegacyRetrieval(
            _str_or(cfg.get("legacy_api_url"), "http://127.0.0.1:8082"))
        # Fallback controller only when running inside a real ToolQ tree
        # (qsleep/ ledger present); bare test homes get none by default.
        if fallback is None:
            root = Path(home).resolve().parent
            if (root / "qsleep").is_dir():
                fallback = FallbackController(root)
        self.fallback: FallbackController | None = fallback
        self.answer_service = AnswerService(self.provider, self.retrieval,
                                            fallback=self.fallback)
        # Compat shell (phase 4/6): off by default on staging; the cutover
        # runbook flips compat_proxy_enabled when q_agent takes over 8082.
        self.compat: Any = None
        if cfg.get("compat_proxy_enabled"):
            from .compat import CompatProxy
            self.compat = CompatProxy(_str_or(cfg.get("legacy_api_url"), "http://127.0.0.1:8082"))
        self._lock = threading.RLock()
        self.pipeline_paused = True   # phase 1: resident pipeline not yet enabled
        self.generation_paused = False
        self.preflight_report: dict[str, Any] = {}
        self.gateway_server: ThreadingHTTPServer | None = None    # cloud-mode OpenAI gateway (owns 8088)
        self.gen_gateway_server: ThreadingHTTPServer | None = None  # always-on generation gateway (8090)

    # ---- preflight (spec 5.3) -------------------------------------------
    def preflight(self) -> dict[str, Any]:
        steps: dict[str, Any] = {}
        secret_meta = self.secret_store.metadata()
        steps["secret_decryptable"] = {
            "ok": bool(secret_meta["configured"] and secret_meta["decryptable"]),
            "detail": secret_meta,
        }
        cfg = self.config_store.load()
        steps["provider_config"] = {
            "ok": bool(cfg.get("base_url") and cfg.get("model")),
            "detail": {"base_url": cfg.get("base_url", ""), "model": cfg.get("model", "")},
        }
        try:
            backlog = self.jobs.backlog()
            steps["database"] = {"ok": True, "detail": {"backlog": backlog}}
        except (QAgentError, sqlite3.Error) as exc:
            steps["database"] = {"ok": False, "detail": str(exc)}
        bge = self.bge_probe()
        steps["bge"] = {"ok": bool(bge.get("ready")), "detail": bge}
        recovered = self.jobs.recover_expired_leases()
        steps["lease_recovery"] = {"ok": True, "detail": {"recovered_jobs": recovered}}

        generation_ready = (steps["secret_decryptable"]["ok"]
                            and steps["provider_config"]["ok"])
        self.generation_paused = not generation_ready
        readiness = "ready" if (generation_ready and steps["database"]["ok"]
                                and steps["bge"]["ok"]) else "degraded"
        report = {
            "readiness": readiness,
            "generation_paused": self.generation_paused,
            "steps": steps,
        }
        with self._lock:
            self.preflight_report = report
        return report

    # ---- status (spec 13.1) ----------------------------------------------
    def allowed_actions(self) -> dict[str, bool]:
        prov = self.provider.status()
        circuit_closed = prov["circuit"]["state"] == "closed"
        fb_state = self.fallback.status().get("state") if self.fallback else None
        return {
            "query": True,  # retrieval works even degraded; generation may 503
            "provider_probe": bool(prov["base_url"] and prov["model"]),
            "provider_config": True,
            "pipeline_pause": not self.pipeline_paused,
            "pipeline_resume": self.pipeline_paused,
            "jobs_cancel": True,
            "actions_dry_run": True,
            "actions_execute": True,
            "fallback_enable": fb_state == "off",
            "fallback_disable": fb_state in ("ready", "starting", "draining"),
            "generation": bool(prov["configured"]) and circuit_closed
                          and not self.generation_paused,
        }

    def status(self) -> dict[str, Any]:
        prov = self.provider.status()
        circuit_open = prov.get("circuit", {}).get("state") == "open"
        backlog = self.jobs.backlog()
        running = [j["id"] for j in self.jobs.list(status=RUNNING, limit=5)]
        bge = self.bge_probe()
        return {
            "api_version": API_VERSION,
            "core_version": __version__,
            "readiness": ("degraded" if circuit_open else
                          self.preflight_report.get("readiness", "unknown")),
            "degraded": circuit_open,
            "generation_unavailable": circuit_open or self.generation_paused,
            "state_version": self.config_store.state_version(),
            "provider": prov,
            "pipeline": {
                "paused": self.pipeline_paused,
                "generation_paused": self.generation_paused,
                "current_jobs": running,
                "backlog": backlog,
                "queued": backlog.get(QUEUED, 0),
                "retry_wait": backlog.get(RETRY_WAIT, 0),
            },
            "bge": {"expected_dimension": BGE_EXPECTED_DIM, **bge},
            "gateway": {"running": self.gateway_server is not None,
                        "port": (self.gateway_server.server_address[1]
                                 if self.gateway_server is not None else None)},
            "gen_gateway": {"running": self.gen_gateway_server is not None,
                            "port": (self.gen_gateway_server.server_address[1]
                                     if self.gen_gateway_server is not None else None)},
            "fallback": (self.fallback.status() if self.fallback
                         else {"state": "unavailable"}),
            "database": {"ok": True, "path": str(self.jobs.db_path)},
            "allowed_actions": self.allowed_actions(),
        }
