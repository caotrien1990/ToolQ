# -*- coding: utf-8 -*-
"""Single fail-closed decision point for local-vs-cloud backend selection.

CONTRACT (Anh, 2026-08-27): the LTNAI cloud may serve ONLY the interactive
read endpoints -- ``ask``, ``pre_search``, ``query``. Every pipeline phase
(distill, embed, adjudicate, dedup, metadata, rerank, backfill, qnight,
qsleep, ...) MUST stay on the local Qwen at :8088. There is no silent
fallback: a pipeline context that resolves to cloud raises
``CloudNotAllowedForPipeline`` (error_name CLOUD_NOT_ALLOWED_FOR_PIPELINE).

Why this module exists at all: before it, the contract held by STATE, not by
CODE. All three ledger JSONs happened to say ``"backend": "local"`` and
``qbackend_cloud.flag`` happened not to exist. Editing one JSON file was
enough to push the whole pipeline to cloud -- no flag, no env, no code change.

The seven verified flip mechanisms this module must absorb:
  V1 cloud flag file ``qbackend_cloud.flag``   bin/mode_manager.py:_cloud_only (:434)
  V2 POST mode=cloud                           bin/clm_lib/routes_write.py:1946
  V3 env QBACKEND=cloud                        bin/clm_qwen_rerank.py:31
  V4 hardcoded X-QGen-Backend header           bin/clm_llm_backfill.py:218
  V5 ledger persist (most dangerous)           qsleep/ledger/{qnight,qsleep,qgen}_backend.json
                                               -> routes_write.py:_read_pipeline_config (:2006)
                                               -> routes_write.py:_qnight_spawn_env (:2052)
  V6 qsleep/bin/ sets its own headers          clm_qtask_dedup.py:61, clm_qtask_metadata.py:74,
                                               clm_qtask_rerank.py:147, clm_qnight_resident.py:314,
                                               idle_watcher.py:119-132
  V7 env URL override (default-only today)     QSLEEP_MODEL_URL / QNIGHT_MODEL_URL / QGEN_MODEL_URL
                                               clm_qnight_common.py:13, clm_assist_rerank.py:44,
                                               clm_wedge_watchdog.py:13, routes_read.py:2769

Consumers under ``qsleep/bin/`` reach this module through the thin path-shim
``qsleep/bin/_qbackend_shim.py``. That shim only does sys.path insertion and
re-export -- duplicating the policy into a second file is forbidden, because
two copies mean two policies and the "one decision point" guarantee is lost.
"""

import ipaddress
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

CLOUD_ALLOWED_CONTEXTS = frozenset({"ask", "pre_search", "query"})

LOCAL_QWEN_URL = "http://127.0.0.1:8088/v1/chat/completions"
GEN_GATEWAY_URL = "http://127.0.0.1:8090/v1/chat/completions"

CLOUD_FLAG_NAME = "qbackend_cloud.flag"
CLOUD_BACKENDS = ("api", "cli")
LOCAL_BACKEND = "local"

LEDGER_FILES = {
    "qnight": "qnight_backend.json",
    "qsleep": "qsleep_backend.json",
    "qgen": "qgen_backend.json",
}

URL_ENV_NAMES = ("QSLEEP_MODEL_URL", "QNIGHT_MODEL_URL", "QGEN_MODEL_URL")
BACKEND_ENV_NAMES = ("QBACKEND", "QNIGHT_BACKEND", "QSLEEP_BACKEND", "QGEN_BACKEND")

ERROR_NAME = "CLOUD_NOT_ALLOWED_FOR_PIPELINE"

_DEFAULT_HOME = r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ"


class CloudNotAllowedForPipeline(RuntimeError):
    """Raised when a non-allowlisted context resolves to a cloud backend."""

    error_name = ERROR_NAME

    def __init__(self, call_context, signals, target=""):
        self.call_context = str(call_context or "")
        self.signals = list(signals or [])
        self.target = str(target or "")
        RuntimeError.__init__(self, "%s: call_context=%r target=%r cloud_signals=%s allowed=%s" % (
            ERROR_NAME, self.call_context, self.target,
            ",".join(self.signals) or "none", ",".join(sorted(CLOUD_ALLOWED_CONTEXTS))))

    def as_dict(self):
        return {
            "error_name": ERROR_NAME,
            "call_context": self.call_context,
            "target": self.target,
            "cloud_signals": list(self.signals),
            "allowed_contexts": sorted(CLOUD_ALLOWED_CONTEXTS),
            "local_url": LOCAL_QWEN_URL,
        }


class BackendConflictError(RuntimeError):
    error_name = "BACKEND_CONFLICT"

    def __init__(self, context, signals, target):
        self.call_context = context
        self.signals = list(signals)
        self.target = target
        super().__init__("Local backend conflicts with: " + ", ".join(self.signals))

    def as_dict(self):
        return {"error_name": self.error_name, "call_context": self.call_context,
                "target": self.target, "backend_override": "local", "cloud_signals": self.signals}


def backend_error_packet(exc):
    def clearing_step(signal):
        kind, _, source = signal.partition(":")
        name = source.partition("=")[0]
        if kind == "V1":
            return f"Tắt cờ {name} trong cấu hình vận hành."
        if kind == "V5":
            return f"Đặt backend trong {name} về local."
        if kind == "V3" or (kind == "V7" and name != "url_override"):
            return f"Gỡ hoặc chỉnh {name} trong môi trường của tiến trình."
        if kind == "V7":
            return "Bỏ URL chỉ định hoặc dùng địa chỉ của model local."
        if kind == "V2/V3/V4":
            return (f"Bỏ {source} trong yêu cầu; kiểm tra mode cloud, "
                    "QBACKEND và header X-QGen-Backend tại bên gọi.")
        if signal == "resolved_cloud":
            return "resolved_cloud: kiểm tra nguồn backend và URL có hiệu lực, rồi chọn local."
        return f"Kiểm tra tín hiệu backend chưa nhận diện: {signal}."
    return {"ok": False, "result": "error", **exc.as_dict(), "error": str(exc),
            "hint": " ".join(clearing_step(sig) for sig in exc.signals)}


def home(env=None):
    env = os.environ if env is None else env
    return Path(env.get("CLAUDE_MEM_HOME") or _DEFAULT_HOME)


def ledger_dir(home_dir=None, env=None):
    base = Path(home_dir) if home_dir else home(env)
    return base / "qsleep" / "ledger"


def is_cloud_context(call_context):
    return str(call_context or "").strip().lower() in CLOUD_ALLOWED_CONTEXTS


def normalize_backend(value):
    """Map every spelling seen in the tree onto local/api/cli, or "" if unknown."""
    v = str(value or "").strip().lower()
    if not v:
        return ""
    if v in ("local", "qwen", "offline"):
        return LOCAL_BACKEND
    if v in ("api", "cloud", "ltnai"):
        return "api"
    if v in ("cli", "commandcode", "command_code"):
        return "cli"
    return v


def cloud_flag_raised(ledger=None, env=None):
    """V1: qbackend_cloud.flag."""
    d = Path(ledger) if ledger else ledger_dir(env=env)
    try:
        return (d / CLOUD_FLAG_NAME).exists()
    except OSError:
        return False


def read_ledger_backend(target, ledger=None, env=None):
    """V5: the persisted per-target backend. Returns (backend, model)."""
    name = LEDGER_FILES.get(str(target or "").strip().lower())
    if not name:
        return "", ""
    d = Path(ledger) if ledger else ledger_dir(env=env)
    try:
        raw = (d / name).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return "", ""
    try:
        data = json.loads(raw)
    except ValueError:
        return "", ""
    if not isinstance(data, dict):
        return "", ""
    return normalize_backend(data.get("backend")), str(data.get("model") or "")


def url_is_cloud(url):
    """Non-loopback, gateway and ambiguous targets cannot claim a local route.

    This classifies a destination, not the backend's model identity. A loopback
    gateway may still forward remotely; precision apply needs separate provenance.
    """
    u = str(url or "")
    if not u:
        return False
    if any(ord(c) <= 32 or ord(c) == 127 for c in u) or "\\" in u:
        return True
    try:
        parts = urlsplit(u)
        if (parts.scheme not in ("http", "https") or not parts.hostname
                or parts.username is not None or parts.password is not None
                or parts.fragment or parts.port == 8090 or parts.port == 0):
            return True
        if parts.hostname.lower() == "localhost":
            return False
        return not ipaddress.ip_address(parts.hostname).is_loopback
    except ValueError:
        return True


def resolve_backend(call_context, target="qnight", backend_override="", url_override="",
                    model_override="", env=None, ledger=None):
    """The one decision point. Fail-closed.

    ``call_context`` is mandatory and is the endpoint name or the pipeline phase
    name. Cloud is permitted only for CLOUD_ALLOWED_CONTEXTS; anything else that
    resolves to cloud raises CloudNotAllowedForPipeline instead of quietly
    falling back to local, so a misrouted pipeline is loud, not silent.
    """
    if not str(call_context or "").strip():
        raise ValueError("resolve_backend requires an explicit call_context")
    env = os.environ if env is None else env
    tgt = str(target or "qnight").strip().lower()

    signals = []

    if cloud_flag_raised(ledger=ledger, env=env):
        signals.append("V1:%s" % CLOUD_FLAG_NAME)

    ov = normalize_backend(backend_override)
    if ov in CLOUD_BACKENDS:
        signals.append("V2/V3/V4:backend_override=%s" % ov)

    env_be = ""
    for name in BACKEND_ENV_NAMES:
        cand = normalize_backend(env.get(name))
        if cand:
            if not env_be:
                env_be = cand
            if cand in CLOUD_BACKENDS:
                signals.append("V3:%s=%s" % (name, cand))

    ledger_be, ledger_model = read_ledger_backend(tgt, ledger=ledger, env=env)
    if ledger_be in CLOUD_BACKENDS:
        signals.append("V5:%s=%s" % (LEDGER_FILES.get(tgt, "?"), ledger_be))

    url_ov = str(url_override or "")
    if url_is_cloud(url_ov):
        signals.append("V7:url_override")
    env_url = ""
    for name in URL_ENV_NAMES:
        cand = str(env.get(name) or "")
        if cand:
            if not env_url:
                env_url = cand
            if url_is_cloud(cand):
                signals.append("V7:%s" % name)

    backend = ov or env_be or ledger_be
    if not backend:
        backend = "api" if cloud_flag_raised(ledger=ledger, env=env) else LOCAL_BACKEND

    cloud = bool(signals) or backend in CLOUD_BACKENDS

    if cloud and not is_cloud_context(call_context):
        raise CloudNotAllowedForPipeline(call_context, signals, tgt)

    if signals and ov == LOCAL_BACKEND:
        raise BackendConflictError(call_context, signals, tgt)

    if not cloud:
        backend = LOCAL_BACKEND

    model = str(model_override or "") or ledger_model
    if cloud:
        url = url_ov or (env_url if url_is_cloud(env_url) else "") or GEN_GATEWAY_URL
        headers = {
            "X-QGen-Backend": backend if backend in CLOUD_BACKENDS else "api",
            "X-QGen-Target": tgt,
        }
        if model:
            headers["X-QGen-Model"] = model
        if backend == "api":
            headers["X-QGen-Reasoning"] = "1"
    else:
        url = LOCAL_QWEN_URL
        headers = {}

    return {
        "backend": backend,
        "url": url,
        "cloud": cloud,
        "call_context": str(call_context).strip().lower(),
        "target": tgt,
        "model": model,
        "headers": headers,
        "cloud_signals": list(signals),
    }


def resolve_url(call_context, target="qnight", **kw):
    return resolve_backend(call_context, target=target, **kw)["url"]


def require_local(call_context, target="qnight", **kw):
    """Assert the resolved route is local; raise CLOUD_NOT_ALLOWED_FOR_PIPELINE otherwise."""
    decision = resolve_backend(call_context, target=target, **kw)
    if decision["cloud"]:
        raise CloudNotAllowedForPipeline(call_context, decision["cloud_signals"] or ["resolved_cloud"], target)
    return decision
