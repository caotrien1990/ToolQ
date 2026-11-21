"""LTNAI provider adapter + provider service (spec 6.1, 6.3).

- OpenAI-compatible: GET <base>/models, POST <base>/chat/completions.
- Transport is injectable so every failure mode is unit-testable without a
  live provider or a real key.
- Bounded retries with exponential backoff + jitter; 429 honors Retry-After.
- All upstream text passing into errors/logs goes through redact().
- ProviderService owns the circuit breaker and the transactional
  save-provider-config flow; the submitted key stays in memory until every
  probe passes, only then is it protected and persisted.
- Background upstream probe (2026-08-08): a daemon thread polls GET /v1/models
  every 30s so /health can distinguish "local process alive" from "upstream
  provider reachable". status() reads the cached result only — no network.
"""
from __future__ import annotations

import datetime
import json
import os
import random
import socket
import threading
import time
import urllib.error
import urllib.request
from contextlib import ExitStack
from pathlib import Path
from typing import Any, Callable

from . import circuit as cb
from .config import ConfigStore, validate_base_url
from .errors import (BAD_REQUEST, CIRCUIT_OPEN, CONFIG_INVALID, PROVIDER_AUTH_FAILED,
                     PROVIDER_BAD_OUTPUT, PROVIDER_MODEL_MISSING, PROVIDER_RATE_LIMITED,
                     PROVIDER_UNAVAILABLE, QAgentError, SECRET_NOT_CONFIGURED, display_error_text, redact)
from .secret_store import SecretStore

# transport: (method, url, headers, body_bytes|None, timeout) -> (status, headers_dict, body_bytes)
Transport = Callable[[str, str, dict[str, str], bytes | None, float], tuple[int, dict[str, str], bytes]]


def _decode_error_body(raw: bytes) -> str:
    """Decode provider diagnostics to Unicode; accept legacy Latin-1 fallback."""
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode("latin-1")


# getaddrinfo error numbers that mean "the name does not exist". EAI_NONAME is the
# POSIX name; on Windows WSAHOST_NOT_FOUND / WSANO_DATA carry the same meaning.
_DNS_PERMANENT_ERRNOS = {
    getattr(socket, "EAI_NONAME", -2),
    getattr(socket, "EAI_NODATA", -5),
    11001,  # WSAHOST_NOT_FOUND (Windows getaddrinfo)
    11004,  # WSANO_DATA (Windows)
}


def _is_permanent_dns_error(exc: BaseException) -> bool:
    """True when the exception chain bottoms out in a name-not-found gaierror.

    Walks three chains: __cause__/__context__ (standard wrap), and URLError's
    `.reason` attribute (urllib does NOT use __cause__ — the wrapped gaierror
    sits on .reason). EAI_AGAIN (temporary resolver hiccup) is deliberately
    NOT matched — it follows the normal transient path with 3-strike threshold.
    """
    seen: set[int] = set()
    stack: list[BaseException] = [exc]
    while stack:
        cur = stack.pop()
        if id(cur) in seen:
            continue
        seen.add(id(cur))
        if isinstance(cur, socket.gaierror):
            errno = cur.errno if cur.errno is not None else (cur.args[0] if cur.args else None)
            if errno in _DNS_PERMANENT_ERRNOS:
                return True
        # urllib.error.URLError carries the underlying exception on `.reason`.
        reason = getattr(cur, "reason", None)
        if isinstance(reason, BaseException):
            stack.append(reason)
        if cur.__cause__ is not None:
            stack.append(cur.__cause__)
        if cur.__context__ is not None:
            stack.append(cur.__context__)
    return False


def urllib_transport(method: str, url: str, headers: dict[str, str],
                     body: bytes | None, timeout: float) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k.lower(): v for k, v in (exc.headers or {}).items()}, exc.read()


class ProviderResult:
    """Outcome of one upstream call with a stable failure classification."""

    def __init__(self, ok: bool, kind: str, status: int = 0,
                 data: Any = None, error: str = "", retry_after: float | None = None):
        self.ok = ok
        self.kind = kind          # ok|auth|rate_limited|transient|model_missing|bad_output
        self.status = status
        self.data = data
        self.error = redact(error)
        self.retry_after = retry_after

    def raise_for_kind(self) -> None:
        if self.ok:
            return
        mapping = {
            "auth": PROVIDER_AUTH_FAILED,
            "rate_limited": PROVIDER_RATE_LIMITED,
            "transient": PROVIDER_UNAVAILABLE,
            "dns": PROVIDER_UNAVAILABLE,
            "model_missing": PROVIDER_MODEL_MISSING,
            "bad_output": PROVIDER_BAD_OUTPUT,
        }
        raise QAgentError(mapping.get(self.kind, PROVIDER_UNAVAILABLE),
                          self.error or f"provider failure: {self.kind}",
                          details={"provider": "ltnai", "status": self.status})


class LTNAIClient:
    """Low-level OpenAI-compatible HTTP client. No circuit logic here."""

    def __init__(self, base_url: str, key: str, *, transport: Transport | None = None,
                 timeout: float = 180.0, max_retries: int = 3,
                 sleep: Callable[[float], None] = time.sleep):
        self.base_url = base_url.rstrip("/")
        self._key = key
        self.transport = transport or urllib_transport
        self.timeout = float(timeout)
        self.max_retries = int(max_retries)
        self._sleep = sleep

    def _headers(self) -> dict[str, str]:
        # Browser UA: Cloudflare Bot Fight 1010-blocks default Python-urllib.
        return {"Content-Type": "application/json",
                "Authorization": f"Bearer {self._key}",
                "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                               "AppleWebKit/537.36 (KHTML, like Gecko) "
                               "Chrome/128.0.0.0 Safari/537.36")}

    def _classify(self, status: int, body: bytes = b"") -> str:
        if status in (401, 403):
            # Shared proxies return 401/403 for THREE distinct upstream causes. The body
            # marker decides the class; the status alone is NOT authoritative under load.
            text = body[:400].decode("utf-8", "replace").lower()
            # (1) Throttle disguised as 401/403 -> retriable, NEVER opens the circuit.
            if any(k in text for k in ("rate limit", "ratelimit", "rate_limit", "too many",
                                       "quota", "overload", "throttl", "capacity",
                                       "server busy", "busy", "try again", "temporarily")):
                return "rate_limited"
            # (2) Genuine credential/quota/policy failure -> hard auth, opens the circuit.
            #     Only an explicit credential/quota marker is authoritative: a shared proxy
            #     under load emits 401/403 with an empty or generic body, which must NOT be
            #     treated as a dead key. Keep this list strict so real bad credentials
            #     ("bad key", "expired", "invalid token", ...) still hard-fail.
            if any(k in text for k in ("bad key", "invalid key", "invalid api key",
                                       "incorrect api key", "wrong key", "api key",
                                       "invalid token", "bad token", "expired",
                                       "revoked", "unauthorized", "authentication",
                                       "forbidden", "permission", "credential",
                                       "not allowed", "access denied", "billing",
                                       "insufficient", "policy")):
                return "auth"
            # (3) Markerless 401/403 == load-induced blip from the shared proxy. It is
            #     transient, not a dead credential: classify as rate_limited so the caller
            #     backs off and retries and the circuit stays closed. A genuinely-bad key
            #     is persistent AND carries a (2) marker, so it is still caught above.
            return "rate_limited"
        if status == 429:
            return "rate_limited"
        if status >= 500 or status == 0:
            return "transient"
        return "bad_output" if status >= 400 else "ok"

    def _request(self, method: str, path: str, payload: dict | None = None,
                 timeout: float | None = None) -> ProviderResult:
        url = self.base_url + path
        body = json.dumps(payload).encode("utf-8") if payload is not None else None
        attempts = self.max_retries + 1
        last: ProviderResult | None = None
        for attempt in range(attempts):
            try:
                status, headers, raw = self.transport(method, url, self._headers(), body,
                                                      timeout or self.timeout)
            except Exception as exc:  # network error / timeout
                kind = "dns" if _is_permanent_dns_error(exc) else "transient"
                last = ProviderResult(False, kind, 0, error=f"{type(exc).__name__}: {exc}")
                # Permanent DNS failure: no point retrying — the name will never
                # resolve until the operator fixes the base_url. Fast-return so the
                # circuit can open on the first failure (spec: DNS fast-open).
                if kind == "dns":
                    return last
                if attempt < attempts - 1:
                    self._sleep(min(8.0, 0.5 * (2 ** attempt)) + random.uniform(0, 0.25))
                continue
            kind = self._classify(status, raw)
            if kind == "ok":
                try:
                    data = json.loads(raw.decode("utf-8"))
                except (ValueError, UnicodeDecodeError) as exc:
                    return ProviderResult(False, "bad_output", status,
                                          error=f"non-JSON provider body: {exc}")
                return ProviderResult(True, "ok", status, data=data)
            err_text = redact(_decode_error_body(raw)[:400])
            if kind == "rate_limited":
                ra_header = headers.get("retry-after")
                try:
                    ra = min(30.0, float(ra_header)) if ra_header else None
                except ValueError:
                    ra = None
                last = ProviderResult(False, kind, status, error=err_text, retry_after=ra)
                if attempt < attempts - 1:
                    self._sleep(ra if ra is not None
                                else min(8.0, 0.5 * (2 ** attempt)) + random.uniform(0, 0.25))
                continue
            if kind == "transient":
                last = ProviderResult(False, kind, status, error=err_text)
                if attempt < attempts - 1:
                    self._sleep(min(8.0, 0.5 * (2 ** attempt)) + random.uniform(0, 0.25))
                continue
            if kind == "auth":
                # Load-induced 401/403 from the shared proxy behave transiently: retry
                # with backoff before surfacing an auth failure, so a single blip under
                # dispatch load does not hard-open the circuit. A genuinely-bad credential
                # still fails every attempt and then trips the breaker.
                last = ProviderResult(False, kind, status, error=err_text)
                if attempt < attempts - 1:
                    self._sleep(min(8.0, 0.5 * (2 ** attempt)) + random.uniform(0, 0.25))
                    continue
                return last
            return ProviderResult(False, kind, status, error=err_text)  # bad_output/model_missing: no retry
        return last or ProviderResult(False, "transient", 0, error="request never attempted")

    # ---- API ------------------------------------------------------------
    def list_models(self, timeout: float | None = None) -> ProviderResult:
        res = self._request("GET", "/models", None, timeout)
        if not res.ok:
            return res
        data = res.data or {}
        items = data.get("data") if isinstance(data, dict) else None
        if not isinstance(items, list):
            return ProviderResult(False, "bad_output", res.status,
                                  error="models response missing data[] list")
        ids = [str(m.get("id")) for m in items if isinstance(m, dict) and m.get("id")]
        return ProviderResult(True, "ok", res.status, data=ids)

    # Vision (2026-08-18): message content may be an OpenAI typed-content list
    # ([{"type":"text"},{"type":"image_url"}]) for multimodal turns, so the
    # value type is Any, not str. The payload is forwarded verbatim to upstream.
    def chat(self, model: str, messages: list[dict[str, Any]], *,
             max_tokens: int = 1024, temperature: float = 0.3,
             timeout: float | None = None,
             reasoning_effort: str | None = "none") -> ProviderResult:
        payload = {
            "model": model, "messages": messages,
            "max_tokens": max_tokens, "temperature": temperature,
        }
        # Default "none" keeps QNight/QSleep distill parsers stable. Ask/Query
        # pass None to omit the field (grok-4.6-build rejects reasoning_effort=none).
        if reasoning_effort is not None:
            payload["reasoning_effort"] = reasoning_effort
        res = self._request("POST", "/chat/completions", payload, timeout)
        if not res.ok:
            return res
        try:
            msg = (res.data.get("choices") or [{}])[0].get("message") or {}
            content = (msg.get("content") or "").strip()
            finish = (res.data.get("choices") or [{}])[0].get("finish_reason")
        except (AttributeError, IndexError, TypeError):
            msg, content, finish = {}, "", None
        reasoning = (msg.get("reasoning_content") or "").strip()
        if not content:
            content = reasoning
        if not content:
            return ProviderResult(False, "bad_output", res.status,
                                  error="empty completion content and reasoning")
        return ProviderResult(True, "ok", res.status,
                              data={"content": content,
                                    "reasoning_content": reasoning,
                                    "reasoning_only": bool(reasoning) and not (msg.get("content") or "").strip() and finish == "length",
                                    "finish_reason": finish,
                                    "raw_usage": res.data.get("usage")})

    def generation_probe(self, model: str, timeout: float = 30.0) -> ProviderResult:
        return self.chat(model, [{"role": "user", "content": "Reply with exactly one word: pong"}],
                         max_tokens=512, temperature=0.0, timeout=timeout,
                         reasoning_effort=None)


def _askfix_s04_enabled() -> bool:
    """S04 flag (CLM_ASKFIX_S04, default off). Same truthy set as S03:
    1/true/on/yes (case-insensitive); lazy env read."""
    raw = str(os.environ.get("CLM_ASKFIX_S04", "0") or "").strip().lower()
    return raw in ("1", "true", "on", "yes")


class ProviderService:
    """Config + secret + circuit wiring, isolated per pipeline target."""

    TARGETS = ("qnight", "qsleep")

    # Background upstream probe defaults. The probe uses GET /v1/models (NOT a
    # chat call) so it never burns completion tokens; it exists only to answer
    # "is the upstream provider reachable RIGHT NOW" for /health and the UI.
    UPSTREAM_PROBE_INTERVAL_SEC = 30.0
    UPSTREAM_PROBE_JITTER_SEC = 5.0
    UPSTREAM_PROBE_TIMEOUT_SEC = 4.0
    UPSTREAM_PROBE_STALE_SEC = 90.0

    def __init__(self, config_store: ConfigStore, secret_store: SecretStore,
                 *, transport: Transport | None = None,
                 sleep: Callable[[float], None] = time.sleep):
        self.config_store = config_store
        self.secret_store = secret_store
        self.transport = transport
        self.breaker = cb.CircuitBreaker()  # legacy/default provider
        self._breakers = {target: cb.CircuitBreaker() for target in self.TARGETS}
        self._sleep = sleep
        self._configuration_lock = threading.RLock()
        # Upstream probe cache. upstream_ok: True/False/None(unknown-at-startup).
        # Lock-guarded; status() reads the cache without performing any I/O.
        self._upstream_lock = threading.Lock()
        self._upstream_checked_mono: float | None = None
        self._upstream_state: dict[str, Any] = {
            "upstream_ok": None,
            "upstream_last_check_ts": None,
            "upstream_last_success_ts": None,
            "upstream_error_class": None,
            "upstream_last_error": None,
        }
        self._upstream_stop = threading.Event()
        self._upstream_thread: threading.Thread | None = None
        self._upstream_inflight = False  # single-flight guard

    @staticmethod
    def _target(target: str | None) -> str:
        value = (target or "").strip().lower()
        if value and value not in ProviderService.TARGETS:
            raise QAgentError(BAD_REQUEST, "target must be qnight or qsleep")
        return value

    def _stores(self, target: str | None = None):
        target = self._target(target)
        if not target:
            return self.config_store, self.secret_store
        return (ConfigStore(self.config_store.home, scope=target),
                SecretStore(self.secret_store.home, scope=target))

    def _breaker(self, target: str | None = None):
        target = self._target(target)
        return self._breakers[target] if target else self.breaker

    def _effective(self, target: str | None = None):
        """Target config/secret with one-time migration fallback to legacy global."""
        target = self._target(target)
        cfg_store, secret_store = self._stores(target)
        cfg = cfg_store.load()
        inherited_cfg = False
        if target and not cfg_store.path.exists():
            cfg = self.config_store.load()
            inherited_cfg = True
        effective_secret = secret_store
        inherited_secret = False
        if target and not secret_store.metadata()["configured"]:
            effective_secret = self.secret_store
            inherited_secret = True
        return cfg, cfg_store, secret_store, effective_secret, inherited_cfg, inherited_secret

    def _client(self, cfg: dict[str, Any] | None = None, key: str | None = None,
                *, target: str | None = None) -> LTNAIClient:
        if cfg is None:
            cfg, _cs, _ss, effective_secret, _ic, _is = self._effective(target)
        else:
            _cfg, _cs, _ss, effective_secret, _ic, _is = self._effective(target)
        if not cfg.get("base_url") or not cfg.get("model"):
            raise QAgentError(CONFIG_INVALID, "provider not configured (base_url/model missing)")
        if key is None:
            key = effective_secret.unprotect()
        configured_retries = int(cfg.get("max_retries", 2))
        return LTNAIClient(cfg["base_url"], key, transport=self.transport,
                           timeout=float(cfg.get("request_timeout_sec", 90)),
                           max_retries=max(configured_retries, 8), sleep=self._sleep)

    def _record(self, res: ProviderResult, target: str | None = None) -> None:
        breaker = self._breaker(target)
        was_open = breaker.snapshot()["state"] == cb.OPEN
        if res.ok:
            breaker.record_success()
        else:
            breaker.record_failure({
                "auth": cb.AUTH, "model_missing": cb.MODEL_MISSING,
                "rate_limited": cb.RATE_LIMITED, "bad_output": cb.BAD_OUTPUT,
                "dns": cb.DNS,
            }.get(res.kind, cb.TRANSIENT))
        snapshot = breaker.snapshot()
        if snapshot["state"] == cb.OPEN and not was_open:
            self._write_circuit_alert(target, snapshot)

    def _write_circuit_alert(self, target: str | None,
                             snapshot: dict[str, Any]) -> None:
        """Append a secret-free durable alert without masking provider errors."""
        try:
            log_dir = Path(self.config_store.home).resolve().parent / "logs"
            log_dir.mkdir(parents=True, exist_ok=True)
            record = {
                "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "event": "q_agent_circuit_open",
                "severity": "critical" if snapshot.get("reason") == cb.AUTH else "error",
                "target": self._target(target) or "default",
                "reason": snapshot.get("reason"),
                "generation_unavailable": True,
                "operator_action": ("repair provider credential, then reset/probe"
                                    if snapshot.get("reason") == cb.AUTH
                                    else "inspect provider availability, then reset/probe"),
            }
            with (log_dir / "qagent_circuit_alerts.jsonl").open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")
        except Exception:
            pass

    # ---- background upstream probe ----------------------------------------
    def _upstream_snapshot(self) -> dict[str, Any]:
        """Return the cached upstream state with the derived staleness flag.
        Read-only; performs NO I/O. Called by status() and /health."""
        with self._upstream_lock:
            snap = dict(self._upstream_state)
            checked_mono = self._upstream_checked_mono
        snap["upstream_stale"] = (
            checked_mono is None
            or (time.monotonic() - checked_mono) > self.UPSTREAM_PROBE_STALE_SEC
        )
        return snap

    def _classify_upstream_error(self, res: ProviderResult | None,
                                 exc: BaseException | None = None) -> tuple[str, str]:
        """Map a probe outcome to a sanitized (error_class, last_error) pair.

        upstream_last_error MUST be credential-free: no token, no key, no
        bearer URL. redact() strips Authorization-shape secrets; we additionally
        truncate and never echo the request URL (it can embed query secrets).
        """
        if exc is not None:
            cls = "dns" if _is_permanent_dns_error(exc) else "network"
            txt = f"{type(exc).__name__}"
            return cls, redact(txt)[:120]
        if res is None:
            return "unknown", "probe did not produce a result"
        if res.kind == "auth":
            return "auth", "401/403 from provider (credentials rejected)"
        if res.kind == "rate_limited":
            return "rate_limited", "provider throttled the probe (429 / Retry-After)"
        if res.kind == "dns":
            return "dns", "provider hostname failed to resolve (EAI_NONAME/EAI_NODATA)"
        if res.kind == "model_missing":
            return "model_missing", "configured model not in /v1/models catalog"
        if res.kind == "bad_output":
            return "bad_output", "provider returned malformed JSON"
        return "transient", display_error_text(redact(res.error or "transient upstream error"), "transient") or "transient upstream error"

    def _run_upstream_probe_once(self) -> None:
        """One probe cycle. Single-flight guarded; never raises; updates cache."""
        with self._upstream_lock:
            if self._upstream_inflight:
                return
            self._upstream_inflight = True
        try:
            cfg = self.config_store.load()
            if not (cfg.get("base_url") and cfg.get("model")):
                # Provider not configured yet — cache as unknown so /health does
                # not flash a bogus "upstream_ok: true" before first config save.
                with self._upstream_lock:
                    self._upstream_checked_mono = None
                    self._upstream_state.update({
                        "upstream_ok": None,
                        "upstream_error_class": "unconfigured",
                        "upstream_last_error": "provider not configured",
                    })
                return
            key = self.secret_store.unprotect()
            client = LTNAIClient(
                cfg["base_url"], key,
                transport=self.transport,
                timeout=self.UPSTREAM_PROBE_TIMEOUT_SEC,
                max_retries=0,  # probe = single try; circuit owns retries
                sleep=self._sleep,
            )
            try:
                res = client.list_models(timeout=self.UPSTREAM_PROBE_TIMEOUT_SEC)
            except Exception as exc:
                cls, msg = self._classify_upstream_error(None, exc=exc)
                with self._upstream_lock:
                    self._upstream_checked_mono = time.monotonic()
                    self._upstream_state.update({
                        "upstream_ok": False,
                        "upstream_last_check_ts": time.time(),
                        "upstream_error_class": cls,
                        "upstream_last_error": msg,
                    })
                return
            now = time.time()
            if res.ok:
                with self._upstream_lock:
                    self._upstream_checked_mono = time.monotonic()
                    self._upstream_state.update({
                        "upstream_ok": True,
                        "upstream_last_check_ts": now,
                        "upstream_last_success_ts": now,
                        "upstream_error_class": None,
                        "upstream_last_error": None,
                    })
            else:
                cls, msg = self._classify_upstream_error(res)
                with self._upstream_lock:
                    self._upstream_checked_mono = time.monotonic()
                    self._upstream_state.update({
                        "upstream_ok": False,
                        "upstream_last_check_ts": now,
                        "upstream_error_class": cls,
                        "upstream_last_error": msg,
                    })
        finally:
            with self._upstream_lock:
                self._upstream_inflight = False

    def _upstream_probe_loop(self) -> None:
        """Daemon loop. Runs a probe immediately, then every 30s +/- jitter
        until stop_upstream_probe() is called. Jitter avoids thundering-herd
        alignment when multiple ToolQ processes probe the same provider."""
        while not self._upstream_stop.is_set():
            try:
                self._run_upstream_probe_once()
            except Exception:
                # Probe must never crash the loop; classification is best-effort.
                pass
            wait = (self.UPSTREAM_PROBE_INTERVAL_SEC
                    + random.uniform(0.0, self.UPSTREAM_PROBE_JITTER_SEC))
            # Use Event.wait so stop is responsive (returns True on set).
            if self._upstream_stop.wait(timeout=wait):
                return

    def start_upstream_probe(self) -> None:
        """Idempotent: starts the daemon probe thread if it is not running."""
        with self._upstream_lock:
            if self._upstream_thread is not None and self._upstream_thread.is_alive():
                return
            self._upstream_stop.clear()
            self._upstream_thread = threading.Thread(
                target=self._upstream_probe_loop,
                name="q-agent-upstream-probe",
                daemon=True,
            )
            self._upstream_thread.start()

    def stop_upstream_probe(self, timeout: float = 2.0) -> None:
        """Signal the daemon thread to exit; join bounded. Daemon=True so a hung
        probe can never block interpreter shutdown."""
        thread: threading.Thread | None
        with self._upstream_lock:
            thread = self._upstream_thread
            self._upstream_stop.set()
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)
        with self._upstream_lock:
            if thread is not None and not thread.is_alive():
                self._upstream_thread = None

    def reset_circuit(self, target: str | None = None) -> dict[str, Any]:
        target = self._target(target)
        breaker = self._breaker(target)
        previous = breaker.reset()
        return {"reset": True, "target": target or "default", "previous": previous,
                "circuit": breaker.snapshot(), "next_request_reprobe": True}
    def status(self, target: str | None = None) -> dict[str, Any]:
        target = self._target(target)
        cfg, _cs, _ss, effective_secret, inherited_cfg, inherited_secret = self._effective(target)
        meta = effective_secret.metadata()
        upstream = self._upstream_snapshot()
        return {
            "provider_id": cfg.get("provider_id", "ltnai"),
            "target": target or "default",
            "base_url": cfg.get("base_url", ""),
            "model": cfg.get("model", ""),
            "configured": bool(cfg.get("base_url") and cfg.get("model") and meta["configured"]),
            "secret": meta,
            "inherited_config": inherited_cfg,
            "inherited_secret": inherited_secret,
            "circuit": self._breaker(target).snapshot(),
            # Background upstream probe (2026-08-08). upstream_ok=None means
            # unknown-at-startup; True/False reflect the last successful probe.
            # upstream_stale=True means the cache is older than 90s and should
            # not be trusted as a live signal. Cached only — status() is I/O-free.
            "upstream_ok": upstream["upstream_ok"],
            "upstream_last_check_ts": upstream["upstream_last_check_ts"],
            "upstream_last_success_ts": upstream["upstream_last_success_ts"],
            "upstream_stale": upstream["upstream_stale"],
            "upstream_error_class": upstream["upstream_error_class"],
            "upstream_last_error": upstream["upstream_last_error"],
        }

    # Vision (2026-08-18): content may be typed-content list (image parts).
    def generate(self, messages: list[dict[str, Any]], *, max_tokens: int = 1024,
                 temperature: float = 0.3, target: str | None = None,
                 requested_model: str | None = None,
                 reasoning_effort: str | None = "none") -> dict[str, Any]:
        target = self._target(target)
        breaker = self._breaker(target)
        if not breaker.allow_request():
            snap = breaker.snapshot()
            raise QAgentError(CIRCUIT_OPEN,
                              f"provider circuit is {snap['state']} ({snap['reason']})",
                              details=snap)
        cfg, _cs, _ss, _es, _ic, _is = self._effective(target)
        requested_model = (requested_model or "").strip()
        use_model = requested_model or cfg.get("model") or ""
        if requested_model and requested_model != cfg.get("model"):
            # Ask/Query may pick any catalog model on the same LTNAI key.
            # Reject only when the id is unknown (same contract as probe).
            try:
                catalog = self.list_models(target)
            except QAgentError:
                # S04 (D5): when the flag is on, a catalog-fetch failure
                # keeps its own kind (fetch error or CONFIG_INVALID) instead
                # of being masked as MODEL_MISSING. Flag off preserves the
                # legacy swallow byte-for-byte.
                if _askfix_s04_enabled():
                    raise
                catalog = []
            if requested_model not in (catalog or []):
                raise QAgentError(PROVIDER_MODEL_MISSING,
                                  f"requested model '{requested_model}' is not in live catalog "
                                  f"(configured {target or 'default'} model '{cfg.get('model', '')}')")
        floor = int(cfg.get("min_completion_tokens", 512))
        max_tokens = max(int(max_tokens), floor)
        client = self._client(cfg, target=target)
        res = client.chat(use_model, messages, max_tokens=max_tokens,
                          temperature=temperature, reasoning_effort=reasoning_effort)
        self._record(res, target)
        res.raise_for_kind()
        return {"content": res.data["content"], "model": use_model,
                "provider": "ltnai", "target": target or "default",
                "reasoning_content": res.data.get("reasoning_content") or "",
                "finish_reason": res.data.get("finish_reason"),
                "usage": res.data.get("raw_usage")}

    def probe(self, target: str | None = None, *, base_url: str | None = None,
              model: str | None = None,
              submitted_key: str | None = None) -> dict[str, Any]:
        # Candidate mode (2026-08-26): any of base_url/model/key present probes the
        # FORM values pre-save; no persistence, no circuit mutation. Stored-config
        # probes keep original breaker semantics below.
        if any(str(v or "").strip() for v in (base_url, model, submitted_key)):
            return self._probe_candidate(
                target,
                base_url=str(base_url or "").strip(),
                model=str(model or "").strip(),
                submitted_key=str(submitted_key or "").strip())
        target = self._target(target)
        breaker = self._breaker(target)
        if not breaker.try_begin_probe():
            raise QAgentError(CIRCUIT_OPEN, "another probe is already in flight")
        try:
            cfg, _cs, _ss, _es, _ic, _is = self._effective(target)
            client = self._client(cfg, target=target)
            models = client.list_models(timeout=float(cfg.get("probe_timeout_sec", 20)))
            if not models.ok:
                breaker.end_probe(False, {"auth": cb.AUTH, "dns": cb.DNS}.get(models.kind, cb.TRANSIENT))
                models.raise_for_kind()
            if cfg["model"] not in (models.data or []):
                breaker.end_probe(False, cb.MODEL_MISSING)
                raise QAgentError(PROVIDER_MODEL_MISSING,
                                  f"selected model '{cfg['model']}' not in live catalog",
                                  details={"catalog_size": len(models.data or [])})
            gen = client.generation_probe(cfg["model"], timeout=float(cfg.get("probe_timeout_sec", 20)))
            if not gen.ok:
                breaker.end_probe(False, {"auth": cb.AUTH, "dns": cb.DNS}.get(gen.kind, cb.TRANSIENT))
                gen.raise_for_kind()
            breaker.end_probe(True)
            return {"probed": True, "target": target or "default", "model": cfg["model"],
                    "catalog_size": len(models.data or [])}
        except QAgentError:
            raise
        except Exception as exc:
            breaker.end_probe(False, cb.TRANSIENT)
            raise QAgentError(PROVIDER_UNAVAILABLE, f"probe failed: {exc}") from exc

    def _probe_candidate(self, target, *, base_url, model, submitted_key) -> dict[str, Any]:
        """Probe un-persisted form values; never writes state, never moves breaker."""
        cfg, _cs, _ss, eff_secret, _ic, _is = self._effective(self._target(target))
        use_base = validate_base_url(base_url) if base_url else cfg.get("base_url", "")
        use_model = model or cfg.get("model", "")
        if not use_base:
            raise QAgentError(CONFIG_INVALID, "base_url missing: form empty and none stored")
        if submitted_key:
            use_key = submitted_key
        else:
            meta = eff_secret.metadata()
            if not meta["configured"] or not meta["decryptable"]:
                raise QAgentError(SECRET_NOT_CONFIGURED,
                                  "no usable stored key; paste one in the form")
            use_key = eff_secret.unprotect()
        client = LTNAIClient(use_base, use_key, transport=self.transport,
                             timeout=float(cfg.get("probe_timeout_sec", 20)),
                             max_retries=1, sleep=self._sleep)
        models = client.list_models(timeout=float(cfg.get("probe_timeout_sec", 20)))
        if not models.ok:
            models.raise_for_kind()
        if use_model not in (models.data or []):
            suffix = "/" + use_model.lower()
            close = [m for m in (models.data or [])
                     if isinstance(m, str) and m.lower().endswith(suffix)]
            raise QAgentError(PROVIDER_MODEL_MISSING,
                              f"selected model '{use_model}' not in live catalog",
                              details={"catalog_size": len(models.data or []),
                                       "suffix_matches": close[:5]})
        gen = client.generation_probe(use_model, timeout=float(cfg.get("probe_timeout_sec", 20)))
        if not gen.ok:
            gen.raise_for_kind()
        return {"probed": True, "candidate": True,
                "target": self._target(target) or "default",
                "model": use_model, "base_url": use_base,
                "catalog_size": len(models.data or [])}

    def list_models(self, target: str | None = None) -> list[str]:
        target = self._target(target)
        cfg, _cs, _ss, effective_secret, _ic, _is = self._effective(target)
        if not cfg.get("base_url"):
            raise QAgentError(CONFIG_INVALID, "provider not configured (base_url missing)")
        key = effective_secret.unprotect()
        client = LTNAIClient(cfg["base_url"], key, transport=self.transport,
                             timeout=float(cfg.get("probe_timeout_sec", 20)),
                             max_retries=int(cfg.get("max_retries", 2)), sleep=self._sleep)
        res = client.list_models(timeout=float(cfg.get("probe_timeout_sec", 20)))
        self._record(res, target)
        res.raise_for_kind()
        return list(res.data or [])

    def save_config_transactional(self, *, base_url: str, model: str,
                                  submitted_key: str | None,
                                  target: str | None = None) -> dict[str, Any]:
        target = self._target(target)
        base_url = validate_base_url(base_url)
        model = (model or "").strip()
        if not model:
            raise QAgentError(CONFIG_INVALID, "model selection is required")
        if submitted_key is not None and not submitted_key.strip():
            raise QAgentError(BAD_REQUEST, "submitted key is empty")
        _cfg, cfg_store, secret_store, effective_secret, _ic, _is = self._effective(target)
        if submitted_key is None:
            meta = effective_secret.metadata()
            if not meta["configured"] or not meta["decryptable"]:
                raise QAgentError(SECRET_NOT_CONFIGURED,
                                  "no usable stored key; submit one with the config")
            key = effective_secret.unprotect()
        else:
            key = submitted_key.strip()
        runtime_cfg = self.config_store.load()
        trial = LTNAIClient(base_url, key, transport=self.transport,
                            timeout=float(runtime_cfg.get("probe_timeout_sec", 20)),
                            max_retries=1, sleep=self._sleep)
        models = trial.list_models()
        if not models.ok:
            models.raise_for_kind()
        if model not in (models.data or []):
            raise QAgentError(PROVIDER_MODEL_MISSING,
                              f"selected model '{model}' not in live catalog",
                              details={"catalog_size": len(models.data or [])})
        gen = trial.generation_probe(model)
        if not gen.ok:
            gen.raise_for_kind()
        # Serialize provider writes with DELETE, including qnight's default mirror.
        # Every file this PUT writes returns to its entry bytes if a later write raises,
        # so a new key never outlives a config that still names the old host. Store
        # locks follow DELETE's order: config before secret.
        stores = [cfg_store, secret_store]
        if target == 'qnight':
            stores += [self.config_store, self.secret_store]
        with self._configuration_lock:
            with ExitStack() as rollback:
                for store in stores:
                    rollback.enter_context(store.transaction())
                secret_store.protect(key)
                new_cfg = cfg_store.save({"base_url": base_url, "model": model})
                # Only qnight owns the gateway/default slot.
                synced_default = False
                default_state_version = None
                if target == 'qnight':
                    self.secret_store.protect(key)
                    default_cfg = self.config_store.save({'base_url': base_url, 'model': model})
                    synced_default = True
                    default_state_version = default_cfg['state_version']
            # A breaker moves only once every file it vouches for is committed.
            self._breaker(target).record_success()
            if synced_default:
                self.breaker.record_success()
            return {'saved': True, 'target': target or 'default', 'model': model,
                    'base_url': base_url, 'state_version': new_cfg['state_version'],
                    'secret': secret_store.metadata(), 'synced_default': synced_default,
                    'default_state_version': default_state_version}

    def delete_config_transactional(self) -> dict[str, Any]:
        """Clear the default provider, restoring encrypted secrets if save fails."""
        # Hold ConfigStore's mutation lock through rollback as well as save.
        with self._configuration_lock, self.config_store._lock:
            with self.secret_store.deletion() as deleted:
                cfg = self.config_store.save({"base_url": "", "model": ""})
            return {"deleted_secret": deleted, "state_version_after": cfg["state_version"]}
