"""LTNAI provider adapter + provider service (spec 6.1, 6.3).

- OpenAI-compatible: GET <base>/models, POST <base>/chat/completions.
- Transport is injectable so every failure mode is unit-testable without a
  live provider or a real key.
- Bounded retries with exponential backoff + jitter; 429 honors Retry-After.
- All upstream text passing into errors/logs goes through redact().
- ProviderService owns the circuit breaker and the transactional
  save-provider-config flow; the submitted key stays in memory until every
  probe passes, only then is it protected and persisted.
"""
from __future__ import annotations

import datetime
import json
import random
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable

from . import circuit as cb
from .config import ConfigStore, validate_base_url
from .errors import (BAD_REQUEST, CIRCUIT_OPEN, CONFIG_INVALID, PROVIDER_AUTH_FAILED,
                     PROVIDER_BAD_OUTPUT, PROVIDER_MODEL_MISSING, PROVIDER_RATE_LIMITED,
                     PROVIDER_UNAVAILABLE, QAgentError, SECRET_NOT_CONFIGURED, redact)
from .secret_store import SecretStore

# transport: (method, url, headers, body_bytes|None, timeout) -> (status, headers_dict, body_bytes)
Transport = Callable[[str, str, dict[str, str], bytes | None, float], tuple[int, dict[str, str], bytes]]


def _decode_error_body(raw: bytes) -> str:
    """Decode provider diagnostics to Unicode; accept legacy Latin-1 fallback."""
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode("latin-1")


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
        return {"Content-Type": "application/json",
                "Authorization": f"Bearer {self._key}"}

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
                last = ProviderResult(False, "transient", 0, error=f"{type(exc).__name__}: {exc}")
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

    def chat(self, model: str, messages: list[dict[str, str]], *,
             max_tokens: int = 1024, temperature: float = 0.3,
             timeout: float | None = None) -> ProviderResult:
        res = self._request("POST", "/chat/completions", {
            "model": model, "messages": messages,
            "max_tokens": max_tokens, "temperature": temperature,
            # deepseek-v4-flash is a reasoning model; QNight/qsleep pipelines
            # need direct JSON (no <think> prose that breaks P1/P2/P3 parsers).
            # This is the single upstream chokepoint for every phase + probe.
            "reasoning_effort": "none",
        }, timeout)
        if not res.ok:
            return res
        try:
            msg = (res.data.get("choices") or [{}])[0].get("message") or {}
            content = (msg.get("content") or "").strip()
            finish = (res.data.get("choices") or [{}])[0].get("finish_reason")
        except (AttributeError, IndexError, TypeError):
            msg, content, finish = {}, "", None
        reasoning = ""
        if not content:
            # reasoning-model fallback: budget exhausted inside the hidden
            # think block leaves content empty but reasoning_content populated
            reasoning = (msg.get("reasoning_content") or "").strip()
            content = reasoning
        if not content:
            return ProviderResult(False, "bad_output", res.status,
                                  error="empty completion content and reasoning")
        return ProviderResult(True, "ok", res.status,
                              data={"content": content,
                                    "reasoning_only": bool(reasoning) and finish == "length",
                                    "finish_reason": finish,
                                    "raw_usage": res.data.get("usage")})

    def generation_probe(self, model: str, timeout: float = 30.0) -> ProviderResult:
        # 512 gives reasoning models room to finish thinking AND answer; local
        # Qwen answered with 8 but cloud reasoning models need the headroom.
        return self.chat(model, [{"role": "user", "content": "Reply with exactly one word: pong"}],
                         max_tokens=512, temperature=0.0, timeout=timeout)


class ProviderService:
    """Config + secret + circuit wiring, isolated per pipeline target."""

    TARGETS = ("qnight", "qsleep")

    def __init__(self, config_store: ConfigStore, secret_store: SecretStore,
                 *, transport: Transport | None = None,
                 sleep: Callable[[float], None] = time.sleep):
        self.config_store = config_store
        self.secret_store = secret_store
        self.transport = transport
        self.breaker = cb.CircuitBreaker()  # legacy/default provider
        self._breakers = {target: cb.CircuitBreaker() for target in self.TARGETS}
        self._sleep = sleep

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
        }

    def generate(self, messages: list[dict[str, str]], *, max_tokens: int = 1024,
                 temperature: float = 0.3, target: str | None = None,
                 requested_model: str | None = None) -> dict[str, Any]:
        target = self._target(target)
        breaker = self._breaker(target)
        if not breaker.allow_request():
            snap = breaker.snapshot()
            raise QAgentError(CIRCUIT_OPEN,
                              f"provider circuit is {snap['state']} ({snap['reason']})",
                              details=snap)
        cfg, _cs, _ss, _es, _ic, _is = self._effective(target)
        requested_model = (requested_model or "").strip()
        if requested_model and requested_model != cfg.get("model"):
            raise QAgentError(PROVIDER_MODEL_MISSING,
                              f"requested model '{requested_model}' does not match "
                              f"configured {target or 'default'} model '{cfg.get('model', '')}'")
        floor = int(cfg.get("min_completion_tokens", 512))
        max_tokens = max(int(max_tokens), floor)
        client = self._client(cfg, target=target)
        res = client.chat(cfg["model"], messages, max_tokens=max_tokens, temperature=temperature)
        self._record(res, target)
        res.raise_for_kind()
        return {"content": res.data["content"], "model": cfg["model"],
                "provider": "ltnai", "target": target or "default"}

    def probe(self, target: str | None = None) -> dict[str, Any]:
        target = self._target(target)
        breaker = self._breaker(target)
        if not breaker.try_begin_probe():
            raise QAgentError(CIRCUIT_OPEN, "another probe is already in flight")
        try:
            cfg, _cs, _ss, _es, _ic, _is = self._effective(target)
            client = self._client(cfg, target=target)
            models = client.list_models(timeout=float(cfg.get("probe_timeout_sec", 20)))
            if not models.ok:
                breaker.end_probe(False, {"auth": cb.AUTH}.get(models.kind, cb.TRANSIENT))
                models.raise_for_kind()
            if cfg["model"] not in (models.data or []):
                breaker.end_probe(False, cb.MODEL_MISSING)
                raise QAgentError(PROVIDER_MODEL_MISSING,
                                  f"selected model '{cfg['model']}' not in live catalog",
                                  details={"catalog_size": len(models.data or [])})
            gen = client.generation_probe(cfg["model"], timeout=float(cfg.get("probe_timeout_sec", 20)))
            if not gen.ok:
                breaker.end_probe(False, {"auth": cb.AUTH}.get(gen.kind, cb.TRANSIENT))
                gen.raise_for_kind()
            breaker.end_probe(True)
            return {"probed": True, "target": target or "default", "model": cfg["model"],
                    "catalog_size": len(models.data or [])}
        except QAgentError:
            raise
        except Exception as exc:
            breaker.end_probe(False, cb.TRANSIENT)
            raise QAgentError(PROVIDER_UNAVAILABLE, f"probe failed: {exc}") from exc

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
        # Persist target config and a target-owned DPAPI secret only after all probes pass.
        secret_store.protect(key)
        new_cfg = cfg_store.save({"base_url": base_url, "model": model})
        self._breaker(target).record_success()
        # Only qnight owns the gateway/default slot. Qsleep has an independent
        # audit model and must never overwrite qnight/default credentials or model.
        synced_default = False
        default_state_version = None
        if target == 'qnight':
            self.secret_store.protect(key)
            default_cfg = self.config_store.save({'base_url': base_url, 'model': model})
            self.breaker.record_success()
            synced_default = True
            default_state_version = default_cfg['state_version']
        return {'saved': True, 'target': target or 'default', 'model': model,
                'base_url': base_url, 'state_version': new_cfg['state_version'],
                'secret': secret_store.metadata(), 'synced_default': synced_default,
                'default_state_version': default_state_version}
