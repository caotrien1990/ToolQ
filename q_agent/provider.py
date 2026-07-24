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

import json
import random
import time
import urllib.error
import urllib.request
from typing import Any, Callable

from . import circuit as cb
from .config import ConfigStore, validate_base_url
from .errors import (BAD_REQUEST, CIRCUIT_OPEN, CONFIG_INVALID, PROVIDER_AUTH_FAILED,
                     PROVIDER_BAD_OUTPUT, PROVIDER_MODEL_MISSING, PROVIDER_RATE_LIMITED,
                     PROVIDER_UNAVAILABLE, QAgentError, SECRET_NOT_CONFIGURED, redact)
from .secret_store import SecretStore

# transport: (method, url, headers, body_bytes|None, timeout) -> (status, headers_dict, body_bytes)
Transport = Callable[[str, str, dict[str, str], bytes | None, float], tuple[int, dict[str, str], bytes]]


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
                 timeout: float = 90.0, max_retries: int = 2,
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

    def _classify(self, status: int) -> str:
        if status in (401, 403):
            return "auth"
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
            kind = self._classify(status)
            if kind == "ok":
                try:
                    data = json.loads(raw.decode("utf-8"))
                except (ValueError, UnicodeDecodeError) as exc:
                    return ProviderResult(False, "bad_output", status,
                                          error=f"non-JSON provider body: {exc}")
                return ProviderResult(True, "ok", status, data=data)
            err_text = redact(raw[:400].decode("utf-8", "replace"))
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
            return ProviderResult(False, kind, status, error=err_text)  # auth/bad_output: no retry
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
    """Config + secret + circuit + client wiring. One instance per process."""

    def __init__(self, config_store: ConfigStore, secret_store: SecretStore,
                 *, transport: Transport | None = None,
                 sleep: Callable[[float], None] = time.sleep):
        self.config_store = config_store
        self.secret_store = secret_store
        self.transport = transport
        self.breaker = cb.CircuitBreaker()
        self._sleep = sleep

    # ---- helpers ----------------------------------------------------------
    def _client(self, cfg: dict[str, Any] | None = None, key: str | None = None) -> LTNAIClient:
        cfg = cfg or self.config_store.load()
        if not cfg.get("base_url") or not cfg.get("model"):
            raise QAgentError(CONFIG_INVALID, "provider not configured (base_url/model missing)")
        if key is None:
            key = self.secret_store.unprotect()  # raises SECRET_* when absent
        # QNight/QSleep are long batch flows; tolerate short LTNAI 5xx windows.
        # Four retries keep one transient burst from turning whole clusters into skips.
        configured_retries = int(cfg.get("max_retries", 2))
        return LTNAIClient(cfg["base_url"], key, transport=self.transport,
                           timeout=float(cfg.get("request_timeout_sec", 90)),
                           max_retries=max(configured_retries, 4), sleep=self._sleep)

    def _record(self, res: ProviderResult) -> None:
        if res.ok:
            self.breaker.record_success()
        else:
            self.breaker.record_failure({
                "auth": cb.AUTH, "model_missing": cb.MODEL_MISSING,
                "rate_limited": cb.RATE_LIMITED, "bad_output": cb.BAD_OUTPUT,
            }.get(res.kind, cb.TRANSIENT))

    # ---- public ------------------------------------------------------------
    def status(self) -> dict[str, Any]:
        cfg = self.config_store.load()
        meta = self.secret_store.metadata()
        return {
            "provider_id": cfg.get("provider_id", "ltnai"),
            "base_url": cfg.get("base_url", ""),
            "model": cfg.get("model", ""),
            "configured": bool(cfg.get("base_url") and cfg.get("model") and meta["configured"]),
            "secret": meta,
            "circuit": self.breaker.snapshot(),
        }

    def generate(self, messages: list[dict[str, str]], *, max_tokens: int = 1024,
                 temperature: float = 0.3) -> dict[str, Any]:
        """Circuit-gated chat completion for pipeline/query use."""
        if not self.breaker.allow_request():
            raise QAgentError(CIRCUIT_OPEN,
                              f"provider circuit is {self.breaker.snapshot()['state']} "
                              f"({self.breaker.snapshot()['reason']})",
                              details=self.breaker.snapshot())
        cfg = self.config_store.load()
        # Floor the budget so reasoning models always have room to answer.
        floor = int(cfg.get("min_completion_tokens", 512))
        max_tokens = max(int(max_tokens), floor)
        client = self._client(cfg)
        res = client.chat(cfg["model"], messages, max_tokens=max_tokens, temperature=temperature)
        self._record(res)
        res.raise_for_kind()
        return {"content": res.data["content"], "model": cfg["model"], "provider": "ltnai"}

    def probe(self) -> dict[str, Any]:
        """Explicit operator probe; the only path that closes an auth-open circuit."""
        if not self.breaker.try_begin_probe():
            raise QAgentError(CIRCUIT_OPEN, "another probe is already in flight")
        try:
            cfg = self.config_store.load()
            client = self._client(cfg)
            models = client.list_models(timeout=float(cfg.get("probe_timeout_sec", 20)))
            if not models.ok:
                self.breaker.end_probe(False, {"auth": cb.AUTH}.get(models.kind, cb.TRANSIENT))
                models.raise_for_kind()
            if cfg["model"] not in (models.data or []):
                self.breaker.end_probe(False, cb.MODEL_MISSING)
                raise QAgentError(PROVIDER_MODEL_MISSING,
                                  f"selected model '{cfg['model']}' not in live catalog",
                                  details={"catalog_size": len(models.data or [])})
            gen = client.generation_probe(cfg["model"],
                                          timeout=float(cfg.get("probe_timeout_sec", 20)))
            if not gen.ok:
                self.breaker.end_probe(False, {"auth": cb.AUTH}.get(gen.kind, cb.TRANSIENT))
                gen.raise_for_kind()
            self.breaker.end_probe(True)
            return {"probed": True, "model": cfg["model"], "catalog_size": len(models.data or [])}
        except QAgentError:
            raise
        except Exception as exc:
            self.breaker.end_probe(False, cb.TRANSIENT)
            raise QAgentError(PROVIDER_UNAVAILABLE, f"probe failed: {exc}")

    def list_models(self) -> list[str]:
        cfg = self.config_store.load()
        if not cfg.get("base_url"):
            raise QAgentError(CONFIG_INVALID, "provider not configured (base_url missing)")
        key = self.secret_store.unprotect()
        client = LTNAIClient(cfg["base_url"], key, transport=self.transport,
                             timeout=float(cfg.get("probe_timeout_sec", 20)),
                             max_retries=int(cfg.get("max_retries", 2)), sleep=self._sleep)
        res = client.list_models(timeout=float(cfg.get("probe_timeout_sec", 20)))
        self._record(res)
        res.raise_for_kind()
        return list(res.data or [])

    def save_config_transactional(self, *, base_url: str, model: str,
                                  submitted_key: str | None) -> dict[str, Any]:
        """Spec 6.1: validate -> authenticate -> model exists -> generation probe
        -> protect key -> atomic config write -> new state version.
        On any failure the active configuration and secret stay unchanged."""
        base_url = validate_base_url(base_url)
        model = (model or "").strip()
        if not model:
            raise QAgentError(CONFIG_INVALID, "model selection is required")
        if submitted_key is not None and not submitted_key.strip():
            raise QAgentError(BAD_REQUEST, "submitted key is empty")
        if submitted_key is None:
            # Re-use the stored key for re-configuration; must exist.
            meta = self.secret_store.metadata()
            if not meta["configured"] or not meta["decryptable"]:
                raise QAgentError(SECRET_NOT_CONFIGURED,
                                  "no usable stored key; submit one with the config")
            key = self.secret_store.unprotect()
        else:
            key = submitted_key.strip()

        cfg = self.config_store.load()
        trial = LTNAIClient(base_url, key, transport=self.transport,
                            timeout=float(cfg.get("probe_timeout_sec", 20)),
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

        # Every probe passed — now (and only now) persist.
        if submitted_key is not None:
            self.secret_store.protect(key)
        new_cfg = self.config_store.save({"base_url": base_url, "model": model})
        self.breaker.record_success()  # fresh verified config closes the circuit
        return {"saved": True, "model": model, "base_url": base_url,
                "state_version": new_cfg["state_version"],
                "secret": self.secret_store.metadata()}
