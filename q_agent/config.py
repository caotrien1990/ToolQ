"""Non-secret provider/runtime configuration with atomic writes (spec 6.1).

The secret API key never lives here — see secret_store. Config carries a
monotonically increasing state_version; every successful save bumps it and
stale expected_state_version writes are rejected by callers (STATE_CONFLICT).
"""
from __future__ import annotations

import datetime
import json
import os
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .errors import CONFIG_INVALID, QAgentError

DEFAULTS: dict[str, Any] = {
    "provider_id": "ltnai",
    "base_url": "",           # OpenAI-compatible root, e.g. https://host/v1
    "model": "",              # single operator-selected model (first release)
    "staging_port": 8092,
    "request_timeout_sec": 90,
    "probe_timeout_sec": 30,
    "max_retries": 2,
    # Reasoning models (deepseek-v4-pro, glm-5.2, ...) spend the first tokens
    # inside a reasoning block. Too small a budget truncates mid-reasoning and
    # leaks prose (or the prompt's "0.0 to 1.0" scale) into `content` instead of
    # the final answer. 1024 gives room to finish AND emit the answer even for
    # terse scoring prompts — matching local Qwen, which always replies.
    # Callers asking for more keep their larger value.
    "min_completion_tokens": 1024,
    # Phase 2 staging: evidence comes from the mature legacy retrieval engine
    # (RRF fts+vector+semantic on 8082). After cutover this becomes an
    # in-process adapter to the same core — never a second retrieval stack.
    "legacy_api_url": "http://127.0.0.1:8082",
    "bge_url": "http://127.0.0.1:8089",
    # Cutover switch (phase 6): when q_agent owns 8082, legacy routes are
    # proxied verbatim to the relocated legacy runtime (no route removed).
    "compat_proxy_enabled": False,
    # Cloud-mode gateway owns local Qwen's own port (drop-in, no caller changes).
    "gateway_port": 8088,
    # Generation gateway: ALWAYS on when configured, independent of the 8088
    # drop-in toggle. QNight "api"/"cli" backends point here so they can be
    # compared against local Qwen (:8088) without stopping it. Serves LTNAI or
    # commandcode per the qgen_backend.json marker.
    "gen_gateway_port": 8090,
    "state_version": 0,
    "updated_at": "",
}


def utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def validate_base_url(url: str) -> str:
    """Only HTTPS remote provider URLs are accepted (spec 6.1)."""
    url = (url or "").strip().rstrip("/")
    if not url:
        raise QAgentError(CONFIG_INVALID, "base_url is required")
    if not url.lower().startswith("https://"):
        raise QAgentError(CONFIG_INVALID, "base_url must be https:// (remote provider only)")
    host = url.split("//", 1)[1].split("/", 1)[0].split(":", 1)[0].lower()
    if host in ("localhost", "127.0.0.1", "::1"):
        raise QAgentError(CONFIG_INVALID, "base_url must not point at loopback")
    return url


@contextmanager
def rollback_on_error(paths, *, harden=None):
    """Return each path to its entry bytes, or its absence, if the body raises.

    Only a file the body changed is rewritten. This covers in-process exceptions,
    not power loss or writers in another process. A restore that fails raises
    RuntimeError naming the files, and a restore that wrote its copy but could not
    publish it leaves the entry bytes in a ``.rollback-*`` file beside the target.
    """
    snapshots = {}
    for path in paths:
        try:
            snapshots[path] = path.read_bytes()
        except FileNotFoundError:
            snapshots[path] = None
    try:
        yield
    except BaseException:
        failed = []
        for path, before in snapshots.items():
            try:
                try:
                    now = path.read_bytes()
                except FileNotFoundError:
                    now = None
                if now == before:
                    continue
                if before is None:
                    path.unlink()
                    continue
                tmp = path.with_name(path.name + ".rollback-" + uuid.uuid4().hex)
                tmp.write_bytes(before)
                if harden is not None:
                    harden(tmp)
                os.replace(tmp, path)
            except Exception as exc:
                failed.append((path.name, exc))
        if failed:
            names = ", ".join(name for name, _ in failed)
            raise RuntimeError(f"{names}: rollback failed; recovery required") from failed[0][1]
        raise


class ConfigStore:
    """Atomic JSON config under <home>/state/config.json."""

    def __init__(self, home: str | os.PathLike, scope: str = ""):
        self.home = Path(home)
        clean_scope = (scope or "").strip().lower()
        if clean_scope and clean_scope not in ("qnight", "qsleep"):
            raise QAgentError(CONFIG_INVALID, "config scope must be qnight or qsleep")
        name = "config.%s.json" % clean_scope if clean_scope else "config.json"
        self.path = self.home / "state" / name
        self.scope = clean_scope
        self._lock = threading.RLock()

    def load(self) -> dict[str, Any]:
        with self._lock:
            cfg = dict(DEFAULTS)
            if self.path.exists():
                try:
                    raw = json.loads(self.path.read_text(encoding="utf-8"))
                except (OSError, ValueError) as exc:
                    raise QAgentError(CONFIG_INVALID, f"config.json unreadable: {exc}") from exc
                if not isinstance(raw, dict):
                    raise QAgentError(CONFIG_INVALID, "config.json must hold an object")
                cfg.update(raw)
            return cfg

    def save(self, updates: dict[str, Any]) -> dict[str, Any]:
        """Merge updates, bump state_version, write atomically, return new cfg."""
        with self._lock:
            cfg = self.load()
            for key in updates:
                if key not in DEFAULTS:
                    raise QAgentError(CONFIG_INVALID, f"unknown config field: {key}")
            cfg.update(updates)
            cfg["state_version"] = int(cfg.get("state_version", 0)) + 1
            cfg["updated_at"] = utc_now_iso()
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, self.path)
            return cfg

    @contextmanager
    def transaction(self):
        """Hold the store; restore config.json if the body raises."""
        with self._lock, rollback_on_error((self.path,)):
            yield

    def state_version(self) -> int:
        return int(self.load().get("state_version", 0))
