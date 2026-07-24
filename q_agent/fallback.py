"""Manual Qwen emergency fallback controller (spec 12).

One lifecycle owner. Qwen stays stopped in normal operation; a cloud failure
never starts it automatically. Enabling requires explicit operator
confirmation, launches through the existing sanctioned scripts, verifies
model identity with a REAL generation probe (a listening port is not
readiness), then routes only new query generations to `local-fallback`.
Resident distillation never runs through Qwen by default.

State is persisted to qsleep/ledger/fallback_state.json — the same
signal-file convention as qnight_pause.json — so QNight/idle_watcher can
refuse to relaunch or fight over Qwen while the fallback owns it.
"""
from __future__ import annotations

import datetime
import json
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Callable

from .errors import (BAD_REQUEST, PROVIDER_UNAVAILABLE, QAgentError, STATE_CONFLICT)
from .provider import LTNAIClient, Transport

STATE_OFF = "off"
STATE_STARTING = "starting"
STATE_READY = "ready"
STATE_DRAINING = "draining"

QWEN_BASE = "http://127.0.0.1:8088/v1"
QWEN_MODEL = "qwen-local"


def _utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def default_start_qwen(root: Path) -> None:
    """Sanctioned start path: start_qwen.bat validates identity itself."""
    bat = root / "qsleep" / "bin" / "start_qwen.bat"
    if not bat.exists():
        raise QAgentError(PROVIDER_UNAVAILABLE, f"start script missing: {bat}")
    subprocess.run(["cmd", "/c", str(bat)], capture_output=True, timeout=180, check=False)


def default_stop_qwen(root: Path) -> None:
    """Sanctioned stop path: mode_manager.kill_llama (never an invented kill)."""
    import sys
    bin_dir = str(root / "bin")
    if bin_dir not in sys.path:
        sys.path.insert(0, bin_dir)
    import mode_manager  # type: ignore
    mode_manager.kill_llama()


class FallbackController:
    def __init__(self, root: str | Path, *,
                 start_fn: Callable[[], None] | None = None,
                 stop_fn: Callable[[], None] | None = None,
                 probe_transport: Transport | None = None,
                 sleep: Callable[[float], None] = time.sleep,
                 probe_attempts: int = 20):
        self.root = Path(root)
        self.state_path = self.root / "qsleep" / "ledger" / "fallback_state.json"
        self._start = start_fn or (lambda: default_start_qwen(self.root))
        self._stop = stop_fn or (lambda: default_stop_qwen(self.root))
        self.probe_transport = probe_transport
        self._sleep = sleep
        self.probe_attempts = int(probe_attempts)
        self._lock = threading.RLock()
        self._active_local = 0  # in-flight local generations (drain gate)

    # ---- durable state ------------------------------------------------------
    def _read_state(self) -> dict[str, Any]:
        if not self.state_path.exists():
            return {"state": STATE_OFF, "owner": None, "updated_at": None}
        try:
            return json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {"state": STATE_OFF, "owner": None, "updated_at": None,
                    "note": "state file unreadable; treated as off"}

    def _write_state(self, state: str, **extra: Any) -> dict[str, Any]:
        data = {"state": state, "owner": "q_agent_fallback",
                "updated_at": _utc_now(), **extra}
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        tmp.replace(self.state_path)
        return data

    # ---- probes --------------------------------------------------------------
    def _client(self) -> LTNAIClient:
        return LTNAIClient(QWEN_BASE, "local-fallback-no-key",
                           transport=self.probe_transport, timeout=60,
                           max_retries=0, sleep=self._sleep)

    def _generation_probe(self) -> bool:
        res = self._client().chat(QWEN_MODEL,
                                  [{"role": "user", "content": "Reply: pong"}],
                                  max_tokens=8, temperature=0.0, timeout=30)
        return res.ok

    # ---- operations (spec 12) --------------------------------------------------
    def status(self) -> dict[str, Any]:
        st = self._read_state()
        with self._lock:
            st["active_local_requests"] = self._active_local
        return st

    def is_ready(self) -> bool:
        return self._read_state().get("state") == STATE_READY

    def enable(self, *, confirm: bool) -> dict[str, Any]:
        if not confirm:
            raise QAgentError(BAD_REQUEST,
                              "fallback enable requires explicit operator confirmation "
                              "(confirm=true)")
        with self._lock:
            cur = self._read_state().get("state")
            if cur in (STATE_READY, STATE_STARTING):
                raise QAgentError(STATE_CONFLICT, f"fallback already {cur}")
            self._write_state(STATE_STARTING,
                              profile="emergency-low concurrency=1")
        try:
            self._start()
            ok = False
            for _ in range(self.probe_attempts):
                if self._generation_probe():
                    ok = True
                    break
                self._sleep(3.0)
            if not ok:
                raise QAgentError(PROVIDER_UNAVAILABLE,
                                  "Qwen did not pass a real generation probe "
                                  "(listening port is not readiness)")
        except Exception:
            self._write_state(STATE_OFF, note="enable failed; qwen not serving")
            raise
        state = self._write_state(STATE_READY, model=QWEN_MODEL,
                                  note="query-only; resident distill stays retry_wait")
        return state

    def disable(self, *, drain_timeout_sec: float = 120.0) -> dict[str, Any]:
        cur = self._read_state().get("state")
        if cur == STATE_OFF:
            return self._read_state()
        self._write_state(STATE_DRAINING)
        waited = 0.0
        while waited < drain_timeout_sec:
            with self._lock:
                if self._active_local == 0:
                    break
            self._sleep(1.0)
            waited += 1.0
        self._stop()
        return self._write_state(STATE_OFF, note="drained and stopped")

    # ---- local generation (query-only) -----------------------------------------
    def local_generate(self, messages: list[dict[str, str]], *,
                       max_tokens: int = 900, temperature: float = 0.2) -> dict[str, Any]:
        if not self.is_ready():
            raise QAgentError(STATE_CONFLICT, "fallback is not ready")
        with self._lock:
            self._active_local += 1
        try:
            res = self._client().chat(QWEN_MODEL, messages,
                                      max_tokens=max_tokens, temperature=temperature)
            if not res.ok:
                res.raise_for_kind()
            return {"content": res.data["content"], "model": QWEN_MODEL,
                    "provider": "local-fallback"}
        finally:
            with self._lock:
                self._active_local -= 1
