"""Trusted in-process async ask adapter; HTTP payloads cannot install callbacks."""
from __future__ import annotations

import asyncio
import inspect
import json
import math
import os
from dataclasses import dataclass
from typing import Any
from urllib import request as urlrequest

from clm_lib.p3_candidates import adaptive_stage, ask_background


@dataclass(frozen=True)
class AskAdapter:
    url: str
    steps: tuple
    stage: str = "S0"
    telemetry: Any = None
    p99_limits_ms: Any = None


def run(adapter: AskAdapter, body: dict[str, Any], admission):
    if adapter.stage not in ("S0", "S1", "S2"):
        raise ValueError("P3_ASK_STAGE_INVALID")
    if not adapter.steps or any(not isinstance(step, tuple) or len(step) != 2 or
            not inspect.iscoroutinefunction(step[1]) for step in adapter.steps):
        raise ValueError("P3_ASK_COOPERATIVE_ASYNC_REQUIRED")
    # Never run a nested event loop or create an untracked background worker.
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        raise ValueError("P3_ASK_SYNC_CALLER_REQUIRED")
    decision = adaptive_stage(adapter.stage, adapter.telemetry,
                              p99_limits_ms=adapter.p99_limits_ms)
    ticket = admission.acquire("ask")
    try:
        remaining = ticket.remaining()
        if type(remaining) not in (int, float) or not math.isfinite(remaining) or remaining <= 0:
            return {"ok": True, "state": "degraded", "reason": "admission_budget_exhausted"}
        def bind(operation):
            async def call(outputs, cap):
                return await operation(dict(body), outputs, cap)
            return call
        result = asyncio.run(ask_background(adapter.url,
            [(name, bind(operation)) for name, operation in adapter.steps],
            stage=decision["stage"], total_s=remaining))
        return {**result, "result": "p3_background", "adaptive": decision}
    finally:
        ticket.release()


def install_trusted_p3_ask_adapter():
    """Flag-gated in-process factory. HTTP cannot assign this attribute."""
    if os.environ.get("CLM_P3_BACKGROUND", "0") != "1":
        return None
    from clm_lib.backend_guard import LOCAL_QWEN_URL, url_is_cloud
    if url_is_cloud(LOCAL_QWEN_URL):
        return None

    async def pre_search(body, outputs, cap):
        from clm_lib import routes_read
        return await asyncio.to_thread(routes_read.ask_prepare, dict(body))

    async def llm(body, outputs, cap):
        prepared = outputs.get("pre_search") or {}
        if not isinstance(prepared, dict) or prepared.get("result") != "prepared":
            return prepared

        def _call():
            payload = {
                "model": "qwen-local",
                "messages": [
                    {"role": "system", "content": prepared.get("sys_prompt") or ""},
                    {"role": "user", "content": prepared.get("user_prompt") or ""},
                ],
                "temperature": 0.3,
                "max_tokens": 2048,
                "chat_template_kwargs": {"enable_thinking": True},
            }
            timeout = max(1.0, min(float(cap or 0), 180.0))
            req = urlrequest.Request(
                LOCAL_QWEN_URL,
                data=json.dumps(payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlrequest.urlopen(req, timeout=timeout) as fh:
                resp = json.loads(fh.read().decode("utf-8"))
            choice = ((resp.get("choices") or [{}])[0]) or {}
            msg = choice.get("message") or {}
            return (msg.get("content") or "").strip()

        return await asyncio.to_thread(_call)

    return AskAdapter(LOCAL_QWEN_URL, (("pre_search", pre_search), ("llm", llm)))
