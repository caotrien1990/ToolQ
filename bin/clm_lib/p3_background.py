"""Isolated local pipeline for trusted, cancellation-cooperative async adapters.

A callback that blocks the event loop or never cooperates with cancellation
cannot have a hard wall deadline here. Such adapters require process isolation.
Expired values are always discarded, including values returned during cleanup.
No production worker registration.
"""
from __future__ import annotations
import asyncio
import math
import time
from collections.abc import Awaitable, Callable
from typing import Any
from clm_lib.backend_guard import url_is_cloud
from clm_lib.stage_budget import get_budget

async def run_local(url: str, steps: list[tuple[str, Callable[[dict[str, Any], float], Awaitable[Any]]]],
                    *, stage: str = "S0", total_s: float | None = None) -> dict[str, Any]:
    if url_is_cloud(url):
        raise ValueError("P3_BACKGROUND_LOCAL_ONLY")
    budget=get_budget(stage)
    total=budget.total_s if total_s is None else min(total_s,budget.total_s)
    if not math.isfinite(total) or total <= 0:
        raise ValueError("P3_BUDGET_INVALID")
    if len({name for name,_ in steps}) != len(steps) or any(name not in ("pre_search","rerank","llm") for name,_ in steps):
        raise ValueError("P3_STAGE_INVALID")
    started=time.monotonic();deadline=started+total
    outputs: dict[str, Any]={}
    trace=[]
    for name, operation in steps:
        cap=min(budget.cap_for(name), max(0,deadline-time.monotonic()))
        try:
            if cap <= 0:
                raise TimeoutError()
            tick=time.monotonic()
            value=await asyncio.wait_for(operation(dict(outputs),cap),timeout=cap)
            if time.monotonic() >= min(deadline,tick+cap):
                raise TimeoutError()
            outputs[name]=value
            trace.append({"layer":name,"elapsed_ms":(time.monotonic()-tick)*1000})
        except TimeoutError:
            return {"ok":True,"state":"degraded","stage":budget.stage,
                    "reason":"stage_"+budget.stage.lower()+"_"+name+"_budget_exhausted",
                    "cut_layer":name,"partial":outputs,"trace":trace}
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            return {"ok":False,"state":"failed","stage":budget.stage,
                    "cut_layer":name,"reason":type(exc).__name__,"partial":outputs,"trace":trace}
    return {"ok":True,"state":"completed","stage":budget.stage,"outputs":outputs,"trace":trace}
