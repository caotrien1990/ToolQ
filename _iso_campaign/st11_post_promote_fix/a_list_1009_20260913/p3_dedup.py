"""P3-DEDUP-SMART bounded round-robin candidate scheduling, isolated only."""
from __future__ import annotations
from collections import deque
from collections.abc import Callable, Iterable
from typing import Any

def round_robin(groups: dict[str,list[str]], limit: int) -> list[str]:
    if type(limit) is not int or limit<0:
        raise ValueError("FAIRNESS_LIMIT_INVALID")
    queues=deque(deque(v) for _,v in sorted(groups.items()) if v)
    selected=[];seen=set()
    while queues and len(selected)<limit:
        q=queues.popleft();cid=q.popleft()
        if cid not in seen: selected.append(cid);seen.add(cid)
        if q: queues.append(q)
    return selected

def evaluate(ids: Iterable[str], process: Callable[[str],dict[str,Any]]) -> list[dict[str,Any]]:
    out=[]
    for cid in ids:
        try:
            result=process(cid)
            if result.get("cluster_failed"):
                out.append(dict(result,cluster_id=cid,status="cluster_failed",complete=False))
            else:
                complete=result.get("complete") is True and not result.get("stopped_on_budget") and not result.get("paused")
                out.append(dict(result,cluster_id=cid,complete=complete,status="complete" if complete else "incomplete"))
        except Exception as exc:
            out.append({"cluster_id":cid,"status":"cluster_failed","complete":False,
                        "retryable":True,"reason":type(exc).__name__})
    return out
