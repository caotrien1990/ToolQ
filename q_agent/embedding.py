"""BGE-M3 embedding client + prioritized queue (spec 7.4, 11).

Readiness is real: an actual embedding call returning exactly 1024 dims.
The queue guarantees interactive (query) embeddings outrank background
batch/indexing work; batch never starves a query.
"""
from __future__ import annotations

import json
import queue
import threading
import urllib.request
from concurrent.futures import Future
from typing import Any, Callable

from .errors import BGE_UNAVAILABLE, QAgentError

EXPECTED_DIM = 1024
PRIORITY_INTERACTIVE = 0
PRIORITY_BATCH = 10

# transport: (url, payload_dict, timeout) -> parsed json
def _urllib_json_post(url: str, payload: dict[str, Any], timeout: float) -> Any:
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _extract_vector(data: Any) -> list[float] | None:
    vec = None
    if isinstance(data, list) and data and isinstance(data[0], dict):
        vec = data[0].get("embedding")
    elif isinstance(data, dict):
        vec = data.get("embedding")
        if vec is None and isinstance(data.get("data"), list) and data["data"]:
            vec = data["data"][0].get("embedding")
    if isinstance(vec, list) and vec and isinstance(vec[0], list):
        vec = vec[0]  # llama.cpp pooled shape [[...]]
    return vec if isinstance(vec, list) else None


class BGEClient:
    def __init__(self, base_url: str = "http://127.0.0.1:8089", *,
                 transport: Callable[[str, dict[str, Any], float], Any] | None = None,
                 timeout: float = 15.0):
        self.base_url = base_url.rstrip("/")
        self.transport = transport or _urllib_json_post
        self.timeout = float(timeout)

    def embed_one(self, text: str) -> list[float]:
        try:
            data = self.transport(self.base_url + "/embedding", {"input": text}, self.timeout)
        except Exception as exc:
            raise QAgentError(BGE_UNAVAILABLE, f"embedding call failed: {exc}") from exc
        vec = _extract_vector(data)
        if vec is None:
            raise QAgentError(BGE_UNAVAILABLE, "embedding response had no vector")
        if len(vec) != EXPECTED_DIM:
            raise QAgentError(BGE_UNAVAILABLE,
                              f"dimension {len(vec)} != expected {EXPECTED_DIM}",
                              details={"dimension": len(vec)})
        return [float(x) for x in vec]

    def probe(self) -> dict[str, Any]:
        try:
            vec = self.embed_one("q-agent readiness probe")
            return {"ready": True, "dimension": len(vec), "error": None}
        except QAgentError as exc:
            return {"ready": False,
                    "dimension": (exc.details or {}).get("dimension"),
                    "error": exc.message}


class PriorityEmbeddingQueue:
    """Single worker; interactive submissions always dequeue before batch.

    submit() returns a Future. FIFO within the same priority class (seq tie-break).
    """

    def __init__(self, client: BGEClient):
        self.client = client
        self._q: "queue.PriorityQueue[tuple[int, int, str | None, Future]]" = queue.PriorityQueue()
        self._seq = 0
        self._seq_lock = threading.Lock()
        self._worker = threading.Thread(target=self._run, daemon=True,
                                        name="q-agent-bge-queue")
        self._stopped = threading.Event()
        self._worker.start()

    def submit(self, text: str, *, interactive: bool) -> Future:
        fut: Future = Future()
        with self._seq_lock:
            self._seq += 1
            seq = self._seq
        prio = PRIORITY_INTERACTIVE if interactive else PRIORITY_BATCH
        self._q.put((prio, seq, text, fut))
        return fut

    def stop(self) -> None:
        self._stopped.set()
        self._q.put((-1, -1, None, Future()))  # wake worker for shutdown

    def _run(self) -> None:
        while not self._stopped.is_set():
            prio, _seq, text, fut = self._q.get()
            if text is None:
                continue
            if fut.set_running_or_notify_cancel():
                try:
                    fut.set_result(self.client.embed_one(text))
                except Exception as exc:
                    fut.set_exception(exc)

    def depth(self) -> int:
        return self._q.qsize()
