"""Local CPU cross-encoder reranker service for ToolQ."""

import argparse
import json
import os
import queue
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

MODEL_ID = "BAAI/bge-reranker-v2-m3"
MAX_LEN = int(os.environ.get("BGE_RERANK_MAXLEN", "256"))
QUANTIZE = os.environ.get("BGE_RERANK_QUANTIZE", "1") == "1"

_tok: Any = None
_model: Any = None
_torch: Any = None
_device = "cpu"

_MAX_INFLIGHT = int(os.environ.get("BGE_RERANK_MAX_INFLIGHT", "24"))
_ADMIT_TIMEOUT = float(os.environ.get("BGE_RERANK_ADMIT_TIMEOUT", "8"))
_SOCKET_TIMEOUT = float(os.environ.get("BGE_RERANK_SOCKET_TIMEOUT", "30"))
_WORKER_TIMEOUT = float(os.environ.get("BGE_RERANK_WORKER_TIMEOUT", "120"))
_admit = threading.BoundedSemaphore(_MAX_INFLIGHT)

_state_lock = threading.Lock()
_service_state = "loading"
_service_reason: str | None = None

_stats_lock = threading.Lock()
_stats_started_mono = time.monotonic()
_stats = {"requests": 0, "pairs": 0, "errors": 0, "latency_ms_total": 0.0,
          "started_at": time.time(), "last_at": None}


def _record_rerank_stats(pairs: int, latency_ms: float, is_error: bool) -> None:
    with _stats_lock:
        _stats["requests"] += 1
        if is_error:
            _stats["errors"] += 1
        else:
            _stats["pairs"] += max(0, int(pairs))
            _stats["latency_ms_total"] += max(0.0, float(latency_ms))
        _stats["last_at"] = time.time()


def _stats_snapshot() -> dict[str, Any]:
    with _stats_lock:
        snap = dict(_stats)
    ok = snap["requests"] - snap["errors"]
    snap["avg_latency_ms"] = (snap["latency_ms_total"] / ok) if ok > 0 else None
    snap["uptime_s"] = time.monotonic() - _stats_started_mono
    snap["model"] = MODEL_ID
    return snap


def _set_service_state(state: str, reason: str | None = None) -> None:
    global _service_state, _service_reason
    with _state_lock:
        _service_state = state
        _service_reason = reason


def _service_snapshot() -> tuple[str, str | None]:
    with _state_lock:
        return _service_state, _service_reason


def _unavailable_payload() -> dict[str, Any] | None:
    state, reason = _service_snapshot()
    if state == "ready":
        return None
    message = "Loading model" if state == "loading" else "Model load failed"
    payload: dict[str, Any] = {
        "error": {"message": message, "type": "service_unavailable"},
        "model": MODEL_ID,
        "state": state,
    }
    if reason:
        payload["reason"] = reason
    return payload


def load_model() -> None:
    global _tok, _model, _torch, _device
    import torch
    from transformers import AutoModelForSequenceClassification, AutoTokenizer

    _torch = torch
    _device = os.environ.get("CLM_RERANK_DEVICE", "cpu").strip().lower()
    if _device == "cuda" and not torch.cuda.is_available():
        _device = "cpu"
    threads = max(1, int(os.environ.get("CLM_RERANK_THREADS", "4")))
    torch.set_num_threads(threads)
    try:
        torch.set_num_interop_threads(1)
    except Exception:
        pass

    started = time.monotonic()
    _tok = AutoTokenizer.from_pretrained(MODEL_ID)
    _model = AutoModelForSequenceClassification.from_pretrained(MODEL_ID)
    _model.eval()
    if _device == "cuda":
        _model = _model.half().to("cuda")
    elif QUANTIZE:
        _model = torch.quantization.quantize_dynamic(
            _model, {torch.nn.Linear}, dtype=torch.qint8
        )
    if _tok is None or _model is None:
        raise RuntimeError("bge-reranker load failed: tokenizer/model is None")
    with torch.no_grad():
        _score_pairs("warmup", ["hello"])
    print(
        "[bge-reranker] loaded in %.1fs device=%s maxlen=%d quantized=%s"
        % (time.monotonic() - started, _device, MAX_LEN, QUANTIZE and _device == "cpu"),
        flush=True,
    )


def _score_pairs(query: str, documents: list[str], batch_size: int | None = None) -> list[float]:
    if batch_size is None:
        batch_size = 64 if _device == "cuda" else 16
    scores: list[float] = []
    for off in range(0, len(documents), batch_size):
        batch = documents[off : off + batch_size]
        pairs = [[query, document] for document in batch]
        encoded = _tok(
            pairs,
            padding=True,
            truncation=True,
            max_length=MAX_LEN,
            return_tensors="pt",
        )
        if _device == "cuda":
            encoded = {key: value.to("cuda") for key, value in encoded.items()}
        with _torch.no_grad():
            logits = _model(**encoded, return_dict=True).logits.view(-1).float()
            scores.extend(_torch.sigmoid(logits).tolist())
    return scores


_jobs: queue.Queue[Any] = queue.Queue()


def _worker_loop() -> None:
    while True:
        job = _jobs.get()
        if job is None:
            return
        query, documents, box, done = job
        try:
            box.append(("ok", _score_pairs(query, documents)))
        except BaseException as exc:
            box.append(("err", exc))
        finally:
            done.set()


_worker = threading.Thread(target=_worker_loop, name="rerank-worker", daemon=True)
_worker.start()


def _run_on_worker(query: str, documents: list[str]) -> list[float]:
    box: list[tuple[str, Any]] = []
    done = threading.Event()
    _jobs.put((query, documents, box, done))
    if not done.wait(timeout=_WORKER_TIMEOUT):
        raise TimeoutError("rerank worker exceeded %ds" % _WORKER_TIMEOUT)
    kind, value = box[0]
    if kind == "err":
        raise value
    return value


def rerank(query: str, documents: list[str], top_n: int | None = None) -> list[dict[str, Any]]:
    scores = _run_on_worker(query, documents)
    ranked = sorted(enumerate(scores), key=lambda item: item[1], reverse=True)
    if top_n is not None:
        ranked = ranked[:top_n]
    return [
        {"index": index, "relevance_score": float(score)}
        for index, score in ranked
    ]


class Handler(BaseHTTPRequestHandler):
    timeout = _SOCKET_TIMEOUT

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _send(self, code: int, obj: dict[str, Any]) -> None:
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_if_unavailable(self) -> bool:
        payload = _unavailable_payload()
        if payload is None:
            return False
        self._send(503, payload)
        return True

    def do_GET(self) -> None:
        path = self.path.rstrip("/")
        if path in ("/v1/models", "/health", "/healthz") and self._send_if_unavailable():
            return
        if path == "/v1/stats":
            self._send(200, _stats_snapshot())
            return
        if path == "/v1/models":
            self._send(
                200,
                {"object": "list", "data": [{"id": MODEL_ID, "object": "model"}]},
            )
        elif path in ("/health", "/healthz"):
            self._send(200, {"status": "ok", "state": "ready", "model": MODEL_ID})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self) -> None:
        if self.path.rstrip("/") != "/v1/rerank":
            self._send(404, {"error": "not found"})
            return
        if self._send_if_unavailable():
            return
        if not _admit.acquire(timeout=_ADMIT_TIMEOUT):
            self._send(
                503,
                {"error": "reranker busy (max inflight %d reached)" % _MAX_INFLIGHT},
            )
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            query = payload.get("query") or ""
            documents = payload.get("documents") or []
            top_n = payload.get("top_n")
            if not query or not documents:
                self._send(200, {"results": []})
                return
            started = time.monotonic()
            try:
                results = rerank(query, documents, top_n=top_n)
            except Exception:
                _record_rerank_stats(len(documents), 0.0, True)
                raise
            _record_rerank_stats(len(documents), (time.monotonic() - started) * 1000.0, False)
            self._send(
                200,
                {
                    "model": MODEL_ID,
                    "results": results,
                    "usage": {"latency_ms": int((time.monotonic() - started) * 1000)},
                },
            )
        except Exception as exc:
            self._send(500, {"error": "%s: %s" % (type(exc).__name__, exc)})
        finally:
            _admit.release()


class ServiceHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = False


def create_server(host: str, port: int) -> ServiceHTTPServer:
    return ServiceHTTPServer((host, port), Handler)


def run_server(host: str, port: int) -> int:
    server = create_server(host, port)
    _set_service_state("loading")
    serving = threading.Thread(
        target=server.serve_forever,
        name="reranker-http",
        daemon=True,
    )
    serving.start()
    result = 0
    try:
        load_model()
        _set_service_state("ready")
        print(
            "[bge-reranker] serving on http://%s:%d/v1/rerank" % (host, port),
            flush=True,
        )
        serving.join()
    except Exception as exc:
        _set_service_state("failed", "%s: %s" % (type(exc).__name__, exc))
        print("[bge-reranker] model load failed: %s" % exc, flush=True)
        time.sleep(1)
        result = 1
    finally:
        server.shutdown()
        server.server_close()
        serving.join(timeout=5)
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8093)
    parser.add_argument("--host", default="127.0.0.1")
    args = parser.parse_args()
    return run_server(args.host, args.port)


if __name__ == "__main__":
    raise SystemExit(main())
