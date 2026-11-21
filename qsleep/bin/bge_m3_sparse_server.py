"""BGE-M3 learned-sparse query encoder service for ToolQ."""

import argparse
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

os.environ.setdefault("HF_HUB_DISABLE_SYMLINKS_WARNING", "1")

MODEL_ID = "BAAI/bge-m3"
_model: Any = None
_model_lock = threading.Lock()
_state_lock = threading.Lock()
_service_state = "loading"
_service_reason: str | None = None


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


def load() -> None:
    global _model
    from FlagEmbedding import BGEM3FlagModel

    started = time.monotonic()
    device = os.environ.get("CLM_SPARSE_DEVICE", "cpu").strip().lower()
    _model = BGEM3FlagModel(
        MODEL_ID,
        use_fp16=(device != "cpu"),
        devices=device,
    )
    with _model_lock:
        _model.encode(
            ["warmup"],
            return_dense=False,
            return_sparse=True,
            return_colbert_vecs=False,
        )
    print(
        "[sparse] loaded %s in %.1fs (device=%s)"
        % (MODEL_ID, time.monotonic() - started, device),
        flush=True,
    )


def encode_sparse(texts: list[str]) -> list[dict[str, float]]:
    with _model_lock:
        output = _model.encode(
            [(text or "")[:2000] for text in texts],
            return_dense=False,
            return_sparse=True,
            return_colbert_vecs=False,
        )
    result: list[dict[str, float]] = []
    for weights in output["lexical_weights"]:
        result.append(
            {
                str(token): round(float(weight), 5)
                for token, weight in weights.items()
                if float(weight) > 0.01
            }
        )
    return result


class Handler(BaseHTTPRequestHandler):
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
        if self.path.rstrip("/") != "/encode_sparse":
            self._send(404, {"error": "not found"})
            return
        if self._send_if_unavailable():
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            texts = payload.get("texts") or []
            if not texts:
                self._send(200, {"sparse": []})
                return
            started = time.monotonic()
            sparse = encode_sparse(texts)
            self._send(
                200,
                {
                    "model": MODEL_ID,
                    "sparse": sparse,
                    "usage": {"latency_ms": int((time.monotonic() - started) * 1000)},
                },
            )
        except Exception as exc:
            self._send(500, {"error": "%s: %s" % (type(exc).__name__, exc)})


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
        name="sparse-http",
        daemon=True,
    )
    serving.start()
    result = 0
    try:
        load()
        _set_service_state("ready")
        print(
            "[sparse] serving on http://%s:%d/encode_sparse" % (host, port),
            flush=True,
        )
        serving.join()
    except Exception as exc:
        _set_service_state("failed", "%s: %s" % (type(exc).__name__, exc))
        print("[sparse] model load failed: %s" % exc, flush=True)
        time.sleep(1)
        result = 1
    finally:
        server.shutdown()
        server.server_close()
        serving.join(timeout=5)
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8094)
    parser.add_argument("--host", default="127.0.0.1")
    args = parser.parse_args()
    return run_server(args.host, args.port)


if __name__ == "__main__":
    raise SystemExit(main())
