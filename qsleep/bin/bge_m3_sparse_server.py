"""BGE-M3 learned-sparse query encoder service (Phase 2).

The librarian API (py3.14, no torch) POSTs a query here to get its BGE-M3 sparse
(lexical) weights, then scores them against the prebuilt sparse_index.db to form a
sparse retrieval channel that complements dense/fts/hash. GPU (RTX 5070 Ti) via
the .venv_bge_m3 interpreter.

Run:  .venv_bge_m3/Scripts/python.exe qsleep/bin/bge_m3_sparse_server.py [--port 8094]
POST /encode_sparse  {"texts": ["..."]}  -> {"sparse": [{"tok": w, ...}, ...]}
GET  /v1/models / /health
"""
import argparse, json, os, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
os.environ.setdefault("HF_HUB_DISABLE_SYMLINKS_WARNING", "1")

MODEL_ID = "BAAI/bge-m3"
_lock = threading.Lock()
_model = None


def load():
    global _model
    from FlagEmbedding import BGEM3FlagModel
    t = time.time()
    # TRAN VRAM 2-4 GB: BGEM3FlagModel co kwarg `devices` (so nhieu) default None,
    # va None nghia la FlagEmbedding TU CHON cuda neu thay GPU. Do la ly do :8094 do
    # 1391.5 MiB VRAM (perf counter "GPU Process Memory\Dedicated Usage" theo pid,
    # vi nvidia-smi tra [N/A] tren Windows WDDM), day tong ToolQ len 4256.8 MiB =
    # vuot tran 4 GB dung 161 MiB. Pin cpu -> phan nay ve 0.
    # use_fp16 chi co nghia tren cuda; tren cpu fp16 lam cham nen tat theo device.
    _device = os.environ.get("CLM_SPARSE_DEVICE", "cpu").strip().lower()
    _model = BGEM3FlagModel(MODEL_ID, use_fp16=(_device != "cpu"), devices=_device)
    with _lock:
        _model.encode(["warmup"], return_dense=False, return_sparse=True, return_colbert_vecs=False)
    print("[sparse] loaded %s in %.1fs (device=%s)" % (MODEL_ID, time.time() - t, _device), flush=True)


def encode_sparse(texts):
    with _lock:
        out = _model.encode([(t or "")[:2000] for t in texts],
                            return_dense=False, return_sparse=True, return_colbert_vecs=False)
    res = []
    for w in out["lexical_weights"]:
        res.append({str(k): round(float(v), 5) for k, v in w.items() if float(v) > 0.01})
    return res


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, obj):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.rstrip("/") in ("/v1/models",):
            self._send(200, {"object": "list", "data": [{"id": MODEL_ID}]})
        elif self.path.rstrip("/") in ("/health", "/healthz"):
            self._send(200, {"status": "ok"})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self):
        if self.path.rstrip("/") != "/encode_sparse":
            self._send(404, {"error": "not found"}); return
        try:
            n = int(self.headers.get("Content-Length", 0))
            payload = json.loads(self.rfile.read(n).decode("utf-8"))
            texts = payload.get("texts") or []
            if not texts:
                self._send(200, {"sparse": []}); return
            t = time.time()
            sp = encode_sparse(texts)
            self._send(200, {"model": MODEL_ID, "sparse": sp,
                             "usage": {"latency_ms": int((time.time() - t) * 1000)}})
        except Exception as exc:
            self._send(500, {"error": "%s: %s" % (type(exc).__name__, exc)})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8094)
    ap.add_argument("--host", default="127.0.0.1")
    args = ap.parse_args()
    load()
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    print("[sparse] serving on http://%s:%d/encode_sparse" % (args.host, args.port), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
