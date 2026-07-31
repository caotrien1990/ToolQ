"""Local CPU cross-encoder reranker service for ToolQ (bge-reranker-v2-m3).

Serves an OpenAI-style /v1/rerank endpoint compatible with the existing
clm_lib.rerank client (which talks to a llama.cpp reranker at /v1/rerank and
reads results[].relevance_score). Purely LOCAL (transformers + torch CPU) so it
has none of the LTNAI cloud reliability problems -- the whole point of the pivot.

Run:  py -3.12 bge_reranker_server.py [--port 8093]
"""
import argparse, json, os, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import torch
from transformers import AutoModelForSequenceClassification, AutoTokenizer

MODEL_ID = "BAAI/bge-reranker-v2-m3"
# VN memory chunks put the distinguishing content early; 256 tokens keeps the
# query + chunk head while roughly halving the CPU cost vs the 512 default.
MAX_LEN = int(os.environ.get("BGE_RERANK_MAXLEN", "256"))
QUANTIZE = os.environ.get("BGE_RERANK_QUANTIZE", "1") == "1"

_lock = threading.Lock()
_tok = None
_model = None
_device = "cpu"


def load_model():
    global _tok, _model, _device
    _device = "cuda" if torch.cuda.is_available() else "cpu"
    torch.set_num_threads(max(1, os.cpu_count() or 4))
    t = time.time()
    _tok = AutoTokenizer.from_pretrained(MODEL_ID)
    _model = AutoModelForSequenceClassification.from_pretrained(MODEL_ID)
    _model.eval()
    if _device == "cuda":
        # GPU: fp16 half precision, ~10x faster than CPU int8 for this cross-encoder.
        _model = _model.half().to("cuda")
    elif QUANTIZE:
        # CPU only: int8 dynamic quantization of Linear layers (2-3x faster).
        _model = torch.quantization.quantize_dynamic(_model, {torch.nn.Linear}, dtype=torch.qint8)
    if _tok is None or _model is None:
        raise RuntimeError("bge-reranker load failed: tokenizer/model is None")
    with torch.no_grad():
        _score_pairs("warmup", ["hello"])
    print("[bge-reranker] loaded in %.1fs device=%s maxlen=%d quantized=%s"
          % (time.time() - t, _device, MAX_LEN, QUANTIZE and _device == "cpu"), flush=True)


def _score_pairs(query, documents, batch_size=None):
    """Return list[float] relevance scores (sigmoid of the cross-encoder logit)."""
    if batch_size is None:
        batch_size = 64 if _device == "cuda" else 16
    scores = []
    for off in range(0, len(documents), batch_size):
        batch = documents[off:off + batch_size]
        pairs = [[query, d] for d in batch]
        enc = _tok(pairs, padding=True, truncation=True, max_length=MAX_LEN, return_tensors="pt")
        if _device == "cuda":
            enc = {k: v.to("cuda") for k, v in enc.items()}
        with torch.no_grad():
            logits = _model(**enc, return_dict=True).logits.view(-1).float()
            scores.extend(torch.sigmoid(logits).tolist())
    return scores


def rerank(query, documents, top_n=None):
    with _lock:
        scores = _score_pairs(query, documents)
    ranked = sorted(enumerate(scores), key=lambda x: x[1], reverse=True)
    if top_n is not None:
        ranked = ranked[:top_n]
    return [{"index": i, "relevance_score": float(s)} for i, s in ranked]


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):  # quiet
        pass

    def _send(self, code, obj):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.rstrip("/") == "/v1/models":
            self._send(200, {"object": "list", "data": [{"id": MODEL_ID, "object": "model"}]})
        elif self.path.rstrip("/") in ("/health", "/healthz"):
            self._send(200, {"status": "ok"})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self):
        if self.path.rstrip("/") != "/v1/rerank":
            self._send(404, {"error": "not found"})
            return
        try:
            n = int(self.headers.get("Content-Length", 0))
            payload = json.loads(self.rfile.read(n).decode("utf-8"))
            query = payload.get("query") or ""
            documents = payload.get("documents") or []
            top_n = payload.get("top_n")
            if not query or not documents:
                self._send(200, {"results": []})
                return
            t = time.time()
            results = rerank(query, documents, top_n=top_n)
            self._send(200, {"model": MODEL_ID, "results": results,
                             "usage": {"latency_ms": int((time.time() - t) * 1000)}})
        except Exception as exc:
            self._send(500, {"error": "%s: %s" % (type(exc).__name__, exc)})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8093)
    ap.add_argument("--host", default="127.0.0.1")
    args = ap.parse_args()
    load_model()
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    print("[bge-reranker] serving on http://%s:%d/v1/rerank" % (args.host, args.port), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
