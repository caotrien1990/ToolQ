"""bge-reranker-v2-gemma (2.5B LLM reranker) service on GPU, manual inference.

FlagEmbedding's FlagLLMReranker is broken with transformers 5.x
(tokenizer.prepare_for_model removed), so we run the causal-LM reranker directly:
score = logit of the "Yes" token at the last position for the prompt
  "A: {query}\nB: {passage}\n{instruction}".
/v1/rerank contract matches clm_lib.rerank. GPU (fp16) via .venv_bge_m3.
"""
import argparse, json, os, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
os.environ.setdefault("HF_HUB_DISABLE_SYMLINKS_WARNING", "1")
import torch
from transformers import AutoModelForCausalLM, AutoTokenizer

MODEL_ID = "BAAI/bge-reranker-v2-gemma"
MAX_LEN = int(os.environ.get("GEMMA_RERANK_MAXLEN", "512"))
BATCH = int(os.environ.get("GEMMA_RERANK_BATCH", "8"))
PROMPT = ("Given a query A and a passage B, determine whether the passage contains "
          "an answer to the query by providing a prediction of either 'Yes' or 'No'.")
_lock = threading.Lock()
_tok = None
_model = None
_yes = None
_dev = "cpu"


def load_model():
    global _tok, _model, _yes, _dev
    _dev = "cuda" if torch.cuda.is_available() else "cpu"
    t = time.time()
    _tok = AutoTokenizer.from_pretrained(MODEL_ID)
    _tok.padding_side = "right"
    _model = AutoModelForCausalLM.from_pretrained(
        MODEL_ID, dtype=(torch.float16 if _dev == "cuda" else torch.float32)).to(_dev).eval()
    _yes = _tok("Yes", add_special_tokens=False)["input_ids"][-1]
    with torch.no_grad():
        _score("warmup", ["hello"])
    print("[gemma-reranker] loaded %.1fs device=%s yes_id=%s" % (time.time() - t, _dev, _yes), flush=True)


def _score(query, documents):
    scores = []
    for off in range(0, len(documents), BATCH):
        batch = documents[off:off + BATCH]
        texts = ["A: %s\nB: %s\n%s" % (query, (d or "")[:1200], PROMPT) for d in batch]
        enc = _tok(texts, padding=True, truncation=True, max_length=MAX_LEN, return_tensors="pt")
        if _dev == "cuda":
            enc = {k: v.to("cuda") for k, v in enc.items()}
        with torch.no_grad():
            logits = _model(**enc).logits
        last = enc["attention_mask"].sum(1) - 1
        for i in range(len(batch)):
            scores.append(float(logits[i, last[i], _yes]))
    return scores


def rerank(query, documents, top_n=None):
    with _lock:
        scores = _score(query, documents)
    ranked = sorted(enumerate(scores), key=lambda x: x[1], reverse=True)
    if top_n is not None:
        ranked = ranked[:top_n]
    return [{"index": i, "relevance_score": float(s)} for i, s in ranked]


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
        if self.path.rstrip("/") == "/v1/models":
            self._send(200, {"object": "list", "data": [{"id": MODEL_ID}]})
        elif self.path.rstrip("/") in ("/health", "/healthz"):
            self._send(200, {"status": "ok"})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self):
        if self.path.rstrip("/") != "/v1/rerank":
            self._send(404, {"error": "not found"}); return
        try:
            n = int(self.headers.get("Content-Length", 0))
            payload = json.loads(self.rfile.read(n).decode("utf-8"))
            query = payload.get("query") or ""
            documents = payload.get("documents") or []
            if not query or not documents:
                self._send(200, {"results": []}); return
            t = time.time()
            results = rerank(query, documents, top_n=payload.get("top_n"))
            self._send(200, {"model": MODEL_ID, "results": results,
                             "usage": {"latency_ms": int((time.time() - t) * 1000)}})
        except Exception as exc:
            self._send(500, {"error": "%s: %s" % (type(exc).__name__, exc)})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8096)
    ap.add_argument("--host", default="127.0.0.1")
    args = ap.parse_args()
    load_model()
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    print("[gemma-reranker] serving on http://%s:%d/v1/rerank" % (args.host, args.port), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
