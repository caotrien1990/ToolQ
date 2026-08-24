# pyright: reportOptionalCall=false, reportIncompatibleMethodOverride=false
"""Local CPU cross-encoder reranker service for ToolQ (bge-reranker-v2-m3).

Serves an OpenAI-style /v1/rerank endpoint compatible with the existing
clm_lib.rerank client (which talks to a llama.cpp reranker at /v1/rerank and
reads results[].relevance_score). Purely LOCAL (transformers + torch CPU) so it
has none of the LTNAI cloud reliability problems -- the whole point of the pivot.

Run:  py -3.12 bge_reranker_server.py [--port 8093]
"""
import argparse, json, os, queue, threading, time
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

# --- Anh 2026-08-10: chong thread-leak (truoc day ThreadingHTTPServer unbounded +
# rerank() serial-lock -> thread block cho lock tich tu vo han -> pid leak ~59,590 threads
# lam can thread ca may). Bounded admission + acquire-timeout (503 khi busy) + socket
# timeout + daemon_threads dam bao thread luon giai phong, khong tich tu.
_MAX_INFLIGHT = int(os.environ.get("BGE_RERANK_MAX_INFLIGHT", "24"))
_ADMIT_TIMEOUT = float(os.environ.get("BGE_RERANK_ADMIT_TIMEOUT", "8"))
_SOCKET_TIMEOUT = float(os.environ.get("BGE_RERANK_SOCKET_TIMEOUT", "30"))
# Fix-ZP: tran cho _run_on_worker doi worker. Phai LON HON thoi gian mot batch
# inference dai nhat, va nho hon _SOCKET_TIMEOUT*... khong can - client se tu
# timeout truoc. Mac dinh 120s cho 1 batch 64 doc tren CPU.
_WORKER_TIMEOUT = float(os.environ.get("BGE_RERANK_WORKER_TIMEOUT", "120"))
_admit = threading.BoundedSemaphore(_MAX_INFLIGHT)


def load_model():
    global _tok, _model, _device
    # Fix-ZM 2026-08-22 (tran cua Anh: CPU <=20%, VRAM 2-4GB).
    # (1) device: GIU CPU ngay ca khi co CUDA. `torch.cuda.is_available()` tren may
    #     nay tra True, nen dong cu se tu dong .half().to("cuda") va an them VRAM -
    #     dung luc :8088 qwen + :8089 embed + :8094 sparse da chiem ~6.2/16.3 GB.
    #     Comment trong start_bge_reranker.bat da ghi ro y dinh "reranker chay CPU de
    #     GIU VRAM dedicated cho Adobe/media", nhung code lai khong ep - chi tinh co
    #     la log hien device=cpu. Ep bang env CLM_RERANK_DEVICE, default cpu.
    # (2) threads: dong cu `set_num_threads(os.cpu_count())` = 28 luong tren may 28
    #     logical CPU = 100% CPU moi lan rerank, pha thang tran 20%. Da do: 28 thread
    #     "wait:Unknown" trong pid 8248 dung la pool OpenMP nay. 20% cua 28 = 5.6 ->
    #     lay 4 cho khop voi llama (:8089 dung --threads 4, do duoc "n_threads = 4 / 28").
    #     set_num_interop_threads phai goi TRUOC moi op song song, va se nem neu goi
    #     lan hai -> boc try/except de khong lam chet load_model.
    _device = os.environ.get("CLM_RERANK_DEVICE", "cpu").strip().lower()
    if _device == "cuda" and not torch.cuda.is_available():
        _device = "cpu"
    _nthr = max(1, int(os.environ.get("CLM_RERANK_THREADS", "4")))
    torch.set_num_threads(_nthr)
    try:
        torch.set_num_interop_threads(1)
    except Exception:
        pass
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
    scores = _run_on_worker(query, documents)
    ranked = sorted(enumerate(scores), key=lambda x: x[1], reverse=True)
    if top_n is not None:
        ranked = ranked[:top_n]
    return [{"index": i, "relevance_score": float(s)} for i, s in ranked]


# Fix-ZP 2026-08-22: RO RI THREAD - do duoc, khong phai suy dien.
# Trieu chung: pid 33540 tang DUNG +3 thread moi request /v1/rerank, tuyet doi
# tuyen tinh (56 -> 86 -> 116 -> 146 -> 176 sau 40 request) va KHONG bao gio thu
# hoi, ke ca sau 40s nghi. Do la nguon cua 2296 thread thay luc dau phien.
# Tach duong: 10 x GET /health -> +0 thread (HTTP handler SACH), 10 x POST
# /v1/rerank -> +30. Vay ro ri o INFERENCE, khong o HTTP.
# Chung minh doc lap (torchthr.py, cung interpreter py-3.12): tao 10 thread, moi
# thread goi torch mot lan roi CHET -> 14 -> 44 thread, +3 moi thread da chet.
# Tuc torch dung pool intra-op RIENG cho tung thread goi lan dau va khong thu hoi
# khi thread do ket thuc. ThreadingHTTPServer sinh 1 thread MOI cho MOI request,
# nen so thread tang vinh vien - khong phai loi logic cua file nay.
# Cach chua: don TOAN BO inference vao MOT worker thread duy nhat, nen torch chi
# dung mot pool. Khong doi ngu nghia: rerank() truoc day da chay tuan tu duoi
# _lock roi, va mandate cua Anh la "chi chay tuan tu tung step 1 luc".
# _admit/503 backpressure o do_POST giu nguyen, nen qua tai van bi chan som.
_jobs = queue.Queue()


def _worker_loop():
    while True:
        job = _jobs.get()
        if job is None:
            return
        query, documents, box, done = job
        try:
            box.append(("ok", _score_pairs(query, documents)))
        except BaseException as exc:      # tra loi ve dung request, worker khong chet
            box.append(("err", exc))
        finally:
            done.set()


_worker = threading.Thread(target=_worker_loop, name="rerank-worker", daemon=True)
_worker.start()


def _run_on_worker(query, documents):
    box, done = [], threading.Event()
    _jobs.put((query, documents, box, done))
    if not done.wait(timeout=_WORKER_TIMEOUT):
        raise TimeoutError("rerank worker qua %ds" % _WORKER_TIMEOUT)
    kind, val = box[0]
    if kind == "err":
        raise val
    return val


class Handler(BaseHTTPRequestHandler):
    timeout = _SOCKET_TIMEOUT  # socket timeout: hung/slow connections release the thread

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
        # Bounded admission: cap in-flight so request threads never pile up unbounded
        # waiting on the serial model _lock. Beyond capacity -> fast 503 (backpressure).
        if not _admit.acquire(timeout=_ADMIT_TIMEOUT):
            self._send(503, {"error": "reranker busy (max inflight %d reached)" % _MAX_INFLIGHT})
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
        finally:
            _admit.release()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8093)
    ap.add_argument("--host", default="127.0.0.1")
    args = ap.parse_args()
    load_model()
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    srv.daemon_threads = True  # request threads never block shutdown / accumulate as non-daemon
    print("[bge-reranker] serving on http://%s:%d/v1/rerank" % (args.host, args.port), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
