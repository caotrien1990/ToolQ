"""Private read worker; result/trace IPC only, never an HTTP listener."""
import importlib.util
import json
from pathlib import Path
import socket
import sys
import time

_BIN = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_BIN))
# FIX 2026-09-11: routes_read._active_api_module() searches sys.modules for
# "clm_librarian_api" or "__main__" whose __file__ ends with clm_librarian_api.py.
# In this worker subprocess neither exists, so every _bind_api_globals() call raises
# RuntimeError("active clm_librarian_api module is not loaded"). Importing the module
# and registering it makes all read-route handlers (pre_search, query, ask) work.
import importlib.util as _ilu
_api_spec = _ilu.spec_from_file_location("clm_librarian_api", str(_BIN / "clm_librarian_api.py"))
if _api_spec is None or _api_spec.loader is None:
    raise RuntimeError("cannot load clm_librarian_api")
_api_mod = _ilu.module_from_spec(_api_spec)
sys.modules["clm_librarian_api"] = _api_mod
_api_spec.loader.exec_module(_api_mod)
from clm_lib import retrieval_deadline as deadline
from clm_lib.error_format import err_type_and_tail
try:
    from clm_lib import semantic_snapshot
except ImportError:
    semantic_snapshot = None  # NumPy stays optional for non-semantic routes.


def main():
    port, token, routes_path, endpoint = sys.argv[1:]
    if endpoint not in ("handle_query", "handle_pre_search"):
        raise ValueError("unsupported retrieval endpoint")
    with socket.create_connection(("127.0.0.1", int(port)), timeout=2) as sock:
        sock.sendall(json.dumps({"token": token}).encode() + b"\n")
        module = None
        with sock.makefile("rb") as stream:
            while True:
                # EOF means the owning API closed the channel. Idle workers
                # also expire so a crashed parent cannot leave permanent children.
                sock.settimeout(60)
                try:
                    line = stream.readline(deadline._MAX_WIRE + 1)
                except (OSError, TimeoutError):
                    break
                if not line:
                    break
                if len(line) > deadline._MAX_WIRE:
                    raise ValueError("request too large")
                request = json.loads(line)
                deadline._WORKER_DEADLINE = float(request["deadline"])
                sock.settimeout(max(0.001, deadline._WORKER_DEADLINE - time.monotonic()))
                def emit(value):
                    raw = json.dumps(value, ensure_ascii=False).encode() + b"\n"
                    if len(raw) > deadline._MAX_WIRE:
                        raise ValueError("response too large")
                    sock.sendall(raw)
                deadline._CHECKPOINT = lambda stage, trace, hits: emit(
                    {"kind": "checkpoint", "stage": stage, "trace": trace, "hits": hits})
                if semantic_snapshot is not None:
                    semantic_snapshot._OFFER = request.get("semantic_snapshot")
                try:
                    if module is None:
                        spec = importlib.util.spec_from_file_location("deadline_routes", routes_path)
                        if spec is None or spec.loader is None:
                            raise RuntimeError(f"cannot load {routes_path}")
                        module = importlib.util.module_from_spec(spec)
                        sys.modules[spec.name] = module
                        spec.loader.exec_module(module)
                        init = getattr(module, "_deadline_worker_init", None)
                        if init:
                            init()
                    target = request.get("endpoint", endpoint)
                    if target not in ("handle_query", "handle_pre_search"):
                        raise ValueError("unsupported retrieval endpoint")
                    fn = getattr(module, target)
                    value = getattr(fn, "__wrapped__", fn)(request["body"])
                except Exception as exc:
                    value = {"ok": False, "result": "error", "error_name": type(exc).__name__,
                             "error": err_type_and_tail(exc, 300), "hits": []}
                finally:
                    if semantic_snapshot is not None:
                        semantic_snapshot._OFFER = None
                    deadline._CHECKPOINT = None
                    deadline._WORKER_DEADLINE = None
                emit({"kind": "result", "value": value})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
