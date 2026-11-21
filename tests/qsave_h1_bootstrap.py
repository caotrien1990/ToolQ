"""H1 bin-only child bootstrap (QSAVE S0 build; content per plan S10(B)).

NOT pytest-collected. Spawned by tests/test_qsave_h1_binonly.py as:
  <venv python> qsave_h1_bootstrap.py --leg <leg> --phase <pre|post> --home <fixture> --copy <copyroot>
cwd = <copyroot>/bin, PYTHONPATH unset. sys.path is filtered to stdlib + DLLs +
<copyroot>/bin ONLY (Room 1809 production-path rationale, script-file form per
plan A4: the -c prelude form stays S6-only).

Real-bind path (plan S10(B), v8 N3-01): import clm_librarian_api from the copied
bin/, then routes_write._bind_api_globals() BEFORE any handler. A bind
RuntimeError is a HARNESS failure (exit 2), never a leg outcome.

Forward-stub (v8 N3-02): routes_write._qagent_forward is replaced in-process
with the three pinned shapes; no H1 leg performs live network I/O to :8092.

Prints ONE JSON line on stdout (last line); exit 0 for leg outcomes (including
escaped exceptions, which are reported, not raised), exit 2 for harness errors.
"""
import argparse
import importlib
import json
import os
import sys
from typing import NoReturn


def _norm(p):
    return os.path.normcase(os.path.normpath(os.path.abspath(p)))


def _inside(child, parent):
    c, p = _norm(child), _norm(parent)
    return c == p or c.startswith(p + os.sep)


def harness_fail(msg) -> NoReturn:
    print(json.dumps({"harness_error": msg}))
    sys.exit(2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--leg", required=True)
    ap.add_argument("--phase", required=True, choices=["pre", "post"])
    ap.add_argument("--home", required=True)
    ap.add_argument("--copy", required=True)
    args = ap.parse_args()
    home, copy = args.home, args.copy
    sot_root = os.environ.get("QSAVE_H1_SOT_ROOT", "")
    if not sot_root:
        harness_fail("QSAVE_H1_SOT_ROOT not passed by parent")

    # --- HOME tripwires (plan S10(B) guardrail 2): unset / EMPTY / outside FAIL LOUDLY.
    env_home = os.environ.get("CLAUDE_MEM_HOME")
    if env_home is None or env_home.strip() == "":
        harness_fail("CLAUDE_MEM_HOME unset or empty (empty falls through to install root, config.py:9)")
    if not _inside(env_home, home):
        harness_fail("CLAUDE_MEM_HOME points outside the fixture: %r" % env_home)

    # --- sys.path filter: stdlib + DLLs + copied bin/ only.
    bin_dir = os.path.join(copy, "bin")
    base = _norm(sys.base_prefix)
    keep = []
    for p in sys.path:
        if not p:
            continue
        n = _norm(p)
        if n == _norm(bin_dir):
            keep.append(p)
        elif n == base or n.startswith(base + os.sep):
            # stdlib + DLLs live under base_prefix; exclude site-packages explicitly.
            if "site-packages" in n:
                continue
            keep.append(p)
    sys.path[:] = keep
    sys.path.insert(0, bin_dir)
    for p in sys.path:
        n = _norm(p)
        r = _norm(sot_root)
        if n == r or n.startswith(r + os.sep):
            harness_fail("SOT root present on filtered sys.path: %r" % p)

    # --- qsleep-unresolvable failing probe (positive control).
    try:
        importlib.import_module("qsleep")
        harness_fail("qsleep IS importable in the child - path filter broken, leg proves nothing")
    except ModuleNotFoundError:
        pass

    # --- real-bind path: import the api module from the copied bin/, then bind.
    try:
        import clm_librarian_api  # noqa: F401  (registers in sys.modules for _active_api_module)
        import clm_lib.routes_write as rw
        rw._bind_api_globals()
    except RuntimeError as exc:
        harness_fail("real-bind RuntimeError (harness failure, not leg failure): %s" % exc)
    except Exception as exc:
        harness_fail("api import failed in child (%s): %s" % (type(exc).__name__, exc))

    # --- guardrail 3: EFFECTIVE HOME + DB_PATH inside the fixture (post-bind).
    import clm_lib.config as cfg
    if not _inside(str(rw.HOME), home):
        harness_fail("effective routes_write.HOME outside fixture: %r" % str(rw.HOME))
    if not _inside(str(cfg.DB_PATH), home):
        harness_fail("effective DB_PATH outside fixture: %r" % str(cfg.DB_PATH))

    # --- forward stub: pinned shapes (plan S10(B)); records every call.
    forward_calls = []

    def _stub_forward(method, path, payload=None, timeout=180.0):
        forward_calls.append({"method": method, "path": path})
        if method == "GET" and path == "/api/v2/status":
            return {"ok": True, "provider": {"configured": True, "model": "stub-model"}}
        if method == "GET" and path.startswith("/api/v2/provider/config?target="):
            return {"ok": True, "provider": {"configured": True, "model": "stub-model",
                                             "base_url": "http://127.0.0.1:8092"}}
        if method == "PUT" and path == "/api/v2/provider/config":
            return {"ok": True}
        harness_fail("unexpected forward call: %s %s" % (method, path))

    rw._qagent_forward = _stub_forward

    token = os.environ.get("CLM_QAGENT_CONTROL_TOKEN", "")
    if len(token) < 32:
        harness_fail("control token missing/short in child env")
    save_body = {"target": "qnight", "model": "stub-model",
                 "base_url": "http://127.0.0.1:8092", "key": token}
    set_body = {"target": "qnight", "backend": "api", "model_id": "stub-model",
                "base_url": "http://127.0.0.1:8092", "api_key": token}

    def drive(name, fn):
        try:
            packet = fn()
            return {"handler": name, "outcome": "returned", "packet": packet}
        except Exception as exc:
            if isinstance(exc, RuntimeError) and "active clm_librarian_api module is not loaded" in str(exc):
                harness_fail("bind RuntimeError inside handler %s (harness failure)" % name)
            return {"handler": name, "outcome": "escaped",
                    "exc_type": type(exc).__name__, "exc_msg": str(exc)[:300],
                    "marked": getattr(exc, "_qsave_exec_phase", False) is True}

    # Order pinned: status -> save -> SET (state mutations of save are visible to SET;
    # expectations in the test table account for this order).
    results = [
        drive("status", lambda: rw.handle_qagent_status({})),
        drive("save", lambda: rw.handle_qagent_save(save_body, control_token=token)),
        drive("set", lambda: rw.handle_qnight_backend(set_body, control_token=token)),
    ]
    print(json.dumps({"leg": args.leg, "phase": args.phase, "results": results,
                      "forward_calls": forward_calls,
                      "effective_home": str(rw.HOME), "effective_db": str(cfg.DB_PATH)}))


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as exc:  # harness-level crash, never a leg outcome
        harness_fail("bootstrap crash (%s): %s" % (type(exc).__name__, exc))
