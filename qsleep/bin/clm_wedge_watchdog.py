#!/usr/bin/env python3
"""Legacy wedge watchdog (OPT-IN via QWEDGE_WATCHDOG=1).
When enabled, two failed completion probes may recover the verified Qwen owner in low mode.
Run: python clm_wedge_watchdog.py [--once]
"""
import json, os, sys, time, urllib.request
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[2])
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "bin"))
from clm_lib.error_format import err_type_and_tail
import mode_manager as mm
from _qbackend_shim import require_local  # noqa: E402

URL = "http://127.0.0.1:8088/v1/chat/completions"
LOG = HOME / "qsleep" / "ledger" / "wedge_watchdog.log"
POLL = 60
PING_TIMEOUT = 25


def _watchdog_enabled() -> bool:
    """Legacy kill/reroute path is inert unless an operator explicitly opts in."""
    return os.environ.get("QWEDGE_WATCHDOG", "").strip().lower() in ("1", "on", "true")


def _log(msg):
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write("[%s] %s%s" % (time.strftime("%H:%M:%S"), msg, chr(10)))
    except Exception:
        pass


def ping(timeout=None):
    require_local("wedge", url_override=URL)
    body = json.dumps({"model": "q", "messages": [{"role": "user", "content": "ok"}],
                       "max_tokens": 2, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    try:
        import sys as _sys
        from pathlib import Path as _DeadlinePath
        _here = str(_DeadlinePath(__file__).resolve().parent)
        if _here not in _sys.path:
            _sys.path.insert(0, _here)
        from _http_deadline import read_bounded, urlopen_deadline
        probe_timeout = PING_TIMEOUT if timeout is None else timeout
        deadline = time.monotonic() + float(probe_timeout)
        req = urllib.request.Request(URL, data=body,
            headers={"Content-Type": "application/json"}, method="POST")
        with urlopen_deadline(req, deadline) as resp:
            read_bounded(resp, deadline, 8 * 1024 * 1024, "WEDGE_PING_INVALID")
        return True
    except Exception:
        return False


def cycle():
    if not _watchdog_enabled():
        return "disabled"
    if not mm.llama_alive() or not mm.job_running():
        return "idle"
    if ping():
        return "ok"
    if ping():
        return "ok"
    cur = (mm.read_mode() or {}).get("mode")
    target = "low"
    _log("WEDGE detected (mode=%s) -> recover %s" % (cur, target))
    try:
        stopped = mm.kill_llama_checked()
        if not stopped.get("ok"):
            _log("recovery refused: %s" % str(stopped.get("error_name") or "unknown"))
            return "refused"
        mm.write_mode(target, "wedge_watchdog")
        mm.start_llama_mode(target)
        _log("recovered in %s mode (restart)" % target)
    except Exception as e:
        _log("recovery err: %s" % err_type_and_tail(e, 80))
        return "error"
    return "recovered"


def main():
    if not _watchdog_enabled():
        if "--once" in sys.argv:
            print(json.dumps({"cycle": "disabled", "enabled": False}))
        else:
            _log("wedge-watchdog disabled; set QWEDGE_WATCHDOG=1 to opt in")
        return 0
    if "--once" in sys.argv:
        print(json.dumps({"cycle": cycle(), "llama": mm.llama_alive(), "job": mm.job_running()}))
        return 0
    _log("wedge-watchdog start (poll %ss)" % POLL)
    while True:
        try:
            cycle()
        except Exception as e:
            _log("loop err: %s" % err_type_and_tail(e, 80))
        time.sleep(POLL)


if __name__ == "__main__":
    raise SystemExit(main())
