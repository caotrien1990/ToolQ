#!/usr/bin/env python3
"""Wedge-watchdog: khi co job chay + llama nghet (completion timeout 2 lan) -> downshift mid (kill+restart),
bypass job_running guard (vi job dang ket tren model nghet). Bat ca GPG giat VRAM SAU khi load.
Run: python clm_wedge_watchdog.py [--once]
"""
import json, os, sys, time, urllib.request
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ")
sys.path.insert(0, str(HOME / "bin"))
import mode_manager as mm

URL = os.environ.get("QSLEEP_MODEL_URL", "http://127.0.0.1:8188/v1/chat/completions")
LOG = HOME / "qsleep" / "ledger" / "wedge_watchdog.log"
POLL = 60
PING_TIMEOUT = 25


def _log(msg):
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write("[%s] %s%s" % (time.strftime("%H:%M:%S"), msg, chr(10)))
    except Exception:
        pass


def ping():
    body = json.dumps({"model": "q", "messages": [{"role": "user", "content": "ok"}],
                       "max_tokens": 2, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    try:
        urllib.request.urlopen(urllib.request.Request(URL, data=body,
            headers={"Content-Type": "application/json"}, method="POST"), timeout=PING_TIMEOUT).read()
        return True
    except Exception:
        return False


def cycle():
    if not mm.llama_alive() or not mm.job_running():
        return "idle"
    if ping():
        return "ok"
    if ping():
        return "ok"
    cur = (mm.read_mode() or {}).get("mode")
    _log("WEDGE detected (mode=%s) -> downshift mid" % cur)
    try:
        mm.kill_llama()
        mm.write_mode("mid", "wedge_watchdog")
        mm.start_llama_mode("mid")
        _log("downshifted to mid (restart)")
    except Exception as e:
        _log("downshift err: %s" % str(e)[:80])
    return "downshifted"


def main():
    if "--once" in sys.argv:
        print(json.dumps({"cycle": cycle(), "llama": mm.llama_alive(), "job": mm.job_running()}))
        return
    _log("wedge-watchdog start (poll %ss)" % POLL)
    while True:
        try:
            cycle()
        except Exception as e:
            _log("loop err: %s" % str(e)[:80])
        time.sleep(POLL)


if __name__ == "__main__":
    raise SystemExit(main())
