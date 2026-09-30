#!/usr/bin/env python3
"""Anh chu dong bat QSleep: PAUSE qnight -> doi qnight nha model -> set mode mid/full -> qsleep -> RESUME qnight (low).
Run: python clm_qsleep_session.py [--mode mid|full] [--qsleep-max N]
"""
import os, sys, time, json, argparse
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ")
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "bin"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import mode_manager as mm
import clm_qnight_runner as runner

LED = HOME / "qsleep" / "ledger"
PAUSE = LED / "qnight_pause.json"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="low", choices=["low"])
    ap.add_argument("--qsleep-max", type=int, default=8)
    args = ap.parse_args()
    PAUSE.write_text(json.dumps({"by": "qsleep_session", "at": time.time()}), encoding="utf-8")
    for _ in range(60):
        if not any((LED / f).exists() for f in ("metadata.running", "dedup.running", "rerank.running", "purge.running")):
            break
        time.sleep(3)
    try:
        print(json.dumps({"set_mode": mm.set_mode(args.mode, "qsleep_session", wait_health=45)}, ensure_ascii=False))
        res = runner.run_qsleep_loop(args.qsleep_max)
        print(json.dumps({"qsleep": res}, ensure_ascii=False))
    finally:
        try:
            mm.set_mode("low", "qsleep_session_end", wait_health=30)
        except Exception:
            pass
        try:
            PAUSE.unlink(missing_ok=True)
        except Exception:
            pass
        print(json.dumps({"resumed": "qnight low, pause cleared"}))


if __name__ == "__main__":
    raise SystemExit(main())
