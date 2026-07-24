#!/usr/bin/env python3
"""Qnight RESIDENT daemon: luon chay (khong hen gio). Co data -> qbackend distill -> qnight enrich (low) -> query toi uu.
Tu PAUSE khi QSleep chay (qnight_pause.json / qsleep.lock / job_running); tu RESUME khi qsleep xong/qwake/qpause.
Run: python clm_qnight_resident.py [--once]  (singleton, onlogon)
"""
import os, sys, time, json, sqlite3, subprocess
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ")
sys.path.insert(0, str(HOME / "bin"))
try:
    import mode_manager as mm
except Exception:
    mm = None

LED = HOME / "qsleep" / "ledger"
LOCK = LED / "qnight_resident.lock"
PAUSE = LED / "qnight_pause.json"
QSLOCK = LED / "qsleep.lock"
LOG = LED / "qnight_resident.log"
RUNNER = HOME / "qsleep" / "bin" / "clm_qnight_runner.py"
DB = str(HOME / "librarian.db")
PY = sys.executable
POLL = 90


def _log(m):
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write("[%s] %s%s" % (time.strftime("%H:%M:%S"), m, chr(10)))
    except Exception:
        pass


def singleton():
    LED.mkdir(parents=True, exist_ok=True)
    for _ in range(2):
        try:
            fd = os.open(str(LOCK), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, str(os.getpid()).encode())
            os.close(fd)
            return True
        except FileExistsError:
            try:
                pid = int(LOCK.read_text().strip())
                os.kill(pid, 0)
                return False
            except (ValueError, OSError):
                try:
                    LOCK.unlink()
                except OSError:
                    return False
    return False


def qsleep_active():
    return QSLOCK.exists() or PAUSE.exists()


def has_work():
    try:
        c = sqlite3.connect(DB, timeout=20)
        n = c.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE COALESCE(deleted_at,'')='' "
            "AND (confidence<0.9 OR COALESCE(tags,'[]')='[]' OR subject IS NULL OR subject='general') "
            "AND id NOT IN (SELECT json_extract(payload_json,'$.target_id') FROM review_queue "
            "  WHERE candidate_type='metadata_enrich' AND status IN ('pending','applying','applied'))").fetchone()[0]
        c.close()
        return n > 0
    except Exception:
        return False


def run_qnight_low():
    try:
        subprocess.run([PY, str(RUNNER), "--gpu-mode", "low", "--skip-qsleep", "--qsleep-max", "0"],
                       cwd=str(RUNNER.parent), timeout=7200)
    except Exception as e:
        _log("qnight run err: %s" % str(e)[:80])


def cycle():
    if qsleep_active():
        return "paused(qsleep)"
    if mm and mm.job_running():
        return "paused(job)"
    if has_work():
        _log("work found -> qnight low pass")
        run_qnight_low()
        return "ran"
    return "idle"


def main():
    if "--once" in sys.argv:
        print(json.dumps({"cycle": cycle(), "qsleep_active": qsleep_active(), "has_work": has_work()}))
        return
    if not singleton():
        print("another qnight resident running; exit")
        return
    _log("qnight resident start (poll %ss)" % POLL)
    try:
        while True:
            try:
                cycle()
            except Exception as e:
                _log("loop err: %s" % str(e)[:80])
            time.sleep(POLL)
    finally:
        try:
            LOCK.unlink(missing_ok=True)
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
