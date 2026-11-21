"""silent_launch.pyw - windowless launcher for scheduled-task workers.

Runs the worker .ps1 (argv[1]) under powershell.exe with CREATE_NO_WINDOW
so no console is ever allocated for the launch (no visible flash), waits
for it, and propagates the worker's exit code via sys.exit(worker_rc) so
the task's LastTaskResult keeps the meaning it had under the direct
powershell.exe action. One line per invocation (timestamp, target, exit
code) is appended to silent_launch.log beside this file; the append is
fail-open - a logging failure never affects the worker run or the exit
path. Silence in that log at a task's cadence stamp is itself a signal:
the launcher did not run.
"""
import subprocess
import sys
from datetime import datetime
from pathlib import Path

CREATE_NO_WINDOW = 0x08000000


def _log(line):
    try:
        log_path = Path(__file__).resolve().parent / "silent_launch.log"
        with log_path.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except Exception:
        pass


def main():
    worker = sys.argv[1]
    stamp = datetime.now().isoformat(timespec="seconds")
    try:
        rc = subprocess.run(
            [
                "powershell.exe",
                "-NoProfile",
                "-WindowStyle",
                "Hidden",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                worker,
            ],
            creationflags=CREATE_NO_WINDOW,
        ).returncode
    except Exception as exc:
        _log(f"{stamp} target={worker} launch_error={exc!r}")
        return 1
    _log(f"{stamp} target={worker} exit={rc}")
    return rc


if __name__ == "__main__":
    sys.exit(main())
