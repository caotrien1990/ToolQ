"""Wake tokens interrupt resident polling. Pass state and ledgers govern resumption.

Runner launch acknowledgement is a separate handshake tied to singleton ownership.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

from clm_lib.runlock import owner_state

# One wall-clock pass bound for resident supervision and hung singleton recovery.
QNIGHT_PASS_TIMEOUT_SEC = 6 * 60 * 60


def _publish(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    try:
        tmp.write_text(json.dumps(data), encoding="utf-8")
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def resume_token(home: Path) -> str:
    try:
        data = json.loads((home / "qsleep/ledger/qnight_resume.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        return ""
    token = data.get("token") if isinstance(data, dict) else None
    if not isinstance(token, str) or not token:
        raise ValueError("QNIGHT_RESUME_INVALID")
    return token


def request_resume(home: Path) -> str:
    token = uuid.uuid4().hex
    _publish(home / "qsleep/ledger/qnight_resume.json", {"token": token, "requested_at": time.time()})
    return token


def acknowledge_runner(home: Path) -> None:
    """Called only after the runner owns its singleton, never by its launcher."""
    token = os.environ.get("CLM_QNIGHT_LAUNCH_TOKEN", "")
    if token:
        _publish(home / "qsleep/ledger/qnight_launch.json", {"token": token, "pid": os.getpid()})


def _resident_owner(home: Path) -> int | None:
    try:
        raw = (home / "qsleep/ledger/qnight_resident.lock").read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    parts = raw.strip().split("|")
    try:
        pid, epoch = int(parts[0]), float(parts[1])
        if pid <= 0 or epoch <= 0:
            raise ValueError
    except (ValueError, IndexError):
        raise RuntimeError("QNIGHT_RESIDENT_OWNER_UNKNOWN") from None
    state = owner_state(pid, written_at=epoch + 1)
    if state is None:
        raise RuntimeError("QNIGHT_RESIDENT_OWNER_UNKNOWN")
    return pid if state else None


def _spawn(home: Path, code_root: Path, script: str, args: list[str], env: dict):
    child_env = dict(env, CLAUDE_MEM_HOME=str(home))
    ledger = home / "qsleep/ledger"
    ledger.mkdir(parents=True, exist_ok=True)
    # A file cannot deadlock a child on a full PIPE; diagnostics survive an early exit.
    with (ledger / (script + ".launch.log")).open("ab") as log:
        return subprocess.Popen(
            [sys.executable, str(code_root / "qsleep/bin" / script), *args],
            cwd=str(code_root / "qsleep/bin"), env=child_env,
            stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )


def ensure_resident(home: Path, code_root: Path, env: dict) -> dict:
    owner = _resident_owner(home)
    if owner is not None:
        return {"ok": True, "resident_pid": owner, "resident_running": True}
    proc = _spawn(home, code_root, "clm_qnight_resident.py", [], env)
    deadline = time.monotonic() + 2.0
    while True:
        owner = _resident_owner(home)
        if owner is not None:
            return {"ok": True, "resident_pid": owner, "resident_running": True}
        rc = proc.poll()
        if rc is not None:
            return {"ok": False, "error_name": "QNIGHT_RESIDENT_EXITED",
                    "error": "resident exited before singleton acquisition", "returncode": rc}
        if time.monotonic() >= deadline:
            return {"ok": True, "resident_running": False, "resident_launch_pending": True,
                    "resident_pid": proc.pid}
        time.sleep(0.05)


def launch_runner(home: Path, code_root: Path, env: dict, *, skip_qsleep: bool = False) -> dict:
    from clm_lib.qnight_launch import mint_pass
    token = uuid.uuid4().hex
    start = time.monotonic()
    child_env = mint_pass(dict(env, CLM_QNIGHT_LAUNCH_TOKEN=token), "api", mono=start)
    proc = _spawn(home, code_root, "clm_qnight_runner.py",
                  ["--skip-qsleep"] if skip_qsleep else [], child_env)
    deadline = start + 2.0
    while True:
        rc = proc.poll()
        if rc is not None and rc != 0:
            return {"ok": False, "started": False, "error_name": (
                "QNIGHT_ALREADY_RUNNING" if rc == 3 else "QNIGHT_LAUNCH_FAILED"),
                "error": "runner exited before launch confirmation", "returncode": rc}
        try:
            ack = json.loads((home / "qsleep/ledger/qnight_launch.json").read_text(encoding="utf-8"))
        except (FileNotFoundError, ValueError):
            ack = {}
        # Windows venv python.exe is a launcher: the real interpreter has a
        # different PID. The unguessable per-launch token binds its acknowledgement.
        if (isinstance(ack, dict) and ack.get("token") == token
                and type(ack.get("pid")) is int and ack["pid"] > 0):
            return {"ok": True, "started": True, "pid": ack["pid"],
                    "launcher_pid": proc.pid, "launch_id": token}
        if rc is not None:
            return {"ok": False, "started": False, "error_name": "QNIGHT_LAUNCH_UNCONFIRMED",
                    "error": "runner exited without singleton acknowledgement", "returncode": rc}
        if time.monotonic() >= deadline:
            return {"ok": True, "started": False, "launch_pending": True,
                    "pid": proc.pid, "launch_id": token}
        time.sleep(0.05)
