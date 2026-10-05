"""Owner-scoped QSleep session gate for the QNight resident.

This gate is separate from qnight_pause.json: that user pause must still stop
QSleep itself and block apply_all. A session may pause the resident while its
own QSleep work proceeds.
"""
import json
import math
import os
import secrets
import tempfile
from pathlib import Path

from qsleep.ledger.process_identity import process_create_time

# claim() writes this source and pause_active() matches it: one constant, so a
# renamed source cannot silently turn a reclaimable claim into a permanent pause.
SESSION_SOURCE = "qsleep_session"


def pid_exists(pid: int) -> bool:
    """Unknown process state is busy; never clear another live owner's gate."""
    try:
        import psutil
        return psutil.pid_exists(pid)
    except Exception:
        return True


def release(path: Path, claim: dict) -> bool:
    """Remove only the exact claim this caller owns."""
    try:
        current = json.loads(path.read_text(encoding="utf-8"))
        if current != claim:
            return False
        path.unlink()
        return True
    except FileNotFoundError:
        return False
    except (OSError, ValueError, TypeError):
        return False


def active(path: Path) -> bool:
    """A corrupt/unknown gate remains blocking; dead or reused owners are reclaimed."""
    try:
        claim = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return False
    except (OSError, ValueError, TypeError):
        return True
    try:
        pid = int(claim["pid"])
        born = float(claim["create_time"])
        token = claim["token"]
        if pid <= 0 or not math.isfinite(born) or born <= 0 or not isinstance(token, str) or not token:
            return True
    except (KeyError, TypeError, ValueError):
        return True
    current = process_create_time(pid)
    if current is not None and abs(current - born) < 0.01:
        return True
    if current is None and pid_exists(pid):
        return True
    # A new owner could replace the claim between inspection and cleanup.
    return not release(path, claim) and path.exists()


def pause_active(path: Path) -> bool:
    """Whether the shared qnight_pause.json still pauses QNight.

    A QSleep session borrows that file (claim) while the running pass drains.
    A hard kill in that window leaves the claim behind, and a bare .exists()
    then parks the resident and refuses every later session until someone
    resumes by hand. Only a claim this module published is reclaimed, through
    active(); every other pause (user, UI, council, ops) and any unreadable
    file keeps blocking.
    """
    try:
        current = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return False
    except (OSError, ValueError, TypeError):
        return True
    if not isinstance(current, dict) or current.get("source") != SESSION_SOURCE:
        return True
    return active(path)


def claim(path: Path) -> dict:
    """Publish a complete gate without replacing an existing owner."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if active(path):
        raise FileExistsError(f"QNight session already owns {path}")
    born = process_create_time(os.getpid())
    if born is None:
        raise RuntimeError("cannot prove QSleep session process identity")
    owner = {"source": SESSION_SOURCE, "pid": os.getpid(),
             "create_time": born, "token": secrets.token_hex(16)}
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="\n", dir=path.parent,
            prefix=".qnight_session.", suffix=".tmp", delete=False
        ) as handle:
            temp_path = Path(handle.name)
            json.dump(owner, handle, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        # Hard link is atomic and exclusive: unlike os.replace it cannot
        # overwrite a pause owned by another session.
        os.link(temp_path, path)
        return owner
    finally:
        if temp_path is not None:
            try:
                temp_path.unlink(missing_ok=True)
            except OSError:
                pass  # The published claim is still valid; cleanup cannot revoke it.
