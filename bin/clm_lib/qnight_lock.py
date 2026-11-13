"""Publish QNight locks whole and retain inode-bound evidence for corrupt records."""
import atexit
from contextlib import contextmanager
import errno
import json
import os
from pathlib import Path
import re
import uuid

from clm_lib.qnight_launch import publish_new


@contextmanager
def _publication_guard(path):
    # The kernel releases this short admission mutex even on taskkill. Never unlink it.
    with path.with_suffix(".admission").open("a+b") as guard:
        guard.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(guard.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise
            yield False
            return
        yield True


def witnessed_owner(path):
    """A hard link binds the owner encoded in its name to THIS file, even if truncated."""
    path = Path(path)
    for witness in path.parent.glob(path.name + ".owner.*"):
        match = re.fullmatch(r"([1-9]\d*)\.(\d+)\.([0-9a-f]{32})", witness.name[len(path.name + ".owner."):])
        if match:
            try:
                if path.samefile(witness):
                    return int(match[1]), int(match[2]), witness
            except FileNotFoundError:
                continue
    return None


def acquire(path, epoch, *, alive, audit):
    path = Path(path)
    key = f"{os.getpid()}|{epoch}"
    with _publication_guard(path) as admitted:
        if not admitted:
            return None
        try:
            raw = path.read_bytes()
        except FileNotFoundError:
            raw = None
        if raw is not None:
            evidence = witnessed_owner(path)
            match = re.fullmatch(rb"([1-9]\d*)(?:\|(\d+))?", raw.strip())
            if evidence:
                pid, stamp, witness = evidence
            elif match:
                pid, stamp = int(match[1]), int(match[2]) if match[2] else None
                witness = None
            else:
                audit("RECLAIM-ABORT QNIGHT_LOCK_OPERATOR_REQUIRED identity unavailable")
                return None
            if alive(pid, stamp):
                audit(f"SKIP live-lock pid={pid}")
                return None
            if evidence and raw.strip() != f"{pid}|{stamp}".encode("ascii"):
                saved = path.with_name(path.name + ".corrupt." + uuid.uuid4().hex)
                manifest = dict(original=str(path), quarantine=str(saved),
                                owner_key=f"{pid}|{stamp}", observer_key=key,
                                witness=str(witness), action="quarantine_dead_owner")
                publish_new(Path(str(saved) + ".json"), json.dumps(manifest).encode("utf-8"))
                path.rename(saved)
                audit(f"QUARANTINE dead owner={pid}|{stamp} evidence={saved.name}")
            else:
                path.unlink()
                audit(f"RECLAIM dead-lock pid={pid}")
            if witness is not None:
                witness.unlink(missing_ok=True)
        witness = path.with_name(f"{path.name}.owner.{os.getpid()}.{epoch}.{uuid.uuid4().hex}")
        publish_new(witness, key.encode("ascii"))
        try:
            os.link(witness, path)
        except FileExistsError:
            witness.unlink()
            return None
        except OSError:
            witness.unlink()
            raise

    def release():
        try:
            if path.samefile(witness):
                path.unlink()
        except FileNotFoundError:
            pass
        finally:
            witness.unlink(missing_ok=True)

    atexit.register(release)
    audit("ACQUIRED")
    return str(path)
