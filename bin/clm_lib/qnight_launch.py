"""Admission identity shared by all QNight launchers and the singleton owner."""
import json
import os
import re
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

TOKEN = re.compile(r"[0-9a-f]{32}")


def mint_pass(env, source, *, wall=None, mono=None):
    wall = time.time() if wall is None else wall
    mono = time.monotonic() if mono is None else mono
    token = os.urandom(16).hex()
    return dict(env, QNIGHT_PASS_TOKEN=token, QNIGHT_PASS_SOURCE=source,
                QNIGHT_PASS_ID=time.strftime("%Y%m%dT%H%M%S", time.localtime(wall)) + "-" + token[:8],
                QNIGHT_PASS_SPAWNED_AT=str(wall), QNIGHT_PASS_SPAWNED_MONO=str(mono))


def publish_new(path, data):
    """Publish complete bytes exclusively. A racing publisher cannot replace the name."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(dir=path.parent, prefix=".qnight-publish-")
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temp, path)
    finally:
        os.unlink(temp)


def reserve_pass(env, ledger):
    """Make a recoverable opening record BEFORE publishing the same owner in the lock."""
    token = env.get("QNIGHT_PASS_TOKEN", "")
    if not TOKEN.fullmatch(token):
        raise ValueError("QNIGHT_PASS_TOKEN_INVALID")
    pass_id = env.get("QNIGHT_PASS_ID") or token
    from clm_lib.qnight_accounting import load_book
    directory = ledger / "qnight_pass_results"
    if (directory / (token + ".terminal.json")).exists() or token in load_book(ledger)["applied"]:
        raise ValueError("QNIGHT_PASS_TOKEN_REUSED")
    stamp = datetime.now(timezone.utc)
    epoch = int(stamp.timestamp())
    pid = os.getpid()
    record = dict(token=token, run_id=pass_id, pid=pid, timestamp=stamp.isoformat(),
                  launcher=env.get("QNIGHT_PASS_SOURCE") or "cli", final=False,
                  evidence=dict(current="opening", done=[], owner_key=f"{pid}|{epoch}"))
    try:
        publish_new(directory / (token + ".json"), json.dumps(record).encode("utf-8"))
    except FileExistsError as exc:
        raise ValueError("QNIGHT_PASS_TOKEN_REUSED") from exc
    return epoch
