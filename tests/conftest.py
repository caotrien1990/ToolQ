"""Suite boundary: no test may touch the production interactive gate."""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

BIN = Path(__file__).resolve().parents[1] / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

import clm_lib.interactive_hold as _hold  # noqa: E402

_HOLD_ENV = ("CLM_INTERACTIVE_HOLD_TTL_SEC", "CLM_INTERACTIVE_HOLD_POLL_SEC", "CLM_HOLD_YIELD_WAIT_SEC")


@pytest.fixture(autouse=True)
def _isolate_interactive_gate(monkeypatch, tmp_path_factory):
    # Public functions bind path=GATE_PATH at def time, so a default call from any
    # test reaches the LIVE gate: a busy claim there stalls production /query, and a
    # live Ask hold stalls the test. Every read, write and lock goes through these
    # three primitives, so remapping here covers every present and future caller.
    # Bind the primitives directly so pyright sees their real signatures: a rename
    # is then a static error at the hook and an AttributeError here, both loud.
    try:
        real_read, real_write, real_locked = _hold._read, _hold._write, _hold._locked
    except AttributeError as exc:
        raise RuntimeError(f"interactive_hold primitives changed, gate isolation is blind: {exc}") from exc
    live = _hold.GATE_PATH.resolve()
    isolated = []

    def remap(path):
        if Path(path).resolve() != live:
            return path
        if not isolated:
            isolated.append(tmp_path_factory.mktemp("interactive_gate") / live.name)
        return isolated[0]

    monkeypatch.setattr(_hold, "_read", lambda path=_hold.GATE_PATH: real_read(remap(path)))
    monkeypatch.setattr(_hold, "_write", lambda payload, path=_hold.GATE_PATH: real_write(payload, remap(path)))
    monkeypatch.setattr(_hold, "_locked", lambda path, *a, **k: real_locked(remap(path), *a, **k))
    # The operator shell must not change the tally, and monkeypatch.delenv(raising=False)
    # records nothing for an absent key: a test that later writes os.environ directly
    # would leak into every test after it. Snapshot, clear, and restore by hand.
    saved = {key: os.environ.pop(key, None) for key in _HOLD_ENV}
    try:
        yield
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
