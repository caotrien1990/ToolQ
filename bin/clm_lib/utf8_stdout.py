"""UTF-8 stdout for bin scripts: ONE rule, reconfigured in place.

`sys.stdout = io.TextIOWrapper(sys.stdout.buffer, ...)` builds a SECOND wrapper
over a buffer the current stream still owns. The moment either wrapper is
dropped -- pytest restoring its capture stream after collection is the common
case -- its finalizer closes the SHARED buffer, and every later write fails with
"ValueError: I/O operation on closed file": pytest reports "no tests ran" for
the whole session. clm_librarian_distill fixed its own copy (room 0309), yet the
swap lived on in 15 other copies, 12 of them at import time, so any test file
importing one of those modules killed the run it was collected in.

reconfigure() changes the existing stream in place: there is no second wrapper
left to finalize, so calling this at import time is as safe as calling it in
__main__. tests/test_room_1809_utf8_stdout_single_rule.py keeps the swap from
coming back.
"""
from __future__ import annotations

import sys


def force_utf8_stdout() -> None:
    """Make sys.stdout encode UTF-8 with errors="replace", in place.

    A no-op when there is no stdout (pythonw) or the object cannot be
    reconfigured (StringIO and other pseudo-streams).
    """
    reconfigure = getattr(sys.stdout, "reconfigure", None)
    if reconfigure is None:
        return
    try:
        reconfigure(encoding="utf-8", errors="replace")
    except (OSError, ValueError):
        pass
