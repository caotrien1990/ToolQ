"""SP-3.3 shared stage-record helpers (leaf module, stdlib only).

Three durable JSONL streams live under ``<base>/qsleep/ledger/``:
``graph_stage_records.jsonl`` (written via :func:`emit_graph_record`),
``query_trace_records.jsonl`` and ``cluster_stage_records.jsonl``
(written by their owning components through :func:`append_line` /
:func:`append_lines`).

Every write is failure-isolated: a broken ledger path must never break
the request path that produced the record, so appends return ``False``
instead of raising for any ``Exception``. A ``BaseException`` escaping
the write/flush phase first runs the invalidation cleanup for the entry
(discard, never flush) and then propagates, matching the original
contract's propagation.

Write mechanism (SP-3.3-FIX, design draft v4.6): one persistent append
handle per ledger path per process, flushed after every call. Handles
are keyed by path string (``normcase(abspath(fspath(path)))``), so two
spellings of one physical file would yield two entries; in-repo call
sites build each stream's path from a single expression in exactly one
place, so one logical stream always produces one string. The query
stream is written by exactly one process (the API process, sampler
singleton); the graph stream likewise lives in the API process only.
"""
from __future__ import annotations

import atexit
import json
import os
import threading
from pathlib import Path

CAP_DAILY = 2000
MAX_RECORD_BYTES = 32768

_LEDGER_OVERRIDE = os.environ.get("CLM_SP33_LEDGER_DIR") or None
_GRAPH_RECORDS_OFF = os.environ.get("CLM_SP33_GRAPH_RECORDS") == "0"


def ledger_dir(base_dir) -> Path | None:
    """Resolve the ledger directory; the env override wins over base_dir."""
    if _LEDGER_OVERRIDE:
        return Path(_LEDGER_OVERRIDE)
    if not base_dir:
        return None
    return Path(base_dir) / "qsleep" / "ledger"


class _Entry:
    """One registered persistent handle: wrapper, its raw stream, lock.

    ``raw`` is the raw stream captured once at creation (from
    ``handle.buffer.raw``); it is the only discard target on the
    invalidation path. Tests substitute ``handle`` / ``raw`` on a
    registered entry through this seam.
    """

    __slots__ = ("handle", "raw", "lock")

    def __init__(self, handle, raw):
        self.handle = handle
        self.raw = raw
        self.lock = threading.Lock()


_HANDLES: dict[str, _Entry] = {}
_CLOSING: set[str] = set()
_REGISTRY_LOCK = threading.Lock()
_CLOSING_COND = threading.Condition(_REGISTRY_LOCK)


def _discard_handle_quietly(handle) -> None:
    """Discard-close a not-yet-registered handle via its raw stream.

    The raw stream is captured from the handle at this moment (no entry
    exists yet); the wrapper is never flushed and never closed, and
    ``detach()`` is never used (it flushes first). Errors suppressed.
    """
    try:
        raw = handle.buffer.raw
    except Exception:
        return
    try:
        raw.close()
    except Exception:
        pass


def _invalidate_locked(key: str, entry: _Entry) -> None:
    """D-3 invalidation; the caller holds ``entry.lock`` throughout.

    (a) Identity-checked deregistration under the registry lock: only
    the entry that is still registered for ``key`` is removed, so a
    stale failure never deregisters a newer entry. (b) Discard-close of
    ``entry.raw`` with errors suppressed: buffered bytes can never
    reach the file once the raw stream is closed, and are never flushed
    by this path. Each step is individually ``Exception``-suppressed; a
    ``BaseException`` inside a step aborts the cleanup at that step and
    propagates (the nested case of D-2 step (3)).
    """
    try:
        with _REGISTRY_LOCK:
            if _HANDLES.get(key) is entry:
                del _HANDLES[key]
    except Exception:
        pass
    try:
        entry.raw.close()
    except Exception:
        pass


def _get_or_create(key: str, path) -> _Entry | None:
    """Return the registered entry for ``key``, creating it if needed.

    Creation runs under the registry lock and contains exactly: the
    closing-barrier wait, mkdir, open, and the D-7 torn-tail check /
    repair, all before the entry is published. An ``Exception`` during
    creation registers nothing, discard-closes any partial handle, and
    returns ``None``; a ``BaseException`` discard-closes the partial
    handle and then propagates.
    """
    p = Path(os.fspath(path))
    handle = None
    with _CLOSING_COND:
        while True:
            entry = _HANDLES.get(key)
            if entry is not None:
                return entry
            if key not in _CLOSING:
                break
            _CLOSING_COND.wait()
        try:
            p.parent.mkdir(parents=True, exist_ok=True)
            handle = open(p, "a", encoding="utf-8")
            raw = getattr(handle.buffer, "raw")  # runtime buffer is a BufferedWriter; typeshed's _WrappedBuffer omits .raw
            # D-7: terminate a torn tail before this entry's first write.
            needs_repair = False
            with open(p, "rb") as check:
                check.seek(0, os.SEEK_END)
                if check.tell() > 0:
                    check.seek(-1, os.SEEK_END)
                    needs_repair = check.read(1) != b"\n"
            if needs_repair:
                handle.write("\n")
                handle.flush()
            entry = _Entry(handle, raw)
            _HANDLES[key] = entry
            handle = None  # ownership transferred to the entry
            return entry
        except Exception:
            if handle is not None:
                _discard_handle_quietly(handle)
            return None
        except BaseException:
            if handle is not None:
                _discard_handle_quietly(handle)
            raise


def _append_text(path, text: str) -> bool:
    """D-2 steps (2)-(3): get-or-create, then write loop + flush."""
    try:
        key = os.path.normcase(os.path.abspath(os.fspath(path)))
    except Exception:
        return False
    entry = _get_or_create(key, path)
    if entry is None:
        return False
    with entry.lock:
        fh = entry.handle
        try:
            remaining = text
            while remaining:
                n = fh.write(remaining)
                if n is None or n <= 0 or n > len(remaining):
                    raise OSError("stage record write made no progress")
                remaining = remaining[n:]
            fh.flush()
        except Exception:
            _invalidate_locked(key, entry)
            return False
        except BaseException:
            # D-delta guard: D-3 cleanup first, then re-raise.
            _invalidate_locked(key, entry)
            raise
    return True


def append_line(path, obj) -> bool:
    try:
        text = json.dumps(obj, ensure_ascii=False) + "\n"
    except Exception:
        return False
    return _append_text(path, text)


def append_lines(path, objs) -> bool:
    try:
        objs = list(objs)
    except Exception:
        return False
    if not objs:
        return True
    try:
        text = "".join(json.dumps(obj, ensure_ascii=False) + "\n" for obj in objs)
    except Exception:
        return False
    return _append_text(path, text)


def _unmark(key: str) -> None:
    with _CLOSING_COND:
        _CLOSING.discard(key)
        _CLOSING_COND.notify_all()


def close_all() -> None:
    """Close every registered handle; idempotent; reopen is lazy.

    Snapshot, clear, and marking of the snapshotted keys in ``_CLOSING``
    happen in one registry hold, so no creation for a snapshotted key
    can slip between the clear and the mark; creations for those keys
    wait on the closing barrier until their key's close completes and
    is unmarked (per key, as each close completes). Each entry is
    closed under its own lock (a normal wrapper close, errors
    suppressed). If a ``BaseException`` escapes an entry's close, it is
    recorded, every not-yet-closed entry is discard-abandoned (raw
    close under its entry lock, never flushed), every marked key is
    unmarked exactly once, and only then does the recorded exception
    propagate.
    """
    with _CLOSING_COND:
        entries = list(_HANDLES.items())
        _HANDLES.clear()
        for key, _entry in entries:
            _CLOSING.add(key)
    recorded: BaseException | None = None
    idx = 0
    while idx < len(entries):
        key, entry = entries[idx]
        idx += 1
        try:
            with entry.lock:
                try:
                    entry.handle.close()
                except Exception:
                    pass
        except BaseException as exc:
            recorded = exc
            while idx < len(entries):
                k2, e2 = entries[idx]
                idx += 1
                try:
                    with e2.lock:
                        try:
                            e2.raw.close()
                        except Exception:
                            pass
                finally:
                    _unmark(k2)
            break
        finally:
            _unmark(key)
    if recorded is not None:
        raise recorded


atexit.register(close_all)


def emit_graph_record(base_dir, record) -> bool:
    if _GRAPH_RECORDS_OFF:
        return False
    directory = ledger_dir(base_dir)
    if directory is None:
        return False
    return append_line(directory / "graph_stage_records.jsonl", record)


def reduce_trace(trace) -> dict:
    """Compact a retrieval trace so a sampled record fits MAX_RECORD_BYTES."""
    if not isinstance(trace, dict):
        return {"stage_ms": {}, "channels": {},
                "deadline_events_count": 0, "query_budget_ms": None}
    events = trace.get("deadline_events")
    return {
        "stage_ms": trace.get("stage_ms") if isinstance(trace.get("stage_ms"), dict) else {},
        "channels": trace.get("channels") if isinstance(trace.get("channels"), dict) else {},
        "deadline_events_count": len(events) if isinstance(events, list) else 0,
        "query_budget_ms": trace.get("query_budget_ms"),
    }
