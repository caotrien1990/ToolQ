"""Handle-bound ingress reads. Watched rows and request bodies never grant roots."""
from __future__ import annotations

import ctypes
from ctypes import wintypes
from contextlib import contextmanager
import json
import os
from pathlib import Path
import stat
from typing import BinaryIO, Iterator

from .config import HOME


class IngestPathError(ValueError):
    """A path or its opened handle failed the ingress boundary."""


def _display_path(path: str) -> str:
    if path.startswith("\\\\?\\UNC\\"):
        path = "\\\\" + path[8:]
    elif path.startswith("\\\\?\\"):
        path = path[4:]
    return os.path.abspath(path)


def _normal(path: str) -> str:
    return os.path.normcase(_display_path(path))


def _roots() -> tuple[str, ...]:
    # This operator-owned file is deliberately independent of watched_folders.
    roots = [str(HOME)]
    config = HOME / "ingest_roots.json"
    try:
        value = json.loads(config.read_text(encoding="utf-8"))
    except FileNotFoundError:
        value = {"roots": []}
    except (OSError, ValueError) as exc:
        raise IngestPathError("INGEST_ROOTS_INVALID") from exc
    extra = value.get("roots") if isinstance(value, dict) else None
    if not isinstance(extra, list) or any(
        not isinstance(p, str) or not os.path.isabs(p) for p in extra
    ):
        raise IngestPathError("INGEST_ROOTS_INVALID")
    roots.extend(extra)
    # Do NOT resolve an allowlisted root through a newly substituted junction.
    return tuple(_normal(root) for root in roots)


def _require_inside(path: str, roots: tuple[str, ...]) -> str:
    path = _normal(path)
    if os.name == "nt" and ":" in os.path.splitdrive(path)[1]:
        raise IngestPathError("INGEST_PATH_REJECTED: alternate data stream")
    if not any(path == root or path.startswith(root.rstrip(os.sep) + os.sep) for root in roots):
        raise IngestPathError("INGEST_PATH_REJECTED: outside allowed roots")
    return path


if os.name == "nt":
    _kernel = getattr(ctypes, "WinDLL")("kernel32", use_last_error=True)
    _create = _kernel.CreateFileW
    _create.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                        wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE)
    _create.restype = wintypes.HANDLE
    _close = _kernel.CloseHandle
    _close.argtypes = (wintypes.HANDLE,)
    _close.restype = wintypes.BOOL
    _final = _kernel.GetFinalPathNameByHandleW
    _final.argtypes = (wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD)
    _final.restype = wintypes.DWORD
    _info = _kernel.GetFileInformationByHandleEx
    _info.argtypes = (wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD)
    _info.restype = wintypes.BOOL
    _file_type = _kernel.GetFileType
    _file_type.argtypes = (wintypes.HANDLE,)
    _file_type.restype = wintypes.DWORD


def _final_path(handle: int) -> str:
    """No path-string fallback: an unverifiable handle is never consumed."""
    if os.name == "nt":
        buf = ctypes.create_unicode_buffer(32768)
        size = _final(handle, buf, len(buf), 0)
        if not size or size >= len(buf):
            raise IngestPathError("INGEST_HANDLE_UNVERIFIABLE")
        return _display_path(buf.value)
    try:
        return _display_path(os.readlink(f"/proc/self/fd/{handle}"))
    except OSError as exc:
        raise IngestPathError("INGEST_HANDLE_UNVERIFIABLE") from exc


def _open_handle(path: str, *, directory: bool) -> int:
    if os.name == "nt":
        # CPython Windows has no O_NOFOLLOW. Follow once, then authorize THIS
        # handle's final path before any content read or directory enumeration.
        handle = _create(path, 0x80000000, 7, None, 3,
                         0x02000000 if directory else 0, None)
        if handle in (None, ctypes.c_void_p(-1).value):
            raise ctypes.WinError(ctypes.get_last_error())
        if _file_type(handle) != 1:  # FILE_TYPE_DISK; reject pipes/devices.
            _close(handle)
            raise IngestPathError("INGEST_PATH_REJECTED: not a disk file")
        attributes = (wintypes.DWORD * 2)()
        if not _info(handle, 9, attributes, ctypes.sizeof(attributes)):
            _close(handle)
            raise IngestPathError("INGEST_HANDLE_UNVERIFIABLE")
        if bool(attributes[0] & 0x10) != directory:
            _close(handle)
            raise IngestPathError("INGEST_PATH_REJECTED: wrong object type")
        return handle
    flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0)
    if directory:
        flags |= getattr(os, "O_DIRECTORY", 0)
    fd = os.open(path, flags)
    if stat.S_ISDIR(os.fstat(fd).st_mode) != directory:
        os.close(fd)
        raise IngestPathError("INGEST_PATH_REJECTED: wrong object type")
    return fd


def _close_handle(handle: int) -> None:
    if os.name == "nt":
        _close(handle)
    else:
        os.close(handle)


@contextmanager
def _verified_handle(path: str | Path, *, directory: bool = False,
                     roots: tuple[str, ...] | None = None):
    # FW-L4: callers that already read the roots pass them down; a direct call
    # still reads once here. The authorization semantics are unchanged.
    if roots is None:
        roots = _roots()
    # A cheap lexical rejection is not the security proof; the handle is.
    requested = _require_inside(os.path.expanduser(str(path)), roots)
    handle = _open_handle(requested, directory=directory)
    try:
        final = _require_inside(_final_path(handle), roots)
        yield handle, final
    finally:
        _close_handle(handle)


@contextmanager
def open_contained(path: str | Path, mode: str = "rb", *,
                   _roots_cache: tuple[str, ...] | None = None) -> Iterator[BinaryIO]:
    """Read from the verified object, never reopen its pathname."""
    if mode != "rb":
        raise ValueError("open_contained only permits rb")
    with _verified_handle(path, roots=_roots_cache) as (handle, _):
        if os.name == "nt":
            import msvcrt
            # Duplicate so the context retains sole ownership of the native handle.
            current = _kernel.GetCurrentProcess
            current.restype = wintypes.HANDLE
            duplicate = _kernel.DuplicateHandle
            duplicate.argtypes = (wintypes.HANDLE, wintypes.HANDLE, wintypes.HANDLE,
                                  ctypes.POINTER(wintypes.HANDLE), wintypes.DWORD,
                                  wintypes.BOOL, wintypes.DWORD)
            duplicate.restype = wintypes.BOOL
            copy = wintypes.HANDLE()
            if not duplicate(current(), handle, current(), ctypes.byref(copy), 0, False, 2):
                raise ctypes.WinError(ctypes.get_last_error())
            try:
                assert copy.value is not None
                fd = msvcrt.open_osfhandle(copy.value, os.O_RDONLY | os.O_BINARY)
            except BaseException:
                _close(copy)
                raise
        else:
            fd = os.dup(handle)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise IngestPathError("INGEST_PATH_REJECTED: not a regular file")
            stream = os.fdopen(fd, "rb")
        except BaseException:
            os.close(fd)
            raise
        with stream:
            yield stream


def capture_contained(path: str | Path, max_bytes: int) -> tuple[bytes, str]:
    # FW-L4: read the operator roots ONCE per capture and pass the tuple down
    # (open_contained -> _verified_handle -> the final provenance check below).
    # Pre-fix _roots() ran twice per file: once inside the handle verification
    # and again here. Same authorization, half the config I/O.
    roots = _roots()
    with open_contained(path, _roots_cache=roots) as stream:
        if os.name == "nt":
            import msvcrt
            handle = msvcrt.get_osfhandle(stream.fileno())
        else:
            handle = stream.fileno()
        # Save handle-derived provenance for durable snapshot authorization.
        final = _final_path(handle)
        _require_inside(final, roots)
        data = stream.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise IngestPathError("INPUT_TOO_LARGE")
    return data, final


def read_contained(path: str | Path, max_bytes: int) -> bytes:
    return capture_contained(path, max_bytes)[0]


def revalidate_snapshot(source_path: str) -> None:
    """Authorize stored provenance only; never use this to authorize a new read.

    Captured bytes are immutable and must survive source deletion. Each new
    filesystem read still requires open_contained and its own handle proof.
    """
    _require_inside(source_path, _roots())


class _DirectoryEntry(ctypes.Structure):
    # FILE_ID_BOTH_DIR_INFO. WCHAR remains Windows-native here.
    _fields_ = [
        ("NextEntryOffset", wintypes.DWORD), ("FileIndex", wintypes.DWORD),
        ("CreationTime", ctypes.c_longlong), ("LastAccessTime", ctypes.c_longlong),
        ("LastWriteTime", ctypes.c_longlong), ("ChangeTime", ctypes.c_longlong),
        ("EndOfFile", ctypes.c_longlong), ("AllocationSize", ctypes.c_longlong),
        ("FileAttributes", wintypes.DWORD), ("FileNameLength", wintypes.DWORD),
        ("EaSize", wintypes.DWORD), ("ShortNameLength", ctypes.c_byte),
        ("ShortName", wintypes.WCHAR * 12), ("FileId", ctypes.c_longlong),
        ("FileName", wintypes.WCHAR * 1),
    ]


def _directory_entries(handle: int) -> Iterator[tuple[str, bool, bool]]:
    if os.name != "nt":
        with os.scandir(handle) as entries:
            for entry in entries:
                yield entry.name, entry.is_dir(follow_symlinks=False), entry.is_symlink()
        return
    buf = ctypes.create_string_buffer(65536)
    restart = True
    while True:
        if not _info(handle, 11 if restart else 10, buf, len(buf)):
            error = ctypes.get_last_error()
            if error == 18:  # ERROR_NO_MORE_FILES
                return
            raise ctypes.WinError(error)
        restart = False
        offset = 0
        while True:
            row = _DirectoryEntry.from_buffer(buf, offset)
            name_offset = offset + _DirectoryEntry.FileName.offset
            if row.FileNameLength % 2 or name_offset + row.FileNameLength > len(buf):
                raise IngestPathError("INGEST_DIRECTORY_UNVERIFIABLE")
            name = ctypes.wstring_at(ctypes.addressof(buf) + name_offset, row.FileNameLength // 2)
            if name not in (".", ".."):
                yield name, bool(row.FileAttributes & 0x10), bool(row.FileAttributes & 0x400)
            step = row.NextEntryOffset
            if not step:
                break
            if step < _DirectoryEntry.FileName.offset or offset + step >= len(buf):
                raise IngestPathError("INGEST_DIRECTORY_UNVERIFIABLE")
            offset += step


@contextmanager
def open_directory_contained(path: str | Path):
    """The directory is enumerated through its verified handle, not scandir(path)."""
    with _verified_handle(path, directory=True) as (handle, final):
        yield handle, Path(final)


def walk_contained(root: str | Path, *, recursive: bool = True, onerror=None, onfiltered=None):
    """os.walk-shaped, prunable traversal; authorize each new directory handle.

    FW-REPARSE: a reparse entry (symlink/junction dir) is a deterministic POLICY
    exclusion, not an I/O error. When onfiltered is given it receives the entry
    Path and the walk never descends it; the entry is recorded as filtered, never
    as a walk error. Callers that pass only onerror keep the legacy behaviour
    (reparse reported through onerror) so out-of-scope callers stay unchanged.
    Genuine OSError / IngestPathError still reach onerror (or raise when absent).
    """
    pending = [Path(root)]
    while pending:
        path = pending.pop()
        try:
            with open_directory_contained(path) as (handle, _):
                dirs, files = [], []
                for name, is_dir, reparse in _directory_entries(handle):
                    if reparse:
                        entry = path / name
                        if onfiltered is not None:
                            onfiltered(entry)
                        elif onerror is not None:
                            onerror(IngestPathError("INGEST_PATH_REJECTED: reparse entry " + str(entry)))
                        continue
                    (dirs if is_dir else files).append(name)
                # Keep the parent handle until the caller consumes its inventory.
                yield str(path), dirs, files
                if recursive:
                    pending.extend(path / name for name in reversed(dirs))
        except (OSError, IngestPathError) as exc:
            if onerror is None:
                raise
            onerror(exc)
