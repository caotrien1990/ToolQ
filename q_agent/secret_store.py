"""Windows-protected, write-only LTNAI secret store (spec 6.2).

- DPAPI (CryptProtectData, current-user scope, UI forbidden) binds the blob to
  the Windows identity that runs the scheduled task.
- The clear key is never returned by any read API and never written to disk,
  logs, or exception messages. Reads expose metadata only:
  {configured, fingerprint, updated_at, decryptable}.
- Atomic replacement: write tmp file then os.replace.
- Best-effort restrictive ACL via icacls (inheritance stripped, owner-only).
"""
from __future__ import annotations

import ctypes
import ctypes.wintypes as wintypes
import datetime
import hashlib
import json
import os
import subprocess
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .config import rollback_on_error
from .errors import QAgentError, SECRET_NOT_CONFIGURED, SECRET_UNDECRYPTABLE

_CRYPTPROTECT_UI_FORBIDDEN = 0x01
# Static application entropy: not a secret, just binds blobs to this store so
# another DPAPI consumer under the same user cannot silently decrypt them.
_ENTROPY = b"q_agent.ltnai.secret.v1"


class _DATA_BLOB(ctypes.Structure):
    _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]


def _blob(data: bytes) -> "_DATA_BLOB":
    buf = ctypes.create_string_buffer(data, len(data))
    return _DATA_BLOB(len(data), ctypes.cast(buf, ctypes.POINTER(ctypes.c_char)))


def _blob_bytes(blob: "_DATA_BLOB") -> bytes:
    try:
        return ctypes.string_at(blob.pbData, blob.cbData)
    finally:
        ctypes.windll.kernel32.LocalFree(blob.pbData)


def _dpapi_protect(data: bytes) -> bytes:
    inp, ent, out = _blob(data), _blob(_ENTROPY), _DATA_BLOB()
    if not ctypes.windll.crypt32.CryptProtectData(
            ctypes.byref(inp), "q_agent-ltnai", ctypes.byref(ent), None, None,
            _CRYPTPROTECT_UI_FORBIDDEN, ctypes.byref(out)):
        raise QAgentError(SECRET_UNDECRYPTABLE, "CryptProtectData failed")
    return _blob_bytes(out)


def _dpapi_unprotect(data: bytes) -> bytes:
    inp, ent, out = _blob(data), _blob(_ENTROPY), _DATA_BLOB()
    if not ctypes.windll.crypt32.CryptUnprotectData(
            ctypes.byref(inp), None, ctypes.byref(ent), None, None,
            _CRYPTPROTECT_UI_FORBIDDEN, ctypes.byref(out)):
        raise QAgentError(
            SECRET_UNDECRYPTABLE,
            "CryptUnprotectData failed (wrong Windows identity or corrupted blob)")
    return _blob_bytes(out)


def _fingerprint(key: str) -> str:
    return "..." + hashlib.sha256(key.encode("utf-8")).hexdigest()[-4:].upper()


class SecretStore:
    """DPAPI-protected secret at <home>/state/ltnai.secret (+ .meta.json)."""

    def __init__(self, home: str | os.PathLike, scope: str = ""):
        self.home = Path(home)
        clean_scope = (scope or "").strip().lower()
        if clean_scope and clean_scope not in ("qnight", "qsleep"):
            raise QAgentError(SECRET_NOT_CONFIGURED, "secret scope must be qnight or qsleep")
        stem = "ltnai.%s" % clean_scope if clean_scope else "ltnai"
        self.path = self.home / "state" / (stem + ".secret")
        self.meta_path = self.home / "state" / (stem + ".secret.meta.json")
        self.scope = clean_scope
        self._lock = threading.RLock()

    def _apply_acl(self, path: Path) -> None:
        """Best effort: strip inheritance, grant only the current user."""
        user = os.environ.get("USERNAME", "")
        if not user:
            return
        try:
            subprocess.run(
                ["icacls", str(path), "/inheritance:r", "/grant:r", f"{user}:F"],
                capture_output=True, timeout=20, check=False)
        except OSError:
            pass  # ACL tightening is defense-in-depth, not a hard dependency

    def protect(self, clear_key: str) -> dict[str, Any]:
        """Encrypt and store the key atomically; return metadata (never the key)."""
        clear_key = (clear_key or "").strip()
        if not clear_key:
            raise QAgentError(SECRET_NOT_CONFIGURED, "empty key submitted")
        with self._lock:
            blob = _dpapi_protect(clear_key.encode("utf-8"))
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".secret.tmp")
            with open(tmp, "wb") as fh:
                fh.write(blob)
            os.replace(tmp, self.path)
            self._apply_acl(self.path)
            meta = {
                "fingerprint": _fingerprint(clear_key),
                "updated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            }
            mtmp = self.meta_path.with_suffix(".meta.tmp")
            mtmp.write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
            os.replace(mtmp, self.meta_path)
            return self.metadata()

    def unprotect(self) -> str:
        """Return the clear key for in-memory use only. Never log the result."""
        with self._lock:
            if not self.path.exists():
                raise QAgentError(SECRET_NOT_CONFIGURED, "no protected key stored")
            return _dpapi_unprotect(self.path.read_bytes()).decode("utf-8")

    def metadata(self) -> dict[str, Any]:
        with self._lock:
            if not self.path.exists():
                return {"configured": False, "fingerprint": None,
                        "updated_at": None, "decryptable": False}
            meta: dict[str, Any] = {}
            if self.meta_path.exists():
                try:
                    meta = json.loads(self.meta_path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    meta = {}
            decryptable = True
            try:
                _dpapi_unprotect(self.path.read_bytes())
            except QAgentError:
                decryptable = False
            return {
                "configured": True,
                "fingerprint": meta.get("fingerprint"),
                "updated_at": meta.get("updated_at"),
                "decryptable": decryptable,
            }

    @contextmanager
    def transaction(self):
        """Hold the store; restore both encrypted files if the body raises.

        Snapshots contain encrypted bytes only, and a restored copy is hardened
        before it is published. This protects in-process failures, not power loss
        or writers in another process.
        """
        with self._lock, rollback_on_error((self.path, self.meta_path), harden=self._apply_acl):
            yield

    @contextmanager
    def deletion(self):
        """Delete with exception rollback while the caller commits its config."""
        with self.transaction():
            existed = self.path.exists()
            for path in (self.path, self.meta_path):
                path.unlink(missing_ok=True)
            yield existed

    def delete(self) -> bool:
        with self.deletion() as existed:
            return existed
