"""QSleep Phase 0 — file-based lease manager for cluster processing.

Manages per-cluster leases via .lease JSON files in
ledger_dir/cluster_leases/ and updates clusters_manifest.jsonl
(append-only).  Stdlib only.
"""

from __future__ import annotations

import json
import math
import os
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional


def _open_reclaim(path: Path) -> int:
    # Windows deletes O_TEMPORARY on last close, including abnormal process exit.
    # Keep the legacy marker name visible while held so older workers still wait.
    return os.open(str(path), os.O_RDWR | os.O_CREAT | os.O_EXCL | getattr(os, "O_TEMPORARY", 0), 0o600)


def _close_reclaim(fd: int, path: Path) -> None:
    os.close(fd)
    if not getattr(os, "O_TEMPORARY", 0):
        path.unlink(missing_ok=True)
    # Never unlink again on Windows: a successor may already hold a new marker.


class LeaseManager:
    """File-based lease manager.

    Each lease is a .lease JSON file in ``<ledger_dir>/cluster_leases/``.
    ``clusters_manifest.jsonl`` tracks every state transition (append-only).

    Parameters
    ----------
    ledger_dir : str
        Root directory for lease files and manifest.  **Not** hardcoded to
        [Q:P] — caller chooses.
    """

    LEASE_EXT = ".lease"
    LEASES_DIR = "cluster_leases"
    MANIFEST = "clusters_manifest.jsonl"
    # Fix-Z 2026-08-21: tran cho manifest append-only. 32 MB x (1 hien tai + 2
    # backup) = toi da ~96 MB thay vi 311 MB va tang mai. 0 = tat rotation.
    MANIFEST_MAX_BYTES = 32 * 1024 * 1024
    MANIFEST_BACKUPS = 2

    def __init__(self, ledger_dir: str) -> None:
        self._root = Path(ledger_dir)
        self._leases_dir = self._root / self.LEASES_DIR
        self._manifest_path = self._root / self.MANIFEST
        self._leases_dir.mkdir(parents=True, exist_ok=True)
        self._owned: Dict[str, str] = {}

    # ── path helpers ───────────────────────────────────────────────────

    def _lease_path(self, cluster_id: str) -> Path:
        if (not isinstance(cluster_id, str) or not cluster_id or len(cluster_id) > 180
                or cluster_id in {".", ".."} or cluster_id.rstrip(". ") != cluster_id
                or any(ch in cluster_id for ch in '/\\:<>"|?*\0')):
            raise ValueError("invalid cluster_id")
        return self._leases_dir / f"{cluster_id}{self.LEASE_EXT}"

    def _lease_data(self, cluster_id: str, run_id: str,
                    ttl: int) -> Dict[str, Any]:
        pid = os.getpid()
        probe = _process_guard()._birth_probe()
        now = time.time()
        return {
            "cluster_id": cluster_id,
            "status": "leased",
            "leased_at": now,
            "ttl": ttl,
            "run_id": run_id,
            "worker": "comc",
            "pid": pid,
            "create_time": probe(pid) if probe is not None else None,
            "owner_written_at": now,
        }

    def _create_lease_exclusive(self, cluster_id: str, run_id: str,
                                ttl: int) -> Optional[Dict[str, Any]]:
        if not isinstance(run_id, str) or not run_id.strip():
            raise ValueError("run_id must be non-empty text")
        if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or not math.isfinite(ttl):
            raise ValueError("ttl must be finite seconds")
        data = self._lease_data(cluster_id, run_id, ttl)
        path = self._lease_path(cluster_id)
        # Publish complete JSON with no-replace semantics, never an empty placeholder.
        temporary = path.with_name("." + path.name + "." + uuid.uuid4().hex + ".tmp")
        try:
            with temporary.open("x", encoding="utf-8") as handle:
                json.dump(data, handle, ensure_ascii=False, indent=2)
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.link(temporary, path)
            except FileExistsError:
                return None
        finally:
            temporary.unlink(missing_ok=True)
        return data

    def _delete_lease(self, cluster_id: str) -> bool:
        """Delete a lease, tolerating short-lived Windows scanner/reader locks."""
        p = self._lease_path(cluster_id)
        for attempt in range(6):
            try:
                p.unlink()
                return True
            except FileNotFoundError:
                return False
            except PermissionError:
                if attempt == 5:
                    raise
                time.sleep(0.05 * (attempt + 1))
        return False

    def _rotate_manifest(self) -> bool:
        """Xoay manifest khi vuot MANIFEST_MAX_BYTES. Best-effort, co lock cheo
        tien trinh giong _rotate_log() cua clm_qnight_common.

        Fix-Z 2026-08-21: manifest la append-only THUAN, KHONG co reader nao trong
        toan bo cay ma nguon (grep clusters_manifest -> chi lease_manager.py). Nen
        no da phinh len 311.3 MB / 1.956.990 dong tren o D: (HDD) va con lon mai.
        Moi transition lease deu append 1 dong nen so dong ~ so lan xu ly cluster.
        Giu backup de con dau vet dieu tra, nhung co tran.
        """
        path = self._manifest_path
        if self.MANIFEST_MAX_BYTES < 1 or self.MANIFEST_BACKUPS < 1:
            return False
        try:
            if not path.exists() or path.stat().st_size < self.MANIFEST_MAX_BYTES:
                return False
        except OSError:
            return False
        lock_path = path.with_name(path.name + ".rotate.lock")
        lock_fd = None
        try:
            try:
                lock_fd = os.open(str(lock_path),
                                  os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                # lock cu hon 60s = chu so huu chet giua duong -> thu hoi
                try:
                    if time.time() - lock_path.stat().st_mtime <= 60:
                        return False
                    lock_path.unlink()
                    lock_fd = os.open(str(lock_path),
                                      os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                except (FileExistsError, OSError):
                    return False
            # kiem tra lai SAU khi co lock: tien trinh khac co the vua xoay xong
            try:
                if (not path.exists()
                        or path.stat().st_size < self.MANIFEST_MAX_BYTES):
                    return False
            except OSError:
                return False
            oldest = path.with_name(path.name + ".%d" % self.MANIFEST_BACKUPS)
            try:
                oldest.unlink()
            except FileNotFoundError:
                pass
            for index in range(self.MANIFEST_BACKUPS - 1, 0, -1):
                source = path.with_name(path.name + ".%d" % index)
                if source.exists():
                    os.replace(source,
                               path.with_name(path.name + ".%d" % (index + 1)))
            os.replace(path, path.with_name(path.name + ".1"))
            return True
        except OSError:
            return False
        finally:
            if lock_fd is not None:
                try:
                    os.close(lock_fd)
                except OSError:
                    pass
                try:
                    lock_path.unlink()
                except OSError:
                    pass

    def _append_manifest(self, entry: Dict[str, Any]) -> None:
        # Fix-Z: xoay TRUOC khi ghi, nen dong vua ghi luon nam nguyen trong file
        # hien tai (khong bi cat doi giua hai file). Loi xoay khong duoc lam vo
        # duong ghi -> bat rong.
        try:
            self._rotate_manifest()
        except Exception:
            pass
        with open(self._manifest_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")

    def _read_lease_unsafe(self, cluster_id: str) -> Optional[Dict[str, Any]]:
        """Missing/corrupt returns None; I/O failures propagate and cannot authorize reclaim."""
        path = self._lease_path(cluster_id)
        try:
            with open(path, "r", encoding="utf-8") as stream:
                text = stream.read(65537)
            if len(text) > 65536:
                return None
            data = json.loads(text)
            if not isinstance(data, dict) or not isinstance(data.get("run_id"), str) or not data["run_id"]:
                return None
            for key in ("leased_at", "ttl"):
                value = data.get(key)
                if isinstance(value, bool) or not math.isfinite(float(value or 0)):
                    return None
            return data
        except (FileNotFoundError, ValueError, TypeError, OverflowError, UnicodeError):
            return None

    # ── public API ─────────────────────────────────────────────────────

    def acquire(self, cluster_id: str, run_id: str,
                ttl: int = 300) -> bool:
        """Try to acquire a lease for *cluster_id*.

        Returns ``True`` if acquired, ``False`` if a valid lease already
        exists (stale/corrupt leases are silently overwritten).
        """
        path = self._lease_path(cluster_id)
        reclaim_path = self._leases_dir / (".%s.reclaim" % cluster_id)
        for _attempt in range(3):
            if reclaim_path.exists():
                return False
            data = self._create_lease_exclusive(cluster_id, run_id, ttl)
            if data is not None:
                break
            try:
                reclaim_fd = _open_reclaim(reclaim_path)
            except FileExistsError:
                return False
            try:
                existing = self._read_lease_unsafe(cluster_id)
                if existing is not None:
                    if not self._lease_still_expired(existing):
                        return False
                else:
                    # Older writers may expose incomplete JSON briefly. Never steal it.
                    try:
                        if time.time() - path.stat().st_mtime < 60:
                            return False
                    except FileNotFoundError:
                        pass
                try:
                    path.unlink()
                except FileNotFoundError:
                    pass
                except OSError:
                    return False
                data = self._create_lease_exclusive(cluster_id, run_id, ttl)
                if data is not None:
                    break
            finally:
                _close_reclaim(reclaim_fd, reclaim_path)
        else:
            return False

        self._owned[cluster_id] = run_id
        self._append_manifest({
            "cluster_id": cluster_id,
            "status": "leased",
            "run_id": run_id,
            "leased_at": data["leased_at"],
            "ttl": ttl,
        })
        return True

    def _owner_matches(self, existing: Optional[Dict[str, Any]],
                       run_id: Optional[str]) -> bool:
        if existing is None:
            return False
        if not run_id:
            return False
        return existing.get("run_id") == run_id

    def _lease_still_expired(self, existing: Optional[Dict[str, Any]],
                             now: Optional[float] = None) -> bool:
        """True after TTL expiry or proven death of the recorded owner."""
        return lease_expired(existing, now)

    def _with_owner_fence(self, cluster_id: str, run_id: Optional[str],
                          action, require_expired: bool = False) -> bool:
        """Atomic owner fence: exclusive reclaim + double-read before mutate."""
        self._lease_path(cluster_id)  # validate before constructing a fence path
        run_id = run_id or getattr(self, "_owned", {}).get(cluster_id)
        if not run_id:
            return False

        def _guarded() -> bool:
            existing = self._read_lease_unsafe(cluster_id)
            if not self._owner_matches(existing, run_id):
                return False
            if require_expired and not self._lease_still_expired(existing):
                return False
            current = self._read_lease_unsafe(cluster_id)
            if current is None or existing is None:
                return False
            if not self._owner_matches(current, run_id):
                return False
            if current.get("run_id") != existing.get("run_id"):
                return False
            if require_expired and not self._lease_still_expired(current):
                return False
            return bool(action(current))

        leases_dir = getattr(self, "_leases_dir", None)
        if leases_dir is None:
            return _guarded()
        reclaim_path = Path(leases_dir) / (".%s.reclaim" % cluster_id)
        fd = None
        for attempt in range(6):
            try:
                fd = _open_reclaim(reclaim_path)
                break
            except FileExistsError:
                if attempt == 5:
                    return False
                time.sleep(0.02 * (attempt + 1))
            except OSError:
                return False
        try:
            return _guarded()
        finally:
            if fd is not None:
                try:
                    _close_reclaim(fd, reclaim_path)
                except OSError:
                    pass

    def release(self, cluster_id: str, status: str = "done",
                run_id: Optional[str] = None) -> bool:
        """Release (delete) the lease for *cluster_id*.

        Owner fence: DELETE only when current owner/run_id still matches.
        Returns ``True`` if a lease was actually removed.
        """
        def _do(existing: Dict[str, Any]) -> bool:
            existed = self._delete_lease(cluster_id)
            if existed:
                self._append_manifest({
                    "cluster_id": cluster_id,
                    "status": status,
                    "released_at": time.time(),
                    "run_id": run_id or existing.get("run_id"),
                })
            return existed
        return self._with_owner_fence(cluster_id, run_id, _do)

    def renew(self, cluster_id: str, run_id: Optional[str] = None,
              ttl: Optional[int] = None) -> bool:
        """Gia han mot lease dang giu (Fix-J 2026-08-20).

        TTL 600s cua run_clusters ngan hon MOT cluster metadata thuc te (~2100s:
        cluster meta-b1803 giu lease tu 11:27:58 den 12:16+ ma chua xong). Lease het
        han GIUA luc dang chay khien: (a) A3b sweep trong clm_qnight_runner xoa file
        .lease cua cluster dang chay, (b) acquire() cua mot run khac thay lease qua
        han nen CUOP duoc cluster do -> hai job xu ly cung cluster. Nay chu lease tu
        cham leased_at moi nhip heartbeat.

        Chi gia han khi lease TON TAI va (neu run_id duoc truyen) dung chu. Tra
        False neu lease da bi xoa/cuop - caller coi do la mat quyen, khong raise.
        """
        if ttl is not None and (isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or not math.isfinite(ttl)):
            raise ValueError("ttl must be finite seconds")
        run_id = run_id or getattr(self, "_owned", {}).get(cluster_id)
        def _do(existing: Dict[str, Any]) -> bool:
            existing["leased_at"] = time.time()
            if ttl is not None:
                existing["ttl"] = ttl
            path = self._lease_path(cluster_id)
            tmp = path.with_suffix(".lease.tmp")
            try:
                tmp.write_text(json.dumps(existing, ensure_ascii=False), encoding="utf-8")
                os.replace(str(tmp), str(path))
            except OSError:
                try:
                    tmp.unlink(missing_ok=True)
                except OSError:
                    pass
                return False
            check = self._read_lease_unsafe(cluster_id)
            if not self._owner_matches(check, run_id):
                return False
            return True
        return self._with_owner_fence(cluster_id, run_id, _do)

    def rollback_pending(self, cluster_id: str,
                         run_id: Optional[str] = None,
                         require_expired: bool = False) -> bool:
        """Rollback a lease to ``pending`` (after crash / TTL expiry).

        Owner fence: only delete when this process still owns it.
        When *require_expired* is True, re-check TTL inside the same
        critical section so a freshly acquired lease is not deleted.
        Returns ``True`` if a lease file existed and was removed.
        """
        def _do(existing: Dict[str, Any]) -> bool:
            existed = self._delete_lease(cluster_id)
            if existed:
                self._append_manifest({
                    "cluster_id": cluster_id,
                    "status": "pending",
                    "rolled_back_at": time.time(),
                    "run_id": run_id or existing.get("run_id"),
                })
            return existed
        return self._with_owner_fence(
            cluster_id, run_id, _do, require_expired=require_expired
        )

    def scan_expired_leases(self,
                            now: Optional[float] = None) -> List[Dict[str, Any]]:
        """Return metadata for every lease whose TTL has expired.

        Does **not** modify or delete the leases.  Returns a list of
        dicts (the raw .lease content).  Corrupt files are returned
        with ``status="corrupt"``.
        """
        if now is None:
            now = time.time()
        results: List[Dict[str, Any]] = []

        if not self._leases_dir.is_dir():
            return results

        for child in self._leases_dir.iterdir():
            if child.suffix != self.LEASE_EXT:
                continue
            try:
                data = self._read_lease_unsafe(child.stem)
                if data is None:
                    results.append({"cluster_id": child.stem, "status": "corrupt", "path": str(child)})
                elif self._lease_still_expired(data, now):
                    results.append(data)
            except OSError as exc:
                results.append({"cluster_id": child.stem, "status": "io_error",
                                "path": str(child), "error": type(exc).__name__})

        return results

    def is_leased(self, cluster_id: str) -> bool:
        """Return ``True`` if *cluster_id* has a non-expired lease."""
        try:
            data = self._read_lease_unsafe(cluster_id)
        except OSError:
            return True  # Unknown is occupied; do not admit a competing writer.
        return data is not None and not self._lease_still_expired(data)


_PROCESS_GUARD = None


def _process_guard():
    """Use the same PID/birth matcher as other QNight ownership guards.

    Resolve CODE from this install, even when a file-path loader has only the
    ledger directory on sys.path and CLAUDE_MEM_HOME names a separate data root.
    """
    global _PROCESS_GUARD
    if _PROCESS_GUARD is None:
        import importlib.util
        path = Path(__file__).resolve().parents[2] / "bin" / "clm_lib" / "runlock.py"
        spec = importlib.util.spec_from_file_location("_lease_runlock", path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load lease owner matcher: {path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _PROCESS_GUARD = module
    return _PROCESS_GUARD


def lease_expired(existing: Optional[Dict[str, Any]],
                  now: Optional[float] = None) -> bool:
    """TTL compatibility plus immediate reclaim of a PROVEN dead generation.

    Unknown process probes do not shorten the TTL. Heartbeats renew leased_at,
    but never change the original owner's birth/claim timestamp.
    """
    if existing is None:
        return True
    if now is None:
        now = time.time()
    try:
        leased_at = float(existing.get("leased_at", 0.0) or 0.0)
        ttl = float(existing.get("ttl", 300))
    except (TypeError, ValueError):
        return True
    if not (math.isfinite(leased_at) and math.isfinite(ttl)) or now - leased_at >= ttl:
        return True
    pid = existing.get("pid")
    if type(pid) is not int or pid <= 0:
        return False  # Legacy lease: no ownership proof, retain TTL semantics.
    return _process_guard().owner_state(
        pid, existing.get("create_time"), existing.get("owner_written_at")) is False

# ── self-test ──────────────────────────────────────────────────────────

if __name__ == "__main__":
    import shutil
    import tempfile

    tmp = tempfile.mkdtemp(prefix="qsleep_lease_")
    passed = True

    try:
        mgr = LeaseManager(tmp)
        cid = "raw-1-2-abc123def0"
        rid = "qs-20260624-120000-self"

        # 1. acquire → is_leased == True
        a1 = mgr.acquire(cid, rid, ttl=300)
        passed = passed and a1
        print(f"  acquire: {'PASS' if a1 else 'FAIL'}")

        le = mgr.is_leased(cid)
        passed = passed and le
        print(f"  is_leased after acquire: {'PASS' if le else 'FAIL'}")

        # 2. double acquire → False
        a2 = mgr.acquire(cid, rid, ttl=300)
        passed = passed and not a2
        print(f"  double acquire blocked: {'PASS' if not a2 else 'FAIL'}")

        # 3. release → is_leased == False
        rel = mgr.release(cid, "done")
        passed = passed and rel
        print(f"  release: {'PASS' if rel else 'FAIL'}")

        le2 = mgr.is_leased(cid)
        passed = passed and not le2
        print(f"  is_leased after release: {'PASS' if not le2 else 'FAIL'}")

        # 4. rollback
        mgr.acquire(cid, rid, ttl=300)
        rb = mgr.rollback_pending(cid)
        passed = passed and rb
        print(f"  rollback: {'PASS' if rb else 'FAIL'}")

        le3 = mgr.is_leased(cid)
        passed = passed and not le3
        print(f"  is_leased after rollback: {'PASS' if not le3 else 'FAIL'}")

        # 5. scan_expired_leases
        cid2 = "raw-99-deadbeef00"
        mgr.acquire(cid2, rid, ttl=-1)  # immediately expired
        time.sleep(0.01)
        expired = mgr.scan_expired_leases()
        passed = passed and len(expired) >= 1
        print(f"  scan_expired ({len(expired)} found): {'PASS' if len(expired) >= 1 else 'FAIL'}")

        # 6. release corrupted
        mgr.release(cid2)  # should not raise

        total = "PASS" if passed else "FAIL"
        print(f"\nSelf-test result: {total}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    raise SystemExit(0 if passed else 1)
