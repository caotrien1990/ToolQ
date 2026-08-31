"""QSleep Phase 0 — file-based lease manager for cluster processing.

Manages per-cluster leases via .lease JSON files in
ledger_dir/cluster_leases/ and updates clusters_manifest.jsonl
(append-only).  Stdlib only.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional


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

    # ── path helpers ───────────────────────────────────────────────────

    def _lease_path(self, cluster_id: str) -> Path:
        return self._leases_dir / f"{cluster_id}{self.LEASE_EXT}"

    def _lease_data(self, cluster_id: str, run_id: str,
                    ttl: int) -> Dict[str, Any]:
        return {
            "cluster_id": cluster_id,
            "status": "leased",
            "leased_at": time.time(),
            "ttl": ttl,
            "run_id": run_id,
            "worker": "comc",
        }

    def _create_lease_exclusive(self, cluster_id: str, run_id: str,
                                ttl: int) -> Optional[Dict[str, Any]]:
        data = self._lease_data(cluster_id, run_id, ttl)
        path = self._lease_path(cluster_id)
        try:
            fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            return None
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(data, handle, ensure_ascii=False, indent=2)
                handle.flush()
                os.fsync(handle.fileno())
        except Exception:
            path.unlink(missing_ok=True)
            raise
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

    def _read_lease_unsafe(
        self, cluster_id: str
    ) -> Optional[Dict[str, Any]]:
        """Return lease dict or None if missing / corrupt."""
        p = self._lease_path(cluster_id)
        if not p.exists():
            return None
        try:
            with open(p, "r", encoding="utf-8") as f:
                return json.load(f)  # type: ignore[no-any-return]
        except (json.JSONDecodeError, OSError):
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
                reclaim_fd = os.open(
                    str(reclaim_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
                )
            except FileExistsError:
                return False
            try:
                os.close(reclaim_fd)
                existing = self._read_lease_unsafe(cluster_id)
                if existing is not None:
                    leased_at = float(existing.get("leased_at", 0.0) or 0.0)
                    existing_ttl = float(existing.get("ttl", ttl) or ttl)
                    if (time.time() - leased_at) < existing_ttl:
                        return False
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
                reclaim_path.unlink(missing_ok=True)
        else:
            return False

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
        if run_id is None:
            return True
        return existing.get("run_id") == run_id

    def _lease_still_expired(self, existing: Optional[Dict[str, Any]],
                             now: Optional[float] = None) -> bool:
        """True when *existing* is past TTL. Missing/corrupt => treat expired."""
        if existing is None:
            return True
        if now is None:
            now = time.time()
        try:
            leased_at = float(existing.get("leased_at", 0.0) or 0.0)
            ttl_val = float(existing.get("ttl", 300) or 300)
        except (TypeError, ValueError):
            return True
        return (now - leased_at) > ttl_val

    def _with_owner_fence(self, cluster_id: str, run_id: Optional[str],
                          action, require_expired: bool = False) -> bool:
        """Atomic owner fence: exclusive reclaim + double-read before mutate."""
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
        try:
            fd = os.open(str(reclaim_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            return False
        except OSError:
            return _guarded()
        try:
            os.close(fd)
            return _guarded()
        finally:
            try:
                reclaim_path.unlink(missing_ok=True)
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
        def _do(existing: Dict[str, Any]) -> bool:
            existing["leased_at"] = time.time()
            if ttl is not None:
                existing["ttl"] = int(ttl)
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
                with open(child, "r", encoding="utf-8") as f:
                    data: Dict[str, Any] = json.load(f)
                leased_at = data.get("leased_at", 0.0)
                ttl_val = data.get("ttl", 300)
                if (now - leased_at) > ttl_val:
                    results.append(data)
            except (json.JSONDecodeError, OSError, KeyError):
                results.append({
                    "cluster_id": child.stem,
                    "status": "corrupt",
                    "path": str(child),
                })

        return results

    def is_leased(self, cluster_id: str) -> bool:
        """Return ``True`` if *cluster_id* has a non-expired lease."""
        data = self._read_lease_unsafe(cluster_id)
        if data is None:
            return False
        leased_at = data.get("leased_at", 0.0)
        ttl_val = data.get("ttl", 300)
        return (time.time() - leased_at) < ttl_val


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
        passed = passed and a1, print(f"  acquire: {'PASS' if a1 else 'FAIL'}")

        le = mgr.is_leased(cid)
        passed = passed and le, print(f"  is_leased after acquire: {'PASS' if le else 'FAIL'}")

        # 2. double acquire → False
        a2 = mgr.acquire(cid, rid, ttl=300)
        passed = passed and not a2, print(f"  double acquire blocked: {'PASS' if not a2 else 'FAIL'}")

        # 3. release → is_leased == False
        rel = mgr.release(cid, "done")
        passed = passed and rel, print(f"  release: {'PASS' if rel else 'FAIL'}")

        le2 = mgr.is_leased(cid)
        passed = passed and not le2, print(f"  is_leased after release: {'PASS' if not le2 else 'FAIL'}")

        # 4. rollback
        mgr.acquire(cid, rid, ttl=300)
        rb = mgr.rollback_pending(cid)
        passed = passed and rb, print(f"  rollback: {'PASS' if rb else 'FAIL'}")

        le3 = mgr.is_leased(cid)
        passed = passed and not le3, print(f"  is_leased after rollback: {'PASS' if not le3 else 'FAIL'}")

        # 5. scan_expired_leases
        cid2 = "raw-99-deadbeef00"
        mgr.acquire(cid2, rid, ttl=-1)  # immediately expired
        time.sleep(0.01)
        expired = mgr.scan_expired_leases()
        passed = passed and len(expired) >= 1, \
            print(f"  scan_expired ({len(expired)} found): {'PASS' if len(expired) >= 1 else 'FAIL'}")

        # 6. release corrupted
        mgr.release(cid2)  # should not raise

        total = "PASS" if passed else "FAIL"
        print(f"\nSelf-test result: {total}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
