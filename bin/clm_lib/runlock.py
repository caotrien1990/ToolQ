"""F022 fix (2026-07-11): singleton/overlap guard for scheduled runners.

The three scheduled tasks (capture 5min, distill+vector 10min, folder watch
10min) spawned overlapping processes when a prior run outlived its interval,
amplifying librarian.db lock contention (F021). Each runner now takes a
per-name lockfile before doing any work and exits early when a live instance
holds it.

Lock protocol: <TEMP>/q_runlock_<name>.lock containing "<pid>|<epoch>".
A lock is stale (and silently reclaimed) when its mtime is older than
STALE_AFTER_S — covers SIGKILL/crash where atexit never ran.
"""
from __future__ import annotations

import atexit
import os
import subprocess
import sys
import time

STALE_AFTER_S = 30 * 60  # matches the qnight .running orphan TTL

# Q-PERF 2026-08-25: grace them cho muc thu hoi hung-lock ben duoi, de runner
# dung sat ngan ngach (folder_watcher RUN_MAX_SEC=1800s bang dung
# STALE_AFTER_S) co thoi gian thoat sach sau khi het budget. Ghi de boi env
# CLM_RECLAIM_GRACE_S khi can tinh theo runner.
_RECLAIM_GRACE_S = 300
_TASKKILL_EXE = os.path.join(os.environ.get("SystemRoot", r"C:\Windows"),
                             "System32", "taskkill.exe")


def _reclaim_grace_s() -> int:
    try:
        return max(0, int(os.environ.get("CLM_RECLAIM_GRACE_S", str(_RECLAIM_GRACE_S))))
    except (TypeError, ValueError):
        return _RECLAIM_GRACE_S

# Anchored under the DATA root (CLAUDE_MEM_HOME, else the ToolQ install:
# bin/clm_lib/ -> ToolQ/locks/), NOT %TEMP%: scheduled tasks run under different
# accounts/elevation whose TEMP dirs differ, which would give each spawner its own
# invisible lockfile. Room 1809 R6: every qnight reader (clm_qnight_common
# _RUNLOCK_DIR, QNightJob.lock_dir, routes_write, the runner probe) reads HOME/locks,
# so the writers here must too: two roots make the mutual exclusion void.
_LOCK_DIR = os.path.join(os.environ.get("CLAUDE_MEM_HOME") or os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__)))), "locks")


def _lock_path(name: str) -> str:
    try:
        os.makedirs(_LOCK_DIR, exist_ok=True)
    except OSError:
        pass
    return os.path.join(_LOCK_DIR, f"q_runlock_{name}.lock")


AUDIT_MAX_BYTES = 4 * 1024 * 1024   # Fix-Z2: 0 = tat rotation
AUDIT_BACKUPS = 2                   # 4 MB x 3 = toi da ~12 MB


def _rotate_audit(path: str) -> bool:
    """Xoay runlock_audit.log khi vuot AUDIT_MAX_BYTES.

    Best-effort, co lock cheo tien trinh (<path>.rotate.lock) giong
    _rotate_log() cua clm_qnight_common va _rotate_manifest() cua
    lease_manager: 4 runner co the goi _audit() dong thoi.
    """
    if AUDIT_MAX_BYTES < 1 or AUDIT_BACKUPS < 1:
        return False
    try:
        if not os.path.exists(path) or os.path.getsize(path) < AUDIT_MAX_BYTES:
            return False
    except OSError:
        return False
    lock_path = path + ".rotate.lock"
    lock_fd = None
    try:
        try:
            lock_fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            # lock cu hon 60s = chu so huu chet giua duong -> thu hoi
            try:
                if time.time() - os.path.getmtime(lock_path) <= 60:
                    return False
                os.unlink(lock_path)
                lock_fd = os.open(lock_path,
                                  os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except (FileExistsError, OSError):
                return False
        # kiem tra lai SAU khi co lock: tien trinh khac co the vua xoay xong
        try:
            if (not os.path.exists(path)
                    or os.path.getsize(path) < AUDIT_MAX_BYTES):
                return False
        except OSError:
            return False
        try:
            os.unlink(f"{path}.{AUDIT_BACKUPS}")
        except FileNotFoundError:
            pass
        for index in range(AUDIT_BACKUPS - 1, 0, -1):
            source = f"{path}.{index}"
            if os.path.exists(source):
                os.replace(source, f"{path}.{index + 1}")
        os.replace(path, f"{path}.1")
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
                os.unlink(lock_path)
            except OSError:
                pass


def _audit(name: str, action: str) -> None:
    """One line per lock decision — evidence trail for overlap debugging.

    Fix-Z2 2026-08-21: co tran. Truoc day day la append-only THUAN, khong ai
    xoay -> 3.8 MB / 28.615 dong va tang mai tren o D: (HDD). Xoay TRUOC khi
    ghi nen dong vua ghi luon nam nguyen trong file hien tai. Xoay that bai
    KHONG duoc chan duong ghi (audit la best-effort).
    """
    path = os.path.join(_LOCK_DIR, "runlock_audit.log")
    try:
        _rotate_audit(path)
    except Exception:
        pass
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} pid={os.getpid()} "
                     f"exe={sys.executable} name={name} {action}\n")
    except OSError:
        pass


def _win_process_snapshot(pid: int):
    """Return (alive, image) without spawning tasklist/conhost.

    alive=None means Windows denied inspection; callers fail closed as live.
    """
    if pid <= 0 or os.name != "nt":
        return False, ""
    try:
        import ctypes
        from ctypes import wintypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        handle = kernel32.OpenProcess(0x1000, False, int(pid))
        if not handle:
            error = ctypes.get_last_error()
            if error == 87:  # ERROR_INVALID_PARAMETER: no such process
                return False, ""
            if error == 5:  # Access denied also occurs for retained exited PIDs.
                try:
                    import psutil
                    # Enumeration needs no owner handle. Absence proves exit;
                    # presence or an unavailable probe must remain fail-closed.
                    if pid not in psutil.pids():
                        return False, ""
                except Exception:
                    pass
            return None, ""
        try:
            code = wintypes.DWORD()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return None, ""
            if int(code.value) != 259:  # STILL_ACTIVE
                return False, ""
            size = wintypes.DWORD(32768)
            buf = ctypes.create_unicode_buffer(32768)
            query = getattr(kernel32, "QueryFullProcessImageNameW", None)
            if query is not None:
                query.argtypes = [wintypes.HANDLE, wintypes.DWORD, wintypes.LPWSTR,
                                  ctypes.POINTER(wintypes.DWORD)]
                query.restype = wintypes.BOOL
                if query(handle, 0, buf, ctypes.byref(size)):
                    return True, os.path.basename(buf.value).lower()
            return True, ""
        finally:
            kernel32.CloseHandle(handle)
    except Exception:
        return None, ""


def _pid_image(pid: int) -> str:
    return _win_process_snapshot(pid)[1]


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        alive, image = _win_process_snapshot(pid)
        if alive is False:
            return False
        if alive is None or not image:
            return True
        return image.startswith("python") and image.endswith(".exe")
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except (OSError, PermissionError):
        return True


def pid_state(pid: int) -> bool | None:
    """Liveness of ANY owner PID: True alive, False proven gone, None unknown.

    The one probe for "may I reclaim a lock this PID holds?": reclaim only when
    it answers False. A failed inspection is None, never False -- the tasklist
    copies that read a nonzero exit or empty output as "dead" let the resident,
    idle_watcher and mode_manager unlink a LIVE owner's lock. Unlike _pid_alive
    it checks no image name: those owners are not all python.
    """
    if pid <= 0:
        return False
    if os.name == "nt":
        return _win_process_snapshot(pid)[0]
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except OSError:
        return None


_BIRTH = None


def _birth_probe():
    """process_identity.process_create_time, bound on first use. runlock is
    imported with only bin/ on sys.path (mode_manager by file path), so the
    ToolQ-root package import falls back to loading the sibling file. A probe
    that cannot load answers None and is retried next call, never cached."""
    global _BIRTH
    if _BIRTH is None:
        try:
            from qsleep.ledger.process_identity import process_create_time
        except ImportError:
            try:
                import importlib.util
                root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
                spec = importlib.util.spec_from_file_location(
                    "_runlock_process_identity",
                    os.path.join(root, "qsleep", "ledger", "process_identity.py"))
                if spec is None or spec.loader is None:
                    return None
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)
                process_create_time = module.process_create_time
            except Exception:
                return None
        _BIRTH = process_create_time
    return _BIRTH


def owner_state(pid: int, create_time=None, written_at=None) -> bool | None:
    """pid_state for an owner whose record names its birth (qsleep.lock).

    A PID that is alive but was born at another time than the recorded
    create_time -- or, for a record with only written_at, after the claim was
    written -- is a DIFFERENT process that reused the number: the owner is gone
    and this answers False. pid_state alone reads that PID as the live owner, so
    a killed QSleep whose PID a long-lived process picked up parked QNight and
    refused every set_mode until a manual kick ran check_lock. A missing or
    unreadable birth proves nothing: pid_state stands. qsleep_core.check_lock
    applies the same rule to the lock it writes; a parity test pins the two.
    """
    state = pid_state(pid)
    if state is not True:
        return state
    match = _birth_matches(pid, create_time, written_at)
    return state if match is None else match


def _birth_matches(pid: int, create_time=None, written_at=None) -> bool | None:
    """The birth half of owner_state, for a PID already known to be alive.

    True/False only when the birth proves it: create_time must match exactly,
    written_at bounds the birth from above (the owner wrote its record after it
    was born). None when nothing is provable -- no usable stamp, no probe, or an
    unreadable birth -- so each caller keeps its own liveness answer.
    """
    import math
    raw = create_time if create_time is not None else written_at
    if raw is None:
        return None
    try:
        stamp = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(stamp) or stamp <= 0:
        return None
    probe = _birth_probe()
    born = probe(pid) if probe is not None else None
    if born is None:
        return None
    if create_time is not None:
        return abs(born - stamp) <= 0.001
    return born <= stamp + 0.001


def _holder_alive(pid: int, create_time=None, written_at=None) -> bool:
    """_pid_alive for a holder whose record names its birth.

    A live python PID born at another time than the record says is a DIFFERENT
    process that reused the number (common right after a reboot): the holder is
    gone. An unprovable birth keeps the _pid_alive answer (fail closed: alive).
    A backward clock step of more than a second between a holder's birth and its
    record write reads that holder as gone -- the same residual as owner_state.
    """
    if not _pid_alive(pid):
        return False
    return _birth_matches(pid, create_time, written_at) is not False


def _lock_holder_alive(pid: int, epoch=None) -> bool:
    """_holder_alive for a runlock file "<pid>|<epoch>".

    The holder wrote int(time.time()) after it was born, so its true write time
    is below epoch + 1. A legacy "<pid>" file or a garbled epoch proves nothing.
    """
    try:
        claimed = int(epoch) if epoch is not None else 0
    except (TypeError, ValueError):
        claimed = 0
    return _holder_alive(pid, written_at=claimed + 1 if claimed > 0 else None)


def acquire_singleton_lock(name: str, stale_after_s: int = STALE_AFTER_S, *,
                           reclaim_tree: bool = False) -> str | None:
    """Try to take the named lock. Returns the lock path on success (released
    automatically at interpreter exit), or None when a fresh lock is already
    held by another live run."""
    path = _lock_path(name)
    try:
        if os.path.exists(path):
            # Fix-ZC 2026-08-21: khoa BIEN MAT giua cac buoc kiem tra la BINH
            # THUONG, khong phai loi. Su co that (locks/runlock_audit.log):
            #   22:28:05 pid=45540 name=folder_watcher RECLAIM dead-lock pid=18488
            #   22:28:05 pid=45540 name=folder_watcher FAIL-OPEN FileNotFoundError
            # atexit _release() cua chu cu 18488 chay DUNG khe giua _audit(RECLAIM)
            # va os.unlink() duoi day. unlink nem FileNotFoundError -> roi vao
            # `except OSError` -> FAIL-OPEN tra ve path NHUNG khong tao lockfile va
            # khong dang ky atexit. locks/ trong tron, nen luot 22:38:01 ACQUIRED tu
            # nhien: HAI clm_folder_watcher.py cung song, do duoc bang hai ket noi
            # ESTABLISHED tới :8088 - dung cai song song bi cam.
            #
            # unlink/getmtime nem FileNotFoundError nghia la khoa da di - dung y
            # muon - nen di tiep va tao khoa moi. Loi THAT (PermissionError...) van
            # fail open nhu cu.
            try:
                age = time.time() - os.path.getmtime(path)
                lock_epoch = None
                try:
                    with open(path, encoding="utf-8") as fh:
                        _parts = fh.read().split("|", 1)
                        lock_pid = int(_parts[0])
                except (OSError, ValueError):
                    if reclaim_tree:
                        _audit(name, "RECLAIM-ABORT owner-record-unreadable")
                        return None
                    lock_pid = 0
                else:
                    # Round-4 review: dinh dang cu "<pid>" khong co epoch KHONG
                    # duoc lam mat lock_pid (IndexError truoc day ghi đe thanh 0,
                    # sai lech audit + pha vo so khop victim). Thieu epoch -> chi
                    # dat lock_epoch=None, van nhan dien dung chu so huu.
                    if len(_parts) > 1:
                        try:
                            lock_epoch = int(_parts[1])
                        except ValueError:
                            lock_epoch = None
                # A live python born after this lock's claim second reused a dead
                # holder's PID: it is reclaimed as dead below, never killed.
                if _lock_holder_alive(lock_pid, lock_epoch):
                    # Q-PERF 2026-08-25 (su co 10:31-14:44): holder CON SONG nhung
                    # TREO (pid=19136 chi con 164KB RAM sau khi llama :8088 wedge)
                    # thi branch nay truoc day SKIP vo dieu kien -> chan toan bo
                    # qnight/qsleep 4 tieng. Docstring dau file da cam ket "stale
                    # khi mtime cu hon STALE_AFTER_S" nhung code short-circuit
                    # pid-first khong bao gio den duoc.
                    # V2 sau review: chi thu hoi khi nghiem ngat thoa man; kill co
                    # xac minh (cho chet that roi moi unlink); audit ket qua that;
                    # guard self-PID; POSIX than trong (khong unlink khi con song).
                    if age <= stale_after_s + _reclaim_grace_s():
                        _audit(name, f"SKIP live-lock pid={lock_pid} age={int(age)}s")
                        return None
                    if lock_pid == os.getpid():
                        _audit(name, f"SKIP self-lock pid={lock_pid}")
                        return None
                    if os.name != "nt":
                        # Chua co kill co xac minh tren POSIX: than trong, khong
                        # reclaim khi holder con song (neu tranh chap double-run).
                        _audit(name, f"SKIP live-lock posix pid={lock_pid} age={int(age)}s")
                        return None

                    def _still_victim():
                        # V3: so KHOP ca pid + epoch (token yeu chong PID reuse);
                        # tra True (van la nan nhan) / False (da doi chu) / None
                        # (khong doc duoc - khong chac chan).
                        try:
                            with open(path, encoding="utf-8") as fh:
                                parts = fh.read().split("|", 1)
                                same_pid = int(parts[0]) == lock_pid
                                same_epoch = (lock_epoch is None or
                                              (len(parts) > 1 and
                                               parts[1].strip() == str(lock_epoch)))
                                return same_pid and same_epoch
                        except (OSError, ValueError, IndexError):
                            return None

                    state = _still_victim()
                    if state is None:
                        # Khong doc duoc lock de xac minh -> khong du tin de kill.
                        _audit(name, "RECLAIM-ABORT verify-read-failed")
                        return None
                    if state is False:
                        # Lock doi chu TRUOC KHI kill (PID reuse/runner moi):
                        # khong kill, khong unlink.
                        _audit(name, "SKIP replaced-before-kill pid={}".format(lock_pid))
                        return None
                    if reclaim_tree and (lock_epoch is None or _birth_matches(
                            lock_pid, written_at=lock_epoch + 1) is not True):
                        _audit(name, "RECLAIM-ABORT owner-birth-unverified")
                        return None
                    _audit(name, f"RECLAIM hung-lock begin pid={lock_pid} age={int(age)}s reclaim_reason=ttl_expired")
                    try:
                        result = subprocess.run(
                            [_TASKKILL_EXE, "/PID", str(lock_pid), "/F"] + (["/T"] if reclaim_tree else []),
                            capture_output=True, timeout=10,
                        )
                        kill_rc = result.returncode
                    except Exception as exc:
                        _audit(name, f"RECLAIM-ABORT kill-spawn-failed {type(exc).__name__}")
                        return None
                    deadline = time.monotonic() + 10.0
                    while time.monotonic() < deadline and _pid_alive(lock_pid):
                        time.sleep(0.5)
                    if _pid_alive(lock_pid):
                        _audit(name, f"RECLAIM-ABORT kill-rc={kill_rc} still-alive pid={lock_pid}")
                        return None
                    state = _still_victim()
                    if state is False:
                        # Fix bug V2 (2.1): lock da DOI CHU sau khi kill -> tuyet
                        # doi khong unlink lock cua runner khac; chu moi dang giu.
                        _audit(name, "SKIP replaced-mid-reclaim")
                        return None
                    # state None = bien mat hoac khong doc duoc -> KHONG unlink mu,
                    # nhay thang buoc O_EXCL ben duoi quyet dinh quyen so huu.
                    may_unlink = state is True
                    if not may_unlink:
                        # Lock da bien mat o buoc xac minh -> nhay thang buoc
                        # O_EXCL ben duoi quyet dinh quyen so huu, khong unlink mu.
                        _audit(name, "VANISHED lock gone before-unlink")
                    else:
                        try:
                            os.unlink(path)
                        except FileNotFoundError:
                            pass
                        except OSError as exc:
                            _audit(name, f"RECLAIM-ABORT unlink-failed {type(exc).__name__}")
                            return None
                else:
                    # Q-PERF: audit CA truong hop dead-lock (truoc day im lang khi
                    # age >= stale_after_s).
                    if age < stale_after_s:
                        _audit(name, f"RECLAIM dead-lock pid={lock_pid} age={int(age)}s reclaim_reason=dead_pid")
                    else:
                        _audit(name, f"RECLAIM dead-lock-stale pid={lock_pid} age={int(age)}s reclaim_reason=dead_pid")
                    # V4 (round-5 review): PID reuse cung xay duoc tren NHANH DEAD.
                    # Chu cu chet khong co nghia file an toan: giua _pid_alive() va
                    # unlink(), OS co the cap lai dung PID do cho runner moi va no
                    # ghi lock "pid|epoch_moi". Chi so khop PID là KHONG DU - phai
                    # khop ca epoch (lock cu thieu epoch -> bat ky lock moi co
                    # epochdeu bi phát hiện thay thế). Khong doc duoc (OSError/
                    # ValueError) => lock rac khong chu hop le, cho unlink dọn dẹp.
                    try:
                        with open(path, encoding="utf-8") as fh:
                            parts = fh.read().split("|", 1)
                            cur_pid = int(parts[0])
                            cur_epoch = int(parts[1]) if len(parts) > 1 else None
                    except FileNotFoundError:
                        pass  # đã biến mất -> bước O_EXCL bên dưới quyết định
                    except (OSError, ValueError):
                        cur_pid, cur_epoch = lock_pid, lock_epoch  # lock rác
                    else:
                        # So sanh TRUC TIEP ke ca None: legacy (None) khac voi
                        # writer moi co epoch so -> phai bi coi la thay the.
                        if cur_pid != lock_pid or cur_epoch != lock_epoch:
                            _audit(name, f"SKIP dead-lock replaced pid={cur_pid}")
                            return None
                    try:
                        os.unlink(path)
                    except FileNotFoundError:
                        pass
            except FileNotFoundError:
                _audit(name, "VANISHED lock released mid-check")
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        with os.fdopen(fd, "w") as fh:
            fh.write(f"{os.getpid()}|{int(time.time())}")
    except FileExistsError:
        _audit(name, "SKIP lost-race")
        return None  # lost the race to another instance
    except OSError as exc:
        # lock bookkeeping must never block the actual work — fail open here;
        # the DB busy_timeout still guards correctness.
        _audit(name, f"{'FAIL-CLOSED' if reclaim_tree else 'FAIL-OPEN'} {type(exc).__name__}: {exc}")
        return None if reclaim_tree else path

    def _release() -> None:
        try:
            os.unlink(path)
        except OSError:
            pass

    atexit.register(_release)
    _audit(name, "ACQUIRED")
    return path


# Fix-O 2026-08-21: hai HE KHOA khong thay nhau -> "tuan tu" chi dung ben trong
# qnight. Do that: p5_embed pass 20260821T00:34 bao errors=15 'database is locked'.
#   - qnight (p1..p5) dung JOB_FLAGS = qsleep/ledger/<job>.running, kiem qua
#     clm_qnight_common.other_job_running();
#   - clm_folder_watcher.py / clm_librarian_vector.py dung runlock nay
#     (ToolQ/locks/q_runlock_<name>.lock).
# Watcher la scheduled task RIENG (ClaudeMemLibrarianFolderWatch, rep=PT10M),
# KHONG phai mot phase cua seq, nen no chay chen vao giua bat ky phase nao. Hai
# ben deu tin la minh doc quyen writer va ca hai deu dung.
# Cau tra loi khong phai them lock thu ba, ma la mot cai CAU: moi ben tra loi
# duoc "ben kia dang chay khong?" trong CUNG mot ham.
# Fix-U 2026-08-21: them "bm25.running". Neu thieu, cai CAU nay van mu mot ben:
# watcher khong thay mot lan /ops_bm25 dang chay, nen van chen vao librarian.db.
_QNIGHT_JOB_FLAGS = ("metadata.running", "dedup.running", "rerank.running",
                     "purge.running", "embed.running", "bm25.running")


def _ledger_dir() -> str:
    """qsleep/ledger under the same root as _LOCK_DIR (CLAUDE_MEM_HOME, else the ToolQ install)."""
    return os.path.join(os.path.dirname(_LOCK_DIR), "qsleep", "ledger")


def _flag_owner(path: str) -> tuple[int | None, dict]:
    """(pid, record) of a *.running flag, read once. A JSON flag names its owner
    (pid, create_time, started); a legacy timestamp-only flag answers (None, {})."""
    try:
        with open(path, encoding="utf-8") as fh:
            raw = fh.read().strip()
    except OSError:
        return None, {}
    if raw.startswith("{"):
        try:
            import json
            record = json.loads(raw)
            value = record.get("pid")
            return (int(value) if value is not None else None), record
        except (ValueError, TypeError):
            return None, {}
    return None, {}


def qnight_phase_running(stale_after_s: int = STALE_AFTER_S) -> str | None:
    """Ten phase qnight dang chay that, hoac None.

    Doc JOB_FLAGS truc tiep thay vi import clm_qnight_common: module do nam
    ngoai sys.path cua bin/ va tu no lai import nguoc lai day. Cung mot giao
    thuc: pid con song = busy; pid da chet = orphan, bo qua NGAY; flag khong co
    pid thi chi con moc mtime.
    """
    ledger = _ledger_dir()
    me = os.getpid()
    now = time.time()
    for flag in _QNIGHT_JOB_FLAGS:
        path = os.path.join(ledger, flag)
        if not os.path.exists(path):
            continue
        pid, record = _flag_owner(path)
        if pid == me:
            continue
        if pid is not None:
            if not _holder_alive(pid, record.get("create_time"), record.get("started")):
                continue
            return "%s (pid=%d)" % (flag[:-8], pid)
        try:
            if now - os.path.getmtime(path) <= stale_after_s:
                return "%s (no pid, fresh)" % flag[:-8]
        except OSError:
            continue
    return None


def foreign_writer_running(self_name: str,
                           stale_after_s: int = STALE_AFTER_S) -> str | None:
    """Writer nao dang giu librarian.db ma KHONG phai self_name, hoac None.

    Quet ca hai he: runlock (folder_watcher / vector / distill / capture) VA
    JOB_FLAGS cua qnight. Day la ham duy nhat can goi de biet "co ai dang ghi
    khong" - moi ben chi phai biet ten cua chinh minh.
    """
    # Fix-ZT 2026-08-22 (root cause "database is locked" luc 17:43/17:53): danh sach
    # nay THIEU "folder_watcher_purge". Do that tu locks/runlock_audit.log:
    #   17:28:01 pid=61472 name=folder_watcher_purge ACQUIRED
    #   17:56:57 pid=61472 name=folder_watcher       ACQUIRED
    # Giua hai moc do la 28 phut pid 61472 DANG GHI librarian.db duoi ten purge
    # (run_maintenance_purges mo connection rieng, PRAGMA foreign_keys=ON, commit).
    # Vi purge khong co trong danh sach, foreign_writer_running() tra None ->
    # distill/vector tuong DB ranh, chay ensure_schema() (DDL: ALTER TABLE +
    # CREATE INDEX + INSERT schema_versions) va no nem sqlite3.OperationalError:
    # database is locked THAY VI nhuong sach bang skipped_overlap. Ket qua: hai luot
    # distill 17:43 va 17:53 chet bang traceback, khong distill gi ca.
    # busy_timeout=30000 khong cuu duoc vi mot pass purge dai hon 30 giay.
    for name in ("folder_watcher", "folder_watcher_purge", "vector", "distill", "capture"):
        if name == self_name:
            continue
        path = _lock_path(name)
        if not os.path.exists(path):
            continue
        try:
            with open(path, encoding="utf-8") as fh:
                parts = fh.read().split("|", 1)
                pid = int(parts[0])
        except (OSError, ValueError):
            continue
        if pid == os.getpid():
            continue
        if _lock_holder_alive(pid, parts[1] if len(parts) > 1 else None):
            return "%s (pid=%d)" % (name, pid)
    if self_name not in _QNIGHT_JOB_FLAGS and not self_name.endswith(".running"):
        phase = qnight_phase_running(stale_after_s)
        if phase is not None:
            return "qnight phase %s" % phase
    return None
