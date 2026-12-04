#!/usr/bin/env python3
"""clm_folder_watcher.py â€” polls watched_folders table for changes, re-ingests
changed/new files, soft-deletes removed files, applies TTL auto-delete.

Runs as a scheduled task (every 10 min). Reads watched_folders from the MAIN
librarian.db, then opens each per-folder DB to do the actual re-ingest work.

Usage:
    python clm_folder_watcher.py --db <main_librarian.db> [--dry-run]
"""
from __future__ import annotations
import argparse
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# FixQ-2623 (ISSUE-11): this module imports clm_lib but never put bin/ on
# sys.path, so it only worked when the caller's cwd happened to be bin/. Any
# other entry point — pytest, or a scheduled task with a different working
# directory — died at import with ModuleNotFoundError. Same guard the other
# bin/ scripts already use (see clm_cd_maintenance.py).
_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from clm_lib.schema import ensure_schema, soft_delete_subtree
from clm_lib.code_classifier import classify_record, is_code_dump
from clm_lib.error_format import err_type_and_tail
from clm_lib.input_contract import detect_encoding_and_language
# FW v15 §3.7: commit-time fencing exception (module-level; except clauses
# in watch_folder / main / _commit_file_batch reference it at runtime).
from clm_lib.writer_admission import FencingError, WriterBusy, WriterDeadline

MAIN_DB = Path(r"D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db")
ZONE_PATHS_CONFIG = MAIN_DB.parent / "zone_paths.json"
MAX_CHUNK_CHARS = 2000
TEXT_EXT_ALLOWLIST = {
    ".txt", ".md", ".markdown", ".json", ".jsonl", ".yaml", ".yml",
    ".csv", ".log", ".py", ".js", ".ts", ".tsx", ".jsx", ".html",
    ".css", ".xml", ".toml", ".ini", ".cfg", ".ps1", ".bat", ".sh", ".sql",
    ".pdf",
    # Vision (2026-08-18): images + scan PDFs are described by the Qwen-VL model
    # on :8088 (mmproj). Only ingested when CLM_VISION_INGEST=1 so the text-only
    # pipeline is unchanged by default.
    ".png", ".jpg", ".jpeg", ".gif", ".bmp", ".webp",
}
# PDF text extraction (pypdf) is read through _read_file like any text file, but
# books/docs routinely exceed the 5 MB text cap, so PDFs get a wider size limit.
PDF_EXT = {".pdf"}
IMAGE_EXT = {".png", ".jpg", ".jpeg", ".gif", ".bmp", ".webp"}
MAX_PDF_MB = 50.0
MAX_IMAGE_MB = 20.0
# Vision runtime (Qwen-VL via mmproj on the local Qwen server). ON by default
# (2026-08-18, Anh: the system should run vision automatically) — the watcher
# describes images / scan PDFs via :8088. Set CLM_VISION_INGEST=0 to force off.
# Fail-open: if :8088 is down or has no mmproj, _vision_describe returns None and
# the file is skipped cleanly, so a missing vision backend never blocks the text
# pipeline.
VISION_INGEST_ENABLED = os.environ.get("CLM_VISION_INGEST", "1").strip().lower() in ("1", "true", "on", "yes")
VISION_URL = os.environ.get("CLM_VISION_URL", "http://127.0.0.1:8088/v1/chat/completions")
VISION_PDF_DPI = 150
# A slice must leave a gap in the ten-minute schedule for downstream writers.
# Explicit backfills can override it; non-finite configuration cannot disable it.
try:
    RUN_MAX_SEC = float(os.environ.get("CLM_WATCHER_RUN_MAX_SEC") or 300)
    if not (-float("inf") < RUN_MAX_SEC < float("inf")):
        RUN_MAX_SEC = 300.0
except (TypeError, ValueError, OverflowError):
    RUN_MAX_SEC = 300.0
_RUN_T0 = time.monotonic()
_VISION_FAILURES = 0

# --- FW v15: job separation + lease + budgets --------------------------------
# §2: --job {inventory,processor,purge}; no --job keeps the legacy monolith.
_JOB_TAG = "monolith"
# §3: the active SingletonLease for this process (None in legacy/dry-run mode).
_ACTIVE_LEASE = None
# §3.6: sidecar write failures are counted and surfaced, never fatal by themselves.
_SIDECAR_WRITE_FAILED = 0
# FW-L10: per-site breakdown of the counter above (purge_cursor / checkpoint /
# finish_run / collapse_record / purge_state / pass_marker). The aggregate keeps
# its old meaning (sum, §6); the dict is additive so the operator knows WHICH
# sidecar write failed. _finish_run surfaces both.
_SIDECAR_WRITE_FAILED_BY_SITE: dict[str, int] = {}
# FW-M9: per-category watcher-log event counters (error / defer / info). Each
# scheduled run is a fresh process, so these start at 0 and accumulate per run;
# _finish_run surfaces them as watcher_events. error = real failure, defer =
# routine expected deferral, info = instrumentation / alert signal.
_WATCHER_EVENT_COUNTS: dict[str, int] = {"error": 0, "defer": 0, "info": 0}
# §3.4: walk deadline for Job 1 — true hold 240s + one slice (<=270s).
_WALK_DEADLINE = None
# §5: Job 2 batch-claim deadline (240s); reaper runs between batches.
_BATCH_CLAIM_DEADLINE = None
# §7: Job 3 own budget — separate constant + clock; _budget_exhausted() cannot serve it.
try:
    CLM_PURGE_MAX_SEC = float(os.environ.get("CLM_PURGE_MAX_SEC") or 300)
    if not (-float("inf") < CLM_PURGE_MAX_SEC < float("inf")):
        CLM_PURGE_MAX_SEC = 300.0
except (TypeError, ValueError, OverflowError):
    CLM_PURGE_MAX_SEC = 300.0
_PURGE_T0 = None  # set AFTER the qnight wait (coordinator decision D2)
purge_deadline = None  # start + min(120s, 40% CLM_PURGE_MAX_SEC); chunk sub-budget
_PURGE_CURSOR: dict[str, int] = {}  # {step_name: last_processed_id}, per-step id spaces
# §5: Job 1 pass accounting (inventory mode only).
_PASS_ID = None
_PASS_ITEM_COUNT = 0
_PASS_REJECTED_COUNT = 0
# §5 step-4 rescan mode: cancelled items bypass the manifest diff; every visited
# path is appended line-delimited to the collapse record visited file.
_RESCAN_CANCELLED: dict[str, dict] = {}  # normcase(source_path) -> job body
_RESCAN_VISITED_PATH = None
_RESCAN_PASS_ID = None  # collapse-<pass_id>-<epoch>, minted once per attempt
# §8/w_07:42-48: CLM_TEST_WEDGE_SLEEP_SEC is read ONLY when --test-wedge is on
# the command line. Without the flag the env var is never read, never acted on;
# Task Scheduler definitions never pass the flag, so a stray machine-env value
# cannot wedge a scheduled run. Armed in main() right after parse_args.
_TEST_WEDGE_ARMED = False
_TEST_WEDGE_SEC = 0.0

# FW v15 §9.2: per-cycle, per-file vision strike record — processing-run memory,
# reset at each processing cycle start (never shared with Job 1).
_VISION_FILE_STRIKES: dict[str, dict] = {}


def _reset_vision_strikes() -> None:
    _VISION_FILE_STRIKES.clear()
class _LeaseLostError(BaseException):
    """FW v15 §3.7: fatal lease signal — crosses every `except Exception`."""


def _walk_deadline_exceeded() -> bool:
    return _WALK_DEADLINE is not None and time.monotonic() >= _WALK_DEADLINE


def _batch_claim_deadline_exceeded() -> bool:
    return _BATCH_CLAIM_DEADLINE is not None and time.monotonic() >= _BATCH_CLAIM_DEADLINE


def _purge_budget_exhausted() -> bool:
    """§7: Job 3 outer budget. Reads CLM_PURGE_MAX_SEC + _PURGE_T0, no args."""
    if _PURGE_T0 is None:
        return False
    return CLM_PURGE_MAX_SEC > 0 and (time.monotonic() - _PURGE_T0) >= CLM_PURGE_MAX_SEC


def _purge_stop_reason() -> str | None:
    """§7 two checks: sub-budget (expected stop) OR total (safety net)."""
    if purge_deadline is not None and time.monotonic() >= purge_deadline:
        return "purge_deadline"
    if _purge_budget_exhausted():
        return "purge_budget_exhausted"
    return None


def _step_budget_exhausted() -> bool:
    """FW v15 §7: the inner-page budget check for purge/collapse-rescan loops.

    Inside Job 3 the purge owns the clock, so delegate to _purge_stop_reason() and
    honour BOTH watches - the 120s sub-budget (purge_deadline) and the 300s outer
    net. Reading only the outer net, as the pre-fix body did, let a site trusting
    this helper alone pass its window (the pairing at :1903/:1925/:3115/:3148 gave
    the rest). Outside Job 3 the legacy guard stands: _RUN_T0 (:76) is stamped at
    import, already spent by the qnight wait, so it would cut the rescan at row 1.
    """
    if _PURGE_T0 is not None:
        return _purge_stop_reason() is not None
    return _budget_exhausted()


def _save_purge_cursor(step: str, last_id: int) -> None:
    """§7: commit-then-save, always. temp+rename; failure counts, never fatal.

    FW-M8: the cursor is only "saved" once it is ON DISK. Build the new dict,
    write it via temp+rename, and advance the in-memory cursor ONLY on success.
    Pre-fix the memory was updated first, so a failed disk write still advanced
    the in-run cursor and a crash lost the continuation position.
    """
    global _SIDECAR_WRITE_FAILED, _SIDECAR_WRITE_FAILED_BY_SITE
    new_cursor = dict(_PURGE_CURSOR)
    new_cursor[step] = int(last_id)
    path = _HERE / "purge_cursor.json"
    try:
        tmp = str(path) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(new_cursor, fh)
        os.replace(tmp, path)
    except OSError as exc:
        _SIDECAR_WRITE_FAILED += 1
        _SIDECAR_WRITE_FAILED_BY_SITE["purge_cursor"] = _SIDECAR_WRITE_FAILED_BY_SITE.get("purge_cursor", 0) + 1
        _append_watcher_log("purge cursor write failed: " + err_type_and_tail(exc, 120))
        return
    _PURGE_CURSOR[step] = int(last_id)


def _load_purge_cursor() -> None:
    """§7: corrupt cursor file -> log + treat-as-absent (cursor file ONLY)."""
    global _PURGE_CURSOR
    path = _HERE / "purge_cursor.json"
    try:
        with open(path, encoding="utf-8") as fh:
            obj = json.load(fh)
        if isinstance(obj, dict):
            _PURGE_CURSOR = {str(k): int(v) for k, v in obj.items()}
    except FileNotFoundError:
        _PURGE_CURSOR = {}
    except (OSError, ValueError, TypeError):
        _append_watcher_log("purge_cursor corrupt; treating as absent")
        _PURGE_CURSOR = {}


def _checkpoint(phase: str, last_file: str) -> None:
    """§3.6: progress sidecar, main-thread-only, temp+rename; fail -> counter."""
    global _SIDECAR_WRITE_FAILED, _SIDECAR_WRITE_FAILED_BY_SITE
    if _ACTIVE_LEASE is None:
        return
    path = _HERE / f"folder_watcher_progress_{_ACTIVE_LEASE.name}.json"
    try:
        obj = {"pid": _ACTIVE_LEASE.identity[0], "epoch": _ACTIVE_LEASE.identity[1],
               "phase": phase, "last_file": last_file,
               "files_done": _PASS_ITEM_COUNT,
               "last_commit_at": time.time()}
        tmp = str(path) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False)
        os.replace(tmp, path)
    except OSError:
        _SIDECAR_WRITE_FAILED += 1
        _SIDECAR_WRITE_FAILED_BY_SITE["checkpoint"] = _SIDECAR_WRITE_FAILED_BY_SITE.get("checkpoint", 0) + 1


def _write_progress_sidecar(phase: str, last_file: str = "") -> None:
    _checkpoint(phase, last_file)


def _finish_run(summary: dict, db_path) -> None:
    """§3.6/§7: bin\\last_run.json via temp+rename; carries job tag + failures."""
    global _SIDECAR_WRITE_FAILED, _SIDECAR_WRITE_FAILED_BY_SITE
    try:
        obj = dict(summary)
        obj["job"] = _JOB_TAG
        obj["sidecar_write_failed"] = _SIDECAR_WRITE_FAILED
        obj["sidecar_write_failed_by_site"] = dict(_SIDECAR_WRITE_FAILED_BY_SITE)
        # FW-M9: per-category event counters so the monitor can recount real
        # errors separately from routine defers / instrumentation (S3).
        obj["watcher_events"] = dict(_WATCHER_EVENT_COUNTS)
        obj["finished_at"] = time.time()
        path = Path(db_path or MAIN_DB).parent / "bin" / "last_run.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = str(path) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False)
        os.replace(tmp, path)
    except OSError:
        _SIDECAR_WRITE_FAILED += 1
        _SIDECAR_WRITE_FAILED_BY_SITE["finish_run"] = _SIDECAR_WRITE_FAILED_BY_SITE.get("finish_run", 0) + 1


def _folder_verdict_truth(results: list) -> tuple[bool, bool, bool]:
    """FW-M14: ONE condition core for BOTH verdict paths (monolith + Job 1).

    DESIGN DECISION (claim M14, intent was undetermined -- recorded, not
    guessed): the two paths used to read different conditions from the same
    result dict (the monolith never asked inventory_complete, Job 1 did). The
    unified core reads the SAME three flags on both paths:
      folder_failed = any folder carries folder_failed / commit_failed
                      (the folder/commit outcome of the pass);
      file_errors   = any folder carries file_errors (per-file read/ingest
                      errors -- ok=False on BOTH paths, but NOT a folder
                      failure: the M7 abort and the C2 failed-beats-everything
                      pins keep file errors at status=partial / ingest=failed);
      partial       = any folder reports inventory_complete is False OR
                      processing_complete is False OR files_deferred_busy > 0
                      (either half of the work owed by the pass left unfinished;
                      FW-L9: a per-file busy defer keeps processing_complete=True
                      per the C2 pin, but the pending file IS unfinished work --
                      surface it as partial here instead of flipping the C2 flag).
    partial = any(r.get("inventory_complete") is False or r.get("processing_complete") is False
                  or int(r.get("files_deferred_busy") or 0) > 0 for r in results)
    overrun is partial, exit keyed on folder/commit failure only); Job 1 keeps
    exit 1 whenever not ok (the M7 marker/abort contract). Same dict -> same
    ok/status.
    """
    folder_failed = any(r.get("folder_failed") or r.get("commit_failed") for r in results)
    file_errors = any(r.get("file_errors") for r in results)
    partial = any(r.get("inventory_complete") is False or r.get("processing_complete") is False
                  or int(r.get("files_deferred_busy") or 0) > 0 for r in results)
    return folder_failed, file_errors, partial


def _run_folder_slices_accumulating(rows, process, remaining, clock, **kwargs):
    """FW-M14: run_folder_slices with DURABLE folder-failure flags.

    DESIGN DECISION (claim M14 slice-2 merge): watcher_scan.run_folder_slices
    accumulates counters and extends error lists across slices, but its merge
    OVERWRITES the boolean outcome flags with the second slice's values -- a
    first-slice folder_failed=True / commit_failed=True was erased by a clean
    retry (live 01/12: every partial block showed folderFailedTrue=0 despite
    WriterBusy folder errors). A folder failure is durable evidence about the
    PASS, not about one slice: once a slice failed the folder, the pass carries
    that failure even if the retry slice succeeds.

    watcher_scan.py is OUT of the Wave-3 write scope, so the correction lives
    here, in the watcher that owns both call sites: each slice result is
    shadow-copied and its folder_failed / commit_failed are OR-accumulated per
    row BEFORE the library sees it. The library merge then overwrites a flag
    only with a value that already carries every earlier slice's failure, and
    its processing_complete recompute (which reads the accumulated flags)
    stays honest. The library itself is unchanged; counters and error lists
    keep their existing accumulate/extend semantics.
    """
    from clm_lib.watcher_scan import run_folder_slices
    durable: dict = {}

    def tracked(row, deadline, paths):
        result = dict(process(row, deadline, paths))
        key = row[0]
        ff, cf = durable.get(key, (False, False))
        ff = ff or bool(result.get("folder_failed"))
        cf = cf or bool(result.get("commit_failed"))
        durable[key] = (ff, cf)
        if ff:
            result["folder_failed"] = True
        if cf:
            result["commit_failed"] = True
        return result

    return run_folder_slices(rows, tracked, remaining, clock, **kwargs)


def _budget_exhausted() -> bool:
    """True khi run nay da tieu het RUN_MAX_SEC. 0/am = tat tran (test, backfill)."""
    return RUN_MAX_SEC > 0 and (time.monotonic() - _RUN_T0) >= RUN_MAX_SEC


# PDF vision-augment (2026-08-18): a page WITH a text layer still loses all its
# purely-graphic content (logo shapes, colour swatches, photos, diagrams). A text
# page whose extracted text is SHORTER than VISION_PDF_AUGMENT_MAX_CHARS is ALSO
# rendered and described by vision, appended under a "[trang N · vision]" marker.
# Pages already rich in text are left text-only (vision adds little there and
# costs ~1-2 min/page). Requires CLM_VISION_INGEST=1 (the vision runtime gate).
#
# CLM_VISION_PDF_AUGMENT accepts:
#   0/off   - never augment (the fast text pipeline is unchanged).
#   1/on    - always augment every short page of every PDF.
#   auto    - (DEFAULT, 2026-08-18 Anh) per-file decision: a cheap pypdf-only
#             pre-scan measures how graphic a PDF is (fraction of short-text
#             pages). Augment ONLY files whose graphic fraction >=
#             VISION_PDF_AUGMENT_AUTO_RATIO, so a text-heavy book skips vision
#             entirely while a design deck opts in by itself — self-tuning, no
#             per-file flag needed.
_augment_raw = os.environ.get("CLM_VISION_PDF_AUGMENT", "auto").strip().lower()
VISION_PDF_AUGMENT_MODE = (
    "on" if _augment_raw in ("1", "true", "on", "yes")
    else "auto" if _augment_raw == "auto"
    else "off"
)
# Back-compat alias: truthy in on/auto, falsy in off.
VISION_PDF_AUGMENT = VISION_PDF_AUGMENT_MODE in ("on", "auto")
try:
    VISION_PDF_AUGMENT_MAX_CHARS = int(os.environ.get("CLM_VISION_PDF_AUGMENT_MAX_CHARS", "60"))
except (TypeError, ValueError):
    VISION_PDF_AUGMENT_MAX_CHARS = 60
# auto mode: augment a PDF only when this fraction of its pages are short-text.
try:
    VISION_PDF_AUGMENT_AUTO_RATIO = float(os.environ.get("CLM_VISION_PDF_AUGMENT_AUTO_RATIO", "0.30"))
except (TypeError, ValueError):
    VISION_PDF_AUGMENT_AUTO_RATIO = 0.30
SKIP_DIRS = {
    "__pycache__", "node_modules", ".git", ".hg", ".svn", "venv",
    ".venv", "site-packages", "dist", "build", ".tox", ".mypy_cache",
    ".pytest_cache", ".ruff_cache",
}
# Fix-4 (2026-08-20): dead-run artifact dirs. SKIP_DIRS above is about BUILD
# output; this set is about RUNS THAT ALREADY FAILED - failed-run dumps, reject
# piles, scratch trees. toolQ la thu thu tra loi, khong phai kho chua: mot lan
# chay that bai hom 2026-08-02 khong con la tri thuc, no chi lam loang RAG va
# ton embed budget.
#
# Do thuc te 2026-08-20 trong librarian.db (probe_junkdir): quy tac theo TEN
# THU MUC nay khop 14062 raw_turns va TAT CA deu thuoc Z5 - zero collateral tren
# Z1/Z2/Z3/Z4/Z6. Chi tiet: '_failed_runs' 11167 row (archive\campaign_qsleep_
# failed_20260802T082531Z), '_failed' 2895 row (qsleep\runs\_failed).
#
# CO Y KHONG chan ten "archive": 33 row con lai duoi archive\cleanup-20260730\
# la ban luu file that (manifest.json, bin\*.py) - do la lich su co ich, khac
# han mot dong log cua run chet. Chan theo dau hieu "da that bai" chu khong chan
# theo "da cu".
#
# Tat bang CLM_SKIP_DEAD_RUN_DIRS=0 neu can ingest lai ca cay failed-run.
DEAD_RUN_DIRS = {
    "_failed", "_failed_runs", "_rejected", "_trash", "_scratch",
}

# Fix-AAH 2026-08-23: hai cay runtime cua qsleep. KHONG dua vao DEAD_RUN_DIRS
# du no tien hon: DEAD_RUN_DIRS con la nguon su that cua
# hard_purge_dead_run_derived(), nen them ten vao do se dong thoi bat purge
# xoa 24695 row hien co - mot hanh dong xoa chua duoc phep. Tap nay CHI chan
# ingress moi.
#
# Khop theo DUONG DAN (qsleep\\runs, qsleep\\queue) chu khong theo ten tran
# 'runs'/'queue': ten do qua chung. Do 2026-08-23 tren cay ToolQ: dung 2 thu
# muc khop va ca hai deu nam duoi qsleep, nen hom nay hai cach cho cung ket
# qua - nhung khop theo duong dan van dung khi mai nay co ai them mot thu muc
# 'runs' o cho khac.
_QSLEEP_RUNTIME_SEGMENTS = (
    os.path.join("qsleep", "runs"),
    os.path.join("qsleep", "queue"),
)


def _skip_qsleep_runtime_enabled() -> bool:
    """CLM_SKIP_QSLEEP_RUNTIME feature flag (lazy env, default ON)."""
    return os.environ.get("CLM_SKIP_QSLEEP_RUNTIME", "1").strip().lower() not in (
        "0", "false", "off", "no")


def _is_qsleep_runtime(dirpath: str) -> bool:
    """True khi dirpath nam trong qsleep\\runs hoac qsleep\\queue.

    So sanh tren ban da chuan hoa dau phan cach + lower, nen dung ca khi
    duong dan den tu config dung '/'.
    """
    norm = str(dirpath).replace("/", os.sep).replace(chr(92), os.sep).lower()
    return any(
        (seg.lower() + os.sep) in (norm + os.sep)
        for seg in _QSLEEP_RUNTIME_SEGMENTS
    )


# Fix-AAJ 2026-08-23 (Bug 2): LOG CUA CHINH toolQ. Khac _QSLEEP_RUNTIME_SEGMENTS
# (job flag / queue), day la log van hanh: rerank.log, metadata.log, embed.log,
# clusters_manifest.jsonl, ledger cua qnight. Do duoc tren librarian.db ngay
# 2026-08-23: <ToolQ>\qsleep\ledger 8582 row / 36 file (810 con captured),
# <ToolQ>\logs 1769 row / 142 file (196 captured) = 10351 row tu chinh minh.
# Rieng rerank.log sinh 377 row. Doc lai log cua minh khong tra loi duoc cau
# hoi nao cua Anh, nhung no an ngan sach distill 500 row/chu ky.
#
# NEO THEO ROOT, KHONG THEO TEN: "logs" la ten qua pho bien - watched_folders co
# the tro tao mot du an khac cung co thu muc logs, va do la tri thuc that. Chi
# chan dung 2 cay duoi ROOT cua toolQ. Watcher khong co hang ROOT nao, chi co
# _HERE = <ToolQ>\bin, nen root = _HERE.parent.
#
# CO Y KHONG prune (giong Fix-AAH, khac Fix-4): prune se lam 10351 row DANG SONG
# roi khoi current_files -> removal-detect va apply_ttl() se soft-delete chung
# voi nhan sai "source file removed". Duong dung la filtered_out: row cu giu
# nguyen, chi chan file MOI vao. Xoa 10351 row cu la mot hanh dong DESTRUCTIVE
# rieng, phai duoc Anh duyet theo dung tap da liet ke.
_TOOLQ_ROOT_FOR_LOGS = _HERE.parent
_SELF_LOG_DIRS = (
    _TOOLQ_ROOT_FOR_LOGS / "logs",
    _TOOLQ_ROOT_FOR_LOGS / "qsleep" / "ledger",
    _TOOLQ_ROOT_FOR_LOGS / "qsleep" / "locks",
    _TOOLQ_ROOT_FOR_LOGS / "qsleep" / "backups",
    _TOOLQ_ROOT_FOR_LOGS / "backups",
    _TOOLQ_ROOT_FOR_LOGS / "locks",
)


def _skip_self_logs_enabled() -> bool:
    """CLM_SKIP_SELF_LOGS feature flag (lazy env, default ON)."""
    return os.environ.get("CLM_SKIP_SELF_LOGS", "1").strip().lower() not in (
        "0", "false", "off", "no")


def _is_self_log(dirpath: str) -> bool:
    r"""True khi dirpath la <ToolQ>\logs / <ToolQ>\qsleep\ledger hoac con cua chung.

    So khop theo TIEN TO DUONG DAN TUYET DOI (khong theo ten thu muc), nen mot
    du an khac co thu muc "logs" van duoc ingest binh thuong.
    """
    from clm_lib.ingest_content_policy import operational_file_reason
    if operational_file_reason(dirpath) == "operational_source":
        return True
    norm = str(dirpath).replace("/", os.sep).replace(chr(92), os.sep).lower()
    if not norm.endswith(os.sep):
        norm += os.sep
    for base in _SELF_LOG_DIRS:
        b = str(base).replace("/", os.sep).replace(chr(92), os.sep).lower()
        if not b.endswith(os.sep):
            b += os.sep
        if norm.startswith(b):
            return True
    return False


# FW-H2 (2026-12-02): the watcher's OWN runtime sidecars live in bin/ (_HERE).
# bin/ also holds real source (.py/.md knowledge) that MUST stay ingestible, so
# bin/ is NOT pruned and NOT added to _SELF_LOG_DIRS. Instead the exact sidecar
# files are FILTERED (Fix-AAE/AAH semantics: recorded in filtered_out, kept out of
# the data inventory) so a transient read error on a heartbeat being temp+rename-
# replaced can never raise OSError -> file_errors=1 -> exit 1, and existing rows
# survive removal-detect / apply_ttl (no destructive soft-delete).
#
# Match is anchored to _HERE by absolute path, NOT by bare name: another watched
# project that happens to have a bin/last_run.json keeps ingesting it.
#   exact names : last_run.json, purge_cursor.json, purge_escalation_state.json
#   name forms  : folder_watcher_heartbeat_<name>.json, folder_watcher_progress_<name>.json
#                 pass_<int>.json, collapse_<int>.json  (+ .visited / .corrupt-* / .tmp)
# R2-F3: matching is constrained to the PRODUCER name forms, not bare startswith()
# prefixes -- a real source sharing a prefix (pass_notes.md, collapse_analysis.py,
# folder_watcher_heartbeat_guide.md) must stay ingestible. A .py / .md file is
# NEVER a sidecar; pass_/collapse_ require an integer id and a .json base.
# Off via CLM_SKIP_SELF_BIN_SIDECARS=0 (default ON), mirroring CLM_SKIP_SELF_LOGS.
_SELF_BIN_SIDECAR_EXACT = frozenset({
    "last_run.json", "purge_cursor.json", "purge_escalation_state.json",
})


def _skip_self_bin_sidecars_enabled() -> bool:
    """CLM_SKIP_SELF_BIN_SIDECARS feature flag (lazy env, default ON)."""
    return os.environ.get("CLM_SKIP_SELF_BIN_SIDECARS", "1").strip().lower() not in (
        "0", "false", "off", "no")


def _ascii_digits(s: str) -> bool:
    """FW-H2-N2: True only for a non-empty run of ASCII [0-9].

    str.isdigit() also accepts Unicode digits ("²", "①", "٢", fullwidth,
    Devanagari, subscript) that are outside the producer's integer domain:
    _PASS_ID = int(time.time()) and the quarantine timestamp
    str(int(time.time())) only ever mint ASCII digits. A real source named
    pass_².json / collapse_①.json must stay ingestible.
    """
    return s.isascii() and s.isdigit()


def _self_bin_sidecar_name_form(name: str) -> bool:
    """R2-F3 / FW-H2-N1 / FW-H2-N2: True only for the watcher's producer sidecar
    name forms (lowercased).

    pass_<int>.json / collapse_<int>.json (+ collapse_<int>.visited) and their
    .tmp variants; folder_watcher_heartbeat_<name>.json /
    folder_watcher_progress_<name>.json (+ .tmp). A .py / .md source, or a
    pass_/collapse_ stem that is not an integer id, is NOT a sidecar.

    FW-H2-N1: the quarantine variant is accepted ONLY in the exact producer
    form <sidecar>.corrupt-<digits> -- _quarantine_unreadable_collapses renames
    with str(int(time.time())) and nothing follows the timestamp. Stripping at
    the first ".corrupt-" substring (the R1 code) also matched real sources
    like collapse_42.json.corrupt-notes.md, silently omitting them. A non-digit
    tail or any trailing extension is not a producer form.

    FW-H2-N2: every digit run (id stems AND the quarantine tail) must be
    ASCII-only via _ascii_digits -- isdigit() alone admitted Unicode digits
    the producer never emits, filtering real pass_².json-style sources.
    """
    base = name
    if base.endswith(".tmp"):
        base = base[:-4]
    elif ".corrupt-" in base:
        base, _, tail = base.rpartition(".corrupt-")
        if not _ascii_digits(tail):
            return False
    for prefix in ("folder_watcher_heartbeat_", "folder_watcher_progress_"):
        if base.startswith(prefix):
            return len(base) > len(prefix) and base.endswith(".json")
    for prefix in ("pass_", "collapse_"):
        if base.startswith(prefix):
            stem = base[len(prefix):]
            if stem.endswith(".json"):
                return _ascii_digits(stem[:-5])
            if prefix == "collapse_" and stem.endswith(".visited"):
                return _ascii_digits(stem[:-8])
            return False
    return False


def _is_self_bin_sidecar(fp) -> bool:
    """True when fp is one of ToolQ's own runtime sidecars directly under _HERE.

    Anchored to _HERE (bin/) by normalized absolute path; a similarly named file
    in any other directory (including another project's bin/) is NOT matched.
    R2-F3: the name must also be a producer sidecar form, so real bin/ .py/.md
    sources sharing a prefix are never filtered.
    """
    try:
        parent = os.path.normcase(os.path.abspath(str(Path(fp).parent)))
        here = os.path.normcase(os.path.abspath(str(_HERE)))
    except (OSError, ValueError):
        return False
    if parent != here:
        return False
    name = Path(fp).name.lower()
    if name in _SELF_BIN_SIDECAR_EXACT:
        return True
    return _self_bin_sidecar_name_form(name)


def _dead_run_dirs_enabled() -> bool:
    """CLM_SKIP_DEAD_RUN_DIRS feature flag (lazy env, default ON)."""
    return os.environ.get("CLM_SKIP_DEAD_RUN_DIRS", "1").strip().lower() not in (
        "0", "false", "off", "no")


MAX_FILE_MB = 5.0


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _code_dump_filter_enabled() -> bool:
    """CLM_CODE_DUMP_FILTER feature flag (lazy env, default ON).

    D1 ingress policy: raw code-dump files (e.g. whole *.py/*.ts source files
    picked up by the folder watcher) must NOT enter raw_turns anymore — they
    flood RAG with extractive noise. Set CLM_CODE_DUMP_FILTER=0 to restore the
    pre-D1 behaviour (everything ingested). Anything already in the DB stays;
    the flag only gates NEW inserts.
    """
    return os.environ.get("CLM_CODE_DUMP_FILTER", "1").strip().lower() not in ("0", "false", "off", "no")


def _code_dump_filter_reason(writer: str, path: str, content: str) -> str | None:
    """Return the reject reason when this content would be a raw code-dump, else None.

    Uses clm_lib.code_classifier; honour the curated allowlist (docs/, memory/,
    CLM_CODE_ALLOW_EXT) so legitimate knowledge keeps flowing.
    """
    if not _code_dump_filter_enabled():
        return None
    try:
        cls = classify_record(
            writer=writer, source_type="file", source_path=path, text=content,
        )
    except Exception:
        # Fail-open: classifier must never block ingestion on its own error.
        return None
    if is_code_dump(cls):
        return cls.reason
    return None


def _record_code_dump_reject(conn: sqlite3.Connection, path: str, zone: str, reason: str) -> None:
    """Metric/audit trail for a rejected code-dump. Insert a filter_events row.

    Never raises — the watcher must keep scanning even if the audit insert fails
    (e.g. on a legacy schema without filter_events).
    """
    try:
        event_id = hashlib.sha256(f"code_dump_reject|{path}|{reason}".encode("utf-8")).hexdigest()[:32]
        conn.execute(
            "INSERT OR IGNORE INTO filter_events(event_id, action, actor, reason, query, match_json, "
            "affected_json, affected_count, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                f"code_dump_reject-{event_id}",
                "code_dump_reject",
                "folder_watcher",
                reason,
                path,
                json.dumps({"zone": zone, "path": path, "reason": reason}, ensure_ascii=False),
                "[]",
                0,
                utc_now(),
            ),
        )
    except sqlite3.OperationalError:
        pass


def chunk_text(text: str, max_chars: int = MAX_CHUNK_CHARS):
    if len(text) <= 10000:
        return [(text, 1, text.count("\n") + 1)]
    chunks = []
    pos = 0
    line = 1
    while pos < len(text):
        end = min(pos + max_chars, len(text))
        if end < len(text):
            br = text.rfind("\n\n", pos, end)
            if br > pos + max_chars // 2:
                end = br + 2
        chunk = text[pos:end]
        next_line = line + chunk.count("\n")
        chunks.append((chunk, line, next_line))
        line = next_line
        pos = end
    return chunks


def walk_files(root: Path, recursive: bool = True, scan_errors: list[str] | None = None,
               filtered_out: set[str] | None = None, *, cursor=None):
    """Yield allowed text files and report any incomplete inventory loudly.

    Fix-AAE 2026-08-23 (Bug #13): `filtered_out` thu cac duong dan CON TREN DIA
    ma bi loai vi CHINH SACH (qua size cap, anh khi vision off, access.log).
    Truoc day chung roi khoi inventory khong dau vet, nen removal-detect trong
    watch_folder() coi la "da bi xoa khoi dia" va soft-delete voi nhan sai
    "folder_watcher: source file removed". Ext ngoai TEXT_EXT_ALLOWLIST va
    .db/.bak/.pyc KHONG duoc dua vao day: chung chua bao gio thuoc pham vi
    ingest, nen mot row cua chung trong DB dung la rac can don.
    """
    errors = scan_errors if scan_errors is not None else []

    def _on_walk_error(exc: OSError) -> None:
        errors.append(f"walk error: {exc}")

    def _filtered(p: Path) -> None:
        if filtered_out is not None:
            filtered_out.add(str(p))

    _skip_dead = _dead_run_dirs_enabled()
    _skip_qsleep_runtime = _skip_qsleep_runtime_enabled()
    _skip_self_logs = _skip_self_logs_enabled()
    _skip_self_bin_sidecars = _skip_self_bin_sidecars_enabled()
    _blocked = SKIP_DIRS | DEAD_RUN_DIRS if _skip_dead else SKIP_DIRS
    from clm_lib.ingest_paths import walk_contained
    source = (cursor.directories(walk_contained, recursive, _on_walk_error, onfiltered=_filtered) if cursor else
              walk_contained(root, recursive=recursive, onerror=_on_walk_error, onfiltered=_filtered))
    for dirpath, dirnames, filenames in source:
        if cursor is None and _budget_exhausted():
            errors.append("inventory budget exhausted; scan incomplete")
            return
        # Fix-4: prune in place so os.walk never descends into a dead-run tree at
        # all - that is what keeps the 13239-file archive\\...\\_failed_runs dump off
        # an HDD instead of merely discarding it after the stat.
        dirnames[:] = [
            d for d in dirnames
            if d not in _blocked and d.lower() not in _blocked and not d.startswith(".")
        ]
        # Fix-AAH: hai cay runtime cua qsleep (runs\\, queue\\) la SAN PHAM cua
        # toolQ, khong phai tri thuc dau vao: job flag, lease, progress json,
        # candidate queue. Do duoc 2026-08-23: 19355 file allowlist tren dia da
        # sinh 24695 raw_turns va 13163 distilled_points - toan bo la log cua
        # chinh minh, doc lai khong tra loi duoc cau hoi nao cua Anh.
        #
        # CO Y KHONG prune thu muc (khac Fix-4 voi DEAD_RUN_DIRS): prune se lam
        # 24695 row DANG SONG roi khoi current_files, va removal-detect trong
        # watch_folder() cung apply_ttl() deu lay current_files lam bang chung
        # "file con tren dia" -> chung se bi soft-delete voi nhan sai "source
        # file removed", tuc la mot lan xoa du lieu khong ai yeu cau. Duong dung
        # la filtered_out - dung ngu nghia Fix-AAE da dat ra: "con tren dia
        # nhung bi policy loai". Row cu giu nguyen, chi chan file MOI vao.
        # Chi phi enumerate do duoc: 0.18 s cho 19355 file (0.74 s neu con stat).
        #
        # Tat bang CLM_SKIP_QSLEEP_RUNTIME=0.
        # Fix-AAJ 2026-08-23 (Bug 2): cung ngu nghia "filter, dung prune" ap cho
        # LOG CUA CHINH toolQ (<ToolQ>\logs, <ToolQ>\qsleep\ledger) - xem chu
        # thich day du tai _is_self_log(). Tat bang CLM_SKIP_SELF_LOGS=0.
        if (_skip_qsleep_runtime and _is_qsleep_runtime(dirpath)) or (
                _skip_self_logs and _is_self_log(dirpath)):
            for fn in filenames:
                if os.path.splitext(fn)[1].lower() in TEXT_EXT_ALLOWLIST:
                    _filtered(Path(dirpath) / fn)
            continue
        for fn in filenames:
            if cursor is None and _budget_exhausted():
                errors.append("inventory budget exhausted; scan incomplete")
                return
            ext = os.path.splitext(fn)[1].lower()
            if ext not in TEXT_EXT_ALLOWLIST:
                continue
            fp = Path(dirpath) / fn
            if fp.name == "librarian.db" or fp.suffix in (".db", ".db-wal", ".db-shm", ".bak", ".pyc"):
                continue
            # FW-H2: ToolQ's own bin/ runtime sidecars (heartbeat, last_run, purge
            # cursor/state, progress, pass/collapse markers) are FILTERED, not
            # pruned: recorded present so removal-detect / apply_ttl keep their
            # rows, but never read as data (a transient heartbeat read error must
            # not become file_errors=1). Real bin/ .py/.md source is unaffected.
            if _skip_self_bin_sidecars and _is_self_bin_sidecar(fp):
                _filtered(fp)
                continue
            # Image files only enter the inventory when vision ingest is enabled;
            # otherwise the text-only pipeline ignores them (no empty rows).
            # Fix-AAE: van la "filtered", khong phai "removed" - neu khong, mot
            # cycle chay voi CLM_VISION_INGEST=0 se xoa sach anh da ingest va
            # bat lai phai vision-describe lai tu dau (~283 s/anh).
            if ext in IMAGE_EXT and not VISION_INGEST_ENABLED:
                _filtered(fp)
                continue
            # FixQ-2807: HTTP access logs (e.g. orchestrator_access.log) are pure request-line
            # noise - they flooded Z2 with 1371 captured junk turns. Never ingest them.
            if "access.log" in fn.lower():
                _filtered(fp)
                continue
            try:
                st = fp.stat()
            except OSError as exc:
                errors.append(f"stat error; inventory incomplete: {fp}: {exc}")
                continue
            if ext in PDF_EXT:
                _cap_mb = MAX_PDF_MB
            elif ext in IMAGE_EXT:
                _cap_mb = MAX_IMAGE_MB
            else:
                _cap_mb = MAX_FILE_MB
            if st.st_size > _cap_mb * 1024 * 1024:
                # Fix-AAE: file vuot cap van TON TAI. Bang chung: orchestrator.log
                # 8.18 MB bi soft-delete 2026-08-21T11:31:13 du dang duoc ghi.
                _filtered(fp)
                continue
            yield (str(fp), st.st_mtime, st.st_size)
        if not recursive and cursor is None:
            break


def _content_digest(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def _vision_describe(image_bytes: bytes, prompt: str, mime: str = "image/png",
                     outcome: dict | None = None, *, slice_deadline: float | None = None) -> str | None:
    """Describe an image via the local Qwen-VL server (mmproj on :8088).

    OpenAI typed-content + base64 data URI (verified format). enable_thinking is
    forced off or the thinking block eats the token budget and content is empty.
    Best-effort: any failure (vision off, server down, no mmproj) returns None so
    the caller skips the file — never blocks the folder scan.

    FW v15 §9.2: timeout cap min(180s, remaining); remaining < 60s -> defer with
    NO call and NO failure count. `outcome` is a caller-owned out-param record,
    set True ONLY on a client-side timeout (TimeoutError/socket.timeout as
    exc.reason, or raised directly) — never on refused/DNS/HTTPError/guard-trip.
    The caller MUST pass a FRESH {'timed_out': False} dict per call. A timeout
    does NOT increment _VISION_FAILURES (the per-file strike rule handles a
    consistently-slow backend); HTTPError and non-timeout URLError DO.
    """
    global _VISION_FAILURES
    # FW v15 §3.2 check point: _vision_describe entry. One decode is 40-90s per
    # page, so the lease is verified BEFORE the call, never only after it.
    if _ACTIVE_LEASE is not None and not _ACTIVE_LEASE.check_lease():
        raise _LeaseLostError("folder_watcher lease lost before vision call")
    if not VISION_INGEST_ENABLED or _budget_exhausted() or _VISION_FAILURES >= 3:
        return None
    remaining = (RUN_MAX_SEC - (time.monotonic() - _RUN_T0)) if RUN_MAX_SEC > 0 else 180.0
    # FW-M4: the folder slice is a SECOND, tighter window. Cap the call by the
    # slice remaining so one decode cannot overrun the slice and swallow the next
    # scheduled trigger. The <60s floor below then defers cleanly (no call).
    if slice_deadline is not None:
        remaining = min(remaining, slice_deadline - time.monotonic())
    if remaining < 60.0:
        # §9.2 floor: never start a call that will time out; defer cleanly.
        return None
    t0 = time.monotonic()
    # The imports are hoisted OUT of the try block: the `except HTTPError` /
    # `except URLError` / socket.timeout handlers below span the whole block, so
    # names bound inside it are only conditionally bound. They are stdlib, and
    # the early returns above (vision off / budget / breaker / the 9.2 floor)
    # are what keep them lazy when vision is disabled.
    import base64 as _b64
    import socket
    import urllib.request as _ur
    from urllib.error import HTTPError, URLError
    try:
        b64 = _b64.b64encode(image_bytes).decode("ascii")
        payload = {
            "model": "qwen-local",
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": prompt},
                {"type": "image_url", "image_url": {"url": "data:%s;base64,%s" % (mime, b64)}},
            ]}],
            "temperature": 0.2, "max_tokens": 900,
            "chat_template_kwargs": {"enable_thinking": False},
        }
        req = _ur.Request(VISION_URL, data=json.dumps(payload).encode("utf-8"),
                          headers={"Content-Type": "application/json"}, method="POST")
        timeout = min(180.0, remaining)
        try:
            with _ur.urlopen(req, timeout=timeout) as response:
                raw = response.read(4 * 1024 * 1024 + 1)
        except HTTPError as exc:
            exc.close()
            raise
        if len(raw) > 4 * 1024 * 1024:
            raise ValueError("vision response too large")
        resp = json.loads(raw.decode("utf-8"))
        msg = ((resp.get("choices") or [{}])[0]).get("message") or {}
        text = msg.get("content")
        if not isinstance(text, str) or not text.strip():
            raise ValueError("vision response lacks text")
        return text.strip()
    except HTTPError:
        # Backend alive but errored (4xx/5xx): counts toward the breaker.
        _VISION_FAILURES += 1
        return None
    except URLError as exc:
        if isinstance(exc.reason, (TimeoutError, socket.timeout)):
            if outcome is not None:
                outcome["timed_out"] = True
            return None  # timeout: NOT a breaker strike (§9.2)
        _VISION_FAILURES += 1  # refused / DNS / other transport error
        return None
    except (TimeoutError,):
        if outcome is not None:
            outcome["timed_out"] = True
        return None
    except Exception:
        _VISION_FAILURES += 1
        return None
    finally:
        # §12 instrumentation: per-page vision time (the FW log had ZERO such
        # lines; the 180s cap is a starting value pending this measurement).
        _append_watcher_log("vision_sec=%.3f" % (time.monotonic() - t0), event="info")


def _read_pdf_text(path: str, *, slice_deadline: float | None = None) -> str | None:
    """Extract a PDF's text, one block per page with a '[trang N]' marker.

    Text-layer pages use pypdf. Pages with no text layer (scanned/image) are
    rendered to PNG (pymupdf) and described by the Qwen-VL vision model when
    CLM_VISION_INGEST=1; otherwise they are skipped. A decode failure or budget
    exhaustion returns None for the whole file, preserving its last complete copy.

    FW-M4: slice_deadline (monotonic) bounds the whole visit - the prescan, the
    page loop and every vision call - so one PDF cannot overrun the folder slice.
    """
    global _VISION_FAILURES
    # FW v15 §9.2: entry time IS the file-start time (one call per file).
    file_t0 = time.monotonic()
    _attempted = 0
    _timed_out = 0
    try:
        import importlib
        _pypdf = importlib.import_module("pypdf")
        from io import BytesIO
        from clm_lib.ingest_paths import read_contained
        pdf_bytes = read_contained(path, int(MAX_PDF_MB * 1024 * 1024))
        reader = _pypdf.PdfReader(BytesIO(pdf_bytes))
    except Exception:
        return None
    parts: list[str] = []
    _doc = None

    def _render(page_index: int) -> bytes | None:
        # Lazily open the pymupdf doc once and rasterise one page to PNG.
        nonlocal _doc
        try:
            if _doc is None:
                import importlib
                _fitz = importlib.import_module("pymupdf")
                _doc = _fitz.open(stream=pdf_bytes, filetype="pdf")
            return _doc[page_index].get_pixmap(dpi=VISION_PDF_DPI).tobytes("png")
        except Exception:
            return None

    try:
        # Pre-scan the text layer once (pypdf only, no vision cost) so both the loop
        # below and the 'auto' augment decision share it. page_texts[i] is page i+1.
        page_texts: list[str] = []
        for page in reader.pages:
            if slice_deadline is not None and time.monotonic() >= slice_deadline:
                return None
            if _budget_exhausted():
                return None
            try:
                page_texts.append((page.extract_text() or "").strip())
            except Exception:
                page_texts.append("")
        # Decide augmentation for THIS file. 'on' always augments short pages; 'auto'
        # only does so when the PDF is graphic-heavy — the fraction of short-text
        # pages (that still have SOME text, i.e. not full-scan) meets the ratio. A
        # text-heavy book therefore skips vision entirely; a design deck opts in.
        augment_this_file = False
        if VISION_INGEST_ENABLED and VISION_PDF_AUGMENT_MODE == "on":
            augment_this_file = True
        elif VISION_INGEST_ENABLED and VISION_PDF_AUGMENT_MODE == "auto" and page_texts:
            _short = sum(1 for t in page_texts if 0 < len(t) < VISION_PDF_AUGMENT_MAX_CHARS)
            _with_text = sum(1 for t in page_texts if t)
            if _with_text:
                augment_this_file = (_short / _with_text) >= VISION_PDF_AUGMENT_AUTO_RATIO
        for i, txt in enumerate(page_texts, 1):
            # FW-M4: the folder slice bounds this visit too - stop at the slice
            # deadline so a multi-page PDF cannot swallow the next trigger.
            if slice_deadline is not None and time.monotonic() >= slice_deadline:
                return None
            # FW v15 §9.2: per-file 300s wall-clock budget, checked BETWEEN pages.
            # A page STARTED before the deadline may run past it (one in-flight
            # POST <=180s). Deadline reached -> defer remaining pages, not fail.
            if time.monotonic() - file_t0 >= 300.0:
                return None
            if _budget_exhausted():
                return None
            if txt:
                parts.append("[trang %d]\n%s" % (i, txt))
                # Vision-augment: a text page that is graphic-heavy (little extracted
                # text) also gets a vision description so logo/colour/photo content is
                # not lost. Rich-text pages are skipped — vision adds little there.
                if augment_this_file and len(txt) < VISION_PDF_AUGMENT_MAX_CHARS:
                    png = _render(i - 1)
                    if png is None:
                        return None
                    if png is not None:
                        outcome = {"timed_out": False}
                        desc = _vision_describe(
                            png,
                            "Đây là một trang trong tài liệu thiết kế/cẩm nang. Phần chữ "
                            "đã được trích riêng, hãy TẬP TRUNG mô tả phần đồ họa: hình "
                            "ảnh, logo, biểu đồ, bố cục, màu sắc — bằng tiếng Việt, ngắn gọn.",
                            outcome=outcome,
                            slice_deadline=slice_deadline,
                        )
                        _attempted += 1
                        if outcome["timed_out"]:
                            _timed_out += 1
                        if not desc or _budget_exhausted():
                            return None
                        parts.append("[trang %d · vision]\n%s" % (i, desc))
                continue
            # No text layer on this page -> vision (only if enabled).
            if not VISION_INGEST_ENABLED:
                continue
            png = _render(i - 1)
            if png is None:
                return None
            outcome = {"timed_out": False}
            desc = _vision_describe(
                png,
                "Đây là một trang tài liệu dạng ảnh/scan. Trích xuất toàn bộ chữ đọc được "
                "và mô tả ngắn gọn hình ảnh/bố cục bằng tiếng Việt.",
                outcome=outcome,
                slice_deadline=slice_deadline,
            )
            _attempted += 1
            if outcome["timed_out"]:
                _timed_out += 1
            if not desc or _budget_exhausted():
                return None
            parts.append("[trang %d]\n%s" % (i, desc))
        if not parts:
            return None
        return "\n\n".join(parts)
    except Exception:
        return None
    finally:
        # FW v15 §9.2: strike evaluated WHENEVER the file ends — including the
        # `not desc` abort exits, which never reach a natural file end. Every
        # ATTEMPTED vision call timed out (>=1 attempt) -> ONE strike toward the
        # 3-strike breaker; zero-attempt files (floor/guard) never count.
        if _attempted:
            _VISION_FILE_STRIKES[path] = {"attempted": _attempted, "timed_out": _timed_out}
            if _timed_out == _attempted:
                _VISION_FAILURES += 1
        for resource in (_doc, reader):
            close = getattr(resource, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:
                    pass


def _read_image_file(path: str, *, slice_deadline: float | None = None) -> str | None:
    """Describe a standalone image file via vision; None when disabled/failed.

    FW-M4: slice_deadline caps the single vision call to the folder slice window.
    """
    if not VISION_INGEST_ENABLED:
        return None
    try:
        from clm_lib.ingest_paths import read_contained
        data = read_contained(path, int(MAX_IMAGE_MB * 1024 * 1024))
    except Exception:
        return None
    ext = os.path.splitext(path)[1].lower().lstrip(".")
    mime = "image/jpeg" if ext in ("jpg", "jpeg") else "image/%s" % (ext or "png")
    # FW v15 §9.2: an image is a single-call "file". Fresh out-param per call;
    # a timed-out image counts as ONE per-file strike (never from `not desc`).
    outcome = {"timed_out": False}
    desc = _vision_describe(
        data,
        "Mô tả nội dung ảnh này bằng tiếng Việt: trích mọi chữ đọc được và mô tả "
        "ngắn gọn hình ảnh/biểu đồ/bố cục.",
        mime=mime,
        outcome=outcome,
        slice_deadline=slice_deadline,
    )
    if outcome["timed_out"]:
        global _VISION_FAILURES
        _VISION_FAILURES += 1
    if not desc:
        return None
    return "[ảnh] %s\n%s" % (os.path.basename(path), desc)


def _read_file(path: str, on_skip=None, *, slice_deadline: float | None = None) -> str | None:
    """Read a file for ingest. Returns None when the file must be skipped.

    on_skip, when given, is called with a short reason string for skips that
    are NOT read errors (currently: "undecodable"), so callers can count
    them separately from I/O failures.

    FW-M4: slice_deadline (monotonic) bounds a single file visit so one slow
    vision decode / multi-page PDF cannot overrun the folder slice and swallow
    the next scheduled trigger. It is forwarded to the PDF / image readers and
    on to _vision_describe. None (the default) keeps the legacy run-budget-only
    behaviour for callers without a slice context (e.g. ingest_file fallbacks).
    """
    ext = os.path.splitext(path)[1].lower()
    if ext in PDF_EXT:
        return _read_pdf_text(path, slice_deadline=slice_deadline)
    if ext in IMAGE_EXT:
        return _read_image_file(path, slice_deadline=slice_deadline)
    try:
        from clm_lib.ingest_paths import read_contained
        raw = read_contained(path, int(MAX_FILE_MB * 1024 * 1024))
    except Exception:
        return None
    text = _decode_text_bytes(raw)
    if text is None and on_skip is not None:
        on_skip("undecodable")
    return text


# ---------------------------------------------------------------------------
# Read guards: a file must be non-empty, settled on disk, unchanged while
# being read, and decodable before its content may enter the DB. A skipped
# file keeps its existing rows and is re-evaluated on the next cycle, so a
# skip is never data loss.
# ---------------------------------------------------------------------------

def _watcher_fresh_mtime_sec() -> float:
    """Max file age (seconds) that still counts as being written."""
    try:
        return max(0.0, float(os.environ.get("CLM_WATCHER_FRESH_MTIME_SEC", "60")))
    except (TypeError, ValueError):
        return 60.0


def _decode_text_bytes(raw: bytes) -> str | None:
    """Decode text bytes via the shared decoder. None = refused/undecodable.

    COMPAT SHIM (S22, DEC-A18): decode DECISIONS live in the shared
    decoder (clm_lib.input_contract.detect_encoding_and_language); this
    function keeps its signature, its CRLF normalization (the pinned
    behavior -- the shared decoder does no newline normalization), and
    its None-on-refusal shape. Callers (_read_file, ingest_file, the
    laya shadow) inherit the shared ladder unchanged.
    """
    detected = detect_encoding_and_language(raw)
    if detected.refused:
        return None
    return detected.text.replace("\r\n", "\n").replace("\r", "\n")

def _guard_skip_reason(fp: str, fp_mtime: float, fp_size: int) -> tuple[str, str] | None:
    """(stats_counter, detail) when the file must be skipped this cycle."""
    if int(fp_size) == 0:
        return ("guard_skipped_empty", "size 0")
    try:
        age = time.time() - float(fp_mtime)
    except (TypeError, ValueError):
        return ("guard_skipped_fresh_mtime", "unparseable mtime")
    if age < _watcher_fresh_mtime_sec():
        return ("guard_skipped_fresh_mtime", "mtime %.1fs ago" % max(age, 0.0))
    return None


def _file_changed_during_read(path: str, mtime: float, size: int) -> bool:
    """True when the file changed (or vanished) between scan and read end."""
    try:
        st = os.stat(path)
    except OSError:
        return True
    try:
        same_size = st.st_size == int(size)
        same_mtime = abs(st.st_mtime - float(mtime)) <= _MTIME_TOL
    except (TypeError, ValueError):
        return True
    return not (same_size and same_mtime)


def _verify_own_singleton_lock(path: str) -> bool:
    """True when the lockfile exists and names this process.

    acquire_singleton_lock() fail-opens on OSError: it returns a path WITHOUT
    creating the lockfile or registering atexit release. Two processes that
    both fail open would run the watcher concurrently (incident 2026-08-21:
    two clm_folder_watcher.py, two :8088 connections). Verify ownership here
    so fail-open can never become concurrent execution.
    """
    try:
        with open(path, encoding="utf-8") as fh:
            claimed_pid = int(fh.read().split("|", 1)[0])
    except (OSError, ValueError):
        return False
    return claimed_pid == os.getpid()


# FW v15 §3.5 (E8b): _yield_expiry_state + _clear_yield_stamp and the
# folder_watcher_yield_since stamp are deleted together with the call sites
# that used them. The heartbeat lease (§3.2/§3.3) replaces the 2h bounded-yield
# escape hatch: yield while the heartbeat is fresh, take over once it is stale.

def _build_file_state(rows, root: str | None = None) -> dict[str, str]:
    """Build {source_path: digest} from ordered (source_path, chunk) rows.

    Shared chunk-join extracted from get_db_file_state (S2 §4): applies the
    resolved root-prefix filter, concatenates each source's chunks in row
    order and digests the join with _content_digest. Pure refactor -- the
    oracle's output is unchanged.
    """
    root_path = str(Path(root).resolve()) if root else ""
    root_prefix = root_path + os.sep if root_path else ""
    content_by_source = {}
    for source, chunk in rows:
        if root_path:
            try:
                resolved = str(Path(source).resolve())
            except Exception:
                continue
            if resolved != root_path and not resolved.startswith(root_prefix):
                continue
        content_by_source.setdefault(source, []).append(chunk or "")
    result = {}
    for source, chunks in content_by_source.items():
        result[source] = _content_digest("".join(chunks))
    return result


def _source_keys(rows, root):
    base = Path(root).resolve() if root else None
    result = {}
    for (source,) in rows:
        if source and (base is None or Path(source).resolve().is_relative_to(base)):
            result[source] = ""
    return result


def get_db_file_state(conn: sqlite3.Connection, zone: str | None = None, root: str | None = None,
                      *, keys_only=False, source=None) -> dict[str, str]:
    """Return {source_path: digest} from all ordered live chunks."""
    params = []
    where = "WHERE deleted_at IS NULL AND source_type='file'"
    if zone:
        where += " AND zone=?"
        params.append(zone)
    if source is not None:
        where += " AND source_path=?"
        params.append(source)
    if keys_only:
        return _source_keys(conn.execute(f"SELECT DISTINCT source_path FROM raw_turns {where}", params), root)
    rows = conn.execute(f"SELECT source_path,user_prompt FROM raw_turns {where} ORDER BY source_path,turn_index,id", params)
    return _build_file_state(rows, root)


def _track_live_predicate(conn: sqlite3.Connection) -> str:
    """Live-line predicate for zone_index, alias z.

    On the pre-S1 schema zone_index has no deleted_at column and therefore
    no soft-deleted lines exist, so the predicate is empty there; on the
    S1 schema it is mandatory.
    """
    return " AND z.deleted_at IS NULL" if _has_column(conn, "zone_index", "deleted_at") else ""


def get_track_file_state(conn: sqlite3.Connection, zone: str | None = None, root: str | None = None,
                         subzone=None, *, keys_only=False, source=None) -> dict[str, str]:
    """Return {source_path: digest} for ONE (zone, subzone) track (S2 §4).

    The chunks are the live raw_turns rows holding a live zone_index line
    of this track (subzone matched NULL-safe, so subzone=None selects the
    lines with subzone NULL). The digest is built by the same chunk-join
    the merged oracle uses, so track and merged digests compare 1-1.
    """
    params: list = [subzone]
    sql = (
        "SELECT r.source_path, r.user_prompt FROM raw_turns r "
        f"{'CROSS JOIN' if source is not None else 'JOIN'} zone_index z ON z.raw_turn_id = r.id AND z.zone = r.zone "
        "AND z.subzone IS ? "
        "WHERE r.deleted_at IS NULL AND r.source_type='file'"
        + _track_live_predicate(conn)
    )
    if zone:
        sql += " AND r.zone=?"
        params.append(zone)
    if source is not None:
        sql += " AND r.source_path=?"
        params.append(source)
    if keys_only:
        sql = sql.replace("SELECT r.source_path, r.user_prompt", "SELECT DISTINCT r.source_path", 1)
        return _source_keys(conn.execute(sql, params), root)
    sql += " ORDER BY r.source_path, r.turn_index, r.id"
    return _build_file_state(conn.execute(sql, params), root)


def ensure_track_membership(conn: sqlite3.Connection, source_path: str, zone: str | None, subzone, ingested_at: str) -> int:
    """Attach this track's zone_index line to every live row of a source (C3/S7).

    Idempotent: a row that already holds a live line of this track is left
    alone. Returns the number of lines attached.
    """
    if zone is None:
        return 0
    where = "source_path=? AND deleted_at IS NULL AND zone=?"
    params: list = [source_path, zone]
    try:
        if _has_column(conn, "raw_turns", "source_type"):
            where += " AND source_type='file'"
    except Exception:
        pass
    live = " AND deleted_at IS NULL" if _has_column(conn, "zone_index", "deleted_at") else ""
    attached = 0
    for (row_id,) in conn.execute(
        "SELECT id FROM raw_turns WHERE " + where, params
    ).fetchall():
        exists = conn.execute(
            "SELECT 1 FROM zone_index WHERE raw_turn_id=? AND zone IS ? "
            f"AND subzone IS ?{live} LIMIT 1",
            (row_id, zone, subzone),
        ).fetchone()
        if exists:
            continue
        try:
            conn.execute(
                "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?) "
                "ON CONFLICT(raw_turn_id, zone, COALESCE(subzone, '')) WHERE deleted_at IS NULL "
                "DO UPDATE SET ingested_at=excluded.ingested_at",
                (row_id, zone, subzone, ingested_at),
            )
        except sqlite3.OperationalError:
            continue
        attached += 1
    return attached


def _retire_track_line(conn: sqlite3.Connection, raw_turn_id: int, zone: str | None, subzone, stamp: str | None = None) -> int:
    """Retire this track's live zone_index line for one row (S6/S7).

    On the S1 schema the line is soft-deleted in place (deleted_at set,
    kept as history). On the pre-S1 schema lines carry no deleted_at and
    are removed outright, mirroring soft_delete_subtree's DELETE there.
    """
    if _has_column(conn, "zone_index", "deleted_at"):
        cur = conn.execute(
            "UPDATE zone_index SET deleted_at=? WHERE raw_turn_id=? "
            "AND zone IS ? AND subzone IS ? AND deleted_at IS NULL",
            (stamp or utc_now(), raw_turn_id, zone, subzone),
        )
    else:
        cur = conn.execute(
            "DELETE FROM zone_index WHERE raw_turn_id=? "
            "AND zone IS ? AND subzone IS ?",
            (raw_turn_id, zone, subzone),
        )
    return cur.rowcount


def _has_live_line_outside_track(conn: sqlite3.Connection, raw_turn_id: int, zone: str | None, subzone) -> bool:
    """True when the row still holds a live zone_index line of another track."""
    live = " AND deleted_at IS NULL" if _has_column(conn, "zone_index", "deleted_at") else ""
    row = conn.execute(
        "SELECT 1 FROM zone_index WHERE raw_turn_id=? "
        f"AND NOT (zone IS ? AND subzone IS ?){live} LIMIT 1",
        (raw_turn_id, zone, subzone),
    ).fetchone()
    return row is not None


# ---------------------------------------------------------------------------
# Fix-AAK 2026-08-23 (Bug 4): CHU KY NGUON cho file phai decode qua vision.
#
# GOC CUA BUG: _read_file() gui .png/.jpg/.pdf sang :8088 de vision-describe.
# Bo decode do KHONG TIEN DINH - cung mot PNG, moi lan goi tra ve mot doan van
# khac. Do live 2026-08-23: mcp_175_tool_rag_verify.png co 102 row trong
# raw_turns voi 102 sha256 KHAC NHAU (do dai 2652-3193 ky tu); graph-ui-
# screenshot.png co 98 row / 98 digest. Trong khi do get_db_file_state() dung
# digest cua VAN BAN DA GIAI MA (raw_turns.user_prompt). Vong lap so digest do
# voi digest cua mot lan decode MOI, nen db_digest != content_digest la LUON
# LUON dung voi moi anh/PDF -> replace_file_atomic() -> cycle sau decode lai ->
# vo han. Toan he tu 2026-08-16: 218 lan re-ingest thua ~ 10 GPU-gio, va 7197
# distilled_points trung tu 13 file.
#
# NGUYEN LY SUA: change-detect phai khoa vao NGUON, khong khoa vao SAN PHAM
# GIAI MA. Voi mot decoder khong tien dinh, so san pham thi khong bao gio hoi
# tu duoc - do la loi kien truc, khong phai loi nguong. mtime+size cua file tren
# dia la thu tien dinh duy nhat co san.
#
# KHONG can stat() them: walk_files() da yield (path, st.st_mtime, st.st_size)
# tai L409 va watch_folder da luu current_files[fp] = (mtime, size). Truoc Fix
# nay hai gia tri do bi nem di.
#
# TAI SAO BANG RIENG, KHONG DUNG file_state: bang file_state (schema.py:31) da
# ton tai nhung `path` la PRIMARY KEY don va chu so huu duy nhat cua no la
# clm_librarian_capture.update_file_state() (ghi qua ON CONFLICT(path) DO
# UPDATE). Dung chung PK do thi watcher va capture se ghi de len nhau. Bang
# source_signature khoa theo (source_path, zone) va chi watcher ghi.
#
# FAIL-OPEN CO Y: moi loi SQL o day deu tra ve "khong co chu ky" = coi nhu file
# da doi = decode nhu truoc Fix. Bug quay lai thi cham, con fail-closed thi bo
# qua file that -> mat du lieu. Chon cai cham.
VISION_EXT = IMAGE_EXT | PDF_EXT

# SQLite luu REAL la double 8-byte, giong float cua Python, nen mtime round-trip
# chinh xac tung bit. Dung tolerance rat nho chi de phong sai so bieu dien.
_MTIME_TOL = 1e-6


def _source_signature_enabled() -> bool:
    """CLM_SOURCE_SIGNATURE feature flag (lazy env, default ON)."""
    return os.environ.get("CLM_SOURCE_SIGNATURE", "1").strip().lower() not in (
        "0", "false", "off", "no")


def get_source_signatures(
    conn: sqlite3.Connection, zone: str | None = None
) -> dict[str, tuple[int, float]]:
    """Return {source_path: (size, mtime_epoch)} for one zone. Doc MOT lan/folder.

    Tra {} khi flag tat hoac bang chua ton tai -> moi file coi nhu da doi, tuc la
    hanh vi y nguyen truoc Fix-AAK.
    """
    if not _source_signature_enabled():
        return {}
    sql = "SELECT source_path, size, mtime_epoch FROM source_signature"
    params: list = []
    if zone:
        sql += " WHERE zone=?"
        params.append(zone)
    try:
        rows = conn.execute(sql, params).fetchall()
    except sqlite3.Error:
        return {}
    out: dict[str, tuple[int, float]] = {}
    for path, size, mtime in rows:
        try:
            out[path] = (int(size), float(mtime))
        except (TypeError, ValueError):
            continue
    return out


def _source_unchanged(
    sig: tuple[int, float] | None, size: int | float, mtime: int | float
) -> bool:
    """True khi chu ky da luu khop size + mtime hien tai cua file tren dia."""
    if sig is None:
        return False
    try:
        return int(sig[0]) == int(size) and abs(float(sig[1]) - float(mtime)) <= _MTIME_TOL
    except (TypeError, ValueError):
        return False


def record_source_signature(conn: sqlite3.Connection, path: str, zone: str | None,
                            size: int | float, mtime: int | float,
                            text_digest: str | None = None) -> None:
    """Ghi/cap nhat chu ky nguon sau khi file da duoc ingest hoac replace.

    Loi SQL bi nuot co y (fail-open): thieu chu ky chi lam file bi decode lai o
    cycle sau, con nem loi thi lam sap ca folder trong watch_folder.
    """
    if not _source_signature_enabled():
        return
    try:
        conn.execute(
            """
            INSERT INTO source_signature(source_path, zone, size, mtime_epoch,
                                         text_digest, recorded_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_path, zone) DO UPDATE SET
                size=excluded.size, mtime_epoch=excluded.mtime_epoch,
                text_digest=excluded.text_digest,
                recorded_at=excluded.recorded_at
            """,
            (path, zone or "", int(size), float(mtime), text_digest,
             datetime.now(timezone.utc).isoformat()),
        )
    except sqlite3.Error:
        return


def _watch_file_identity(conn, writer, path, digest, idx, zone, used_ids=()):
    """Share API identity for new rows; reuse legacy rows only in this exact scope."""
    from clm_lib.routes_write import _ingest_identity_hash
    rows = conn.execute(
        "SELECT id,content_hash FROM raw_turns WHERE writer=? AND source_type='file' "
        "AND source_path=? COLLATE NOCASE AND COALESCE(zone,'Z3')=? "
        "AND prompt_sha256=? AND turn_index=? ORDER BY deleted_at IS NOT NULL,id",
        (writer, path, zone, digest, idx),
    ).fetchall()
    for rid, old_hash in rows:
        if rid not in used_ids:
            return old_hash
    identity = _ingest_identity_hash(writer, "file", path, digest, idx, zone)
    # A moved occurrence may still own its old index-derived hash.
    while True:
        owner = conn.execute("SELECT id FROM raw_turns WHERE content_hash=?", (identity,)).fetchone()
        if not owner or owner[0] not in used_ids:
            return identity
        identity = hashlib.sha256((identity + "|moved:" + str(owner[0])).encode()).hexdigest()


def ingest_file(
    conn: sqlite3.Connection,
    path: str,
    zone: str,
    subzone,
    project: str,
    writer="A",
    content: str | bytes | bytearray | None = None,
) -> int:
    """Insert or revive file chunks. Flagged contract queues durable jobs instead."""
    # Blob-entry guards (plan Q3.4, parity with the disk path): explicit
    # content gets the same empty / undecodable skips the disk path applies
    # in _visit_file -- empty means length 0, exactly as _guard_skip_reason
    # checks size 0 (whitespace-only content is NOT empty), and raw bytes
    # go through _decode_text_bytes first. Undecodable bytes and empty
    # content skip cleanly (return 0, no row) instead of raising TypeError
    # in operational_file_reason or inserting an empty raw_turn.
    if isinstance(content, (bytes, bytearray)):
        decoded_content = _decode_text_bytes(bytes(content))
        if decoded_content is None:
            return 0
        content = decoded_content
    if content is not None and len(content) == 0:
        return 0
    from clm_lib.ingest_content_policy import operational_file_reason
    reason = operational_file_reason(path, content or "")
    if reason:
        _report_policy_skip(reason, path)
        return 0
    from clm_lib.ingest_content_policy import is_operational_heartbeat_source, strip_operational_heartbeats
    heartbeat_content = None
    if is_operational_heartbeat_source(path, writer):
        if content is None:
            content = _read_file(path)
        if content is None:
            return 0
        from clm_librarian_distill import detect_subject
        heartbeat_content = strip_operational_heartbeats(
            path, content, writer=writer, subject=detect_subject(content))
        if heartbeat_content != content and not heartbeat_content.strip():
            _report_policy_skip("operational_heartbeat", path)
            return 0
    from clm_lib.input_contract import contract_enabled
    if contract_enabled():
        from clm_lib.input_pipeline import submit
        body = {"source_type": "file", "path": path, "zone": zone,
                "subzone": subzone, "project": project, "writer": writer}
        if _PASS_ID is not None:
            body["pass_id"] = _PASS_ID
        result = submit(conn, body,
                        snapshot=content.encode("utf-8") if content is not None else None)
        if not result["ok"]:
            raise ValueError(result["error"])
        if _PASS_ID is not None and not result.get("duplicate"):
            global _PASS_ITEM_COUNT, _PASS_REJECTED_COUNT
            _PASS_ITEM_COUNT += 1
            if result.get("state") == "rejected":
                _PASS_REJECTED_COUNT += 1
        return 0  # Caller commits this transaction; contract job is still queued.
    if content is None:
        content = _read_file(path)
    if content is None:
        return 0
    from clm_lib.file_snapshot import prepare_file_snapshot
    content, redacted, reason = prepare_file_snapshot(path, content, writer)
    if reason:
        _report_policy_skip(reason, path)
        return 0
    # D1 ingress policy: gate raw code-dumps (feature-flagged). Existing rows
    # are left untouched — we only refuse NEW inserts for this content digest.
    reject_reason = _code_dump_filter_reason(writer, path, content)
    if reject_reason is not None:
        _record_code_dump_reject(conn, path, zone, reject_reason)
        return 0
    chunks = chunk_text(content)
    ts = utc_now()
    session_id = f"watch-{hashlib.md5(path.encode()).hexdigest()[:12]}"
    inserted = 0
    for idx, (chunk, ls, le) in enumerate(chunks):
        prompt_sha = hashlib.sha256(chunk.encode("utf-8")).hexdigest()
        ch = _watch_file_identity(conn, writer, path, prompt_sha, idx, zone)
        cur = conn.execute(
            "INSERT OR IGNORE INTO raw_turns(writer,session_id,project,source_path,"
            "source_line_start,source_line_end,source_user_id,source_assistant_id,turn_index,"
            "user_timestamp,assistant_timestamp,user_prompt,assistant_response,prompt_sha256,"
            "response_sha256,content_hash,redacted,status,created_at,zone,source_type) "
            # Skip duplicates before BEFORE INSERT triggers, atomically with insert.
            "SELECT ?,?,?,?,?,?, '', '', ?, ?, NULL, ?, '', ?, '', ?, ?, 'captured', ?, ?, ? "
            "WHERE NOT EXISTS (SELECT 1 FROM raw_turns WHERE content_hash=?)",
            (writer, session_id, project, path, ls, le, idx, ts, chunk, prompt_sha, ch, int(redacted), ts, zone, "file", ch),
        )
        row_id = cur.lastrowid if cur.rowcount > 0 else None
        row_changed = row_id is not None
        if row_id is None:
            existing = conn.execute(
                "SELECT id, deleted_at FROM raw_turns WHERE content_hash=?",
                (ch,),
            ).fetchone()
            if existing and existing[1] is not None:
                row_id = existing[0]
                conn.execute(
                    "UPDATE raw_turns SET session_id=?, project=?, source_path=?, "
                    "source_line_start=?, source_line_end=?, turn_index=?, user_timestamp=?, "
                    "user_prompt=?, prompt_sha256=?, redacted=?, status='captured', created_at=?, zone=?, "
                    "source_type='file', deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
                    "WHERE id=?",
                    (session_id, project, path, ls, le, idx, ts, chunk, prompt_sha, int(redacted), ts, zone, row_id),
                )
                # FixQ-2607: this branch only fires on an exact content_hash match, i.e.
                # the chunk text is byte-identical to what was distilled before, so the
                # derived rows replace_file_atomic() just retired are still valid. Bring
                # them back instead of leaving the raw turn live with no knowledge
                # attached and making QNight pay to distil the same text again.
                revive_derived(conn, row_id)
                row_changed = True
            if existing:
                row_id = existing[0]
        if row_id is not None:
            try:
                conn.execute(
                    "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?) "
                    "ON CONFLICT(raw_turn_id, zone, COALESCE(subzone, '')) WHERE deleted_at IS NULL "
                    "DO UPDATE SET ingested_at=excluded.ingested_at",
                    (row_id, zone, subzone, ts),
                )
            except sqlite3.OperationalError:
                pass
            inserted += int(row_changed)
    return inserted


_PURGE_CHUNK = 500  # FW v15 §7: N=500 for steps 1-4; step 5 keeps RT_BATCH=2000.


def _purge_chunk_helpers(conn: sqlite3.Connection, stats: dict):
    """Shared per-chunk machinery for the chunked purges (FW v15 §7).

    _del swallows ONLY "no such table/column" (optional tables absent on this
    schema); an FK/lock failure PROPAGATES so the chunk savepoint rolls back
    just that chunk. _finish_chunk RELEASEs the savepoint (isolation), commits
    (durability), THEN saves the per-step id cursor — commit-then-save, always.
    """
    def _bump(key: str, n) -> None:
        if n and n > 0:
            stats[key] = stats.get(key, 0) + n

    def _batches(ids: list[int], size: int = 400):
        for i in range(0, len(ids), size):
            yield ids[i:i + size]

    def _del(tbl: str, col: str, ids: list[int], key: str | None = None) -> None:
        if not ids:
            return
        for part in _batches(ids):
            qm = ",".join("?" * len(part))
            try:
                cur = conn.execute(f"DELETE FROM {tbl} WHERE {col} IN ({qm})", part)
                _bump(key or tbl, cur.rowcount)
            except sqlite3.OperationalError as exc:
                if "no such table" not in str(exc) and "no such column" not in str(exc):
                    raise

    def _finish_chunk(sp: str, step: str, last_id: int) -> None:
        conn.execute(f"RELEASE SAVEPOINT {sp}")
        conn.commit()
        _save_purge_cursor(step, last_id)

    def _abort_chunk(sp: str) -> None:
        conn.execute(f"ROLLBACK TO SAVEPOINT {sp}")
        conn.execute(f"RELEASE SAVEPOINT {sp}")

    return _bump, _batches, _del, _finish_chunk, _abort_chunk

def hard_purge_dead(conn: sqlite3.Connection, missing_grace_days: int | None = None) -> dict:
    """Hard-DELETE row da soft-delete (toolQ = thu thu tra loi + backup memory ngan).

    Phan loai theo deleted_reason (Fix-2b 2026-08-20):
      - REPLACE/stale (reason chua 'chunk changed'): ban moi da ingest ngay trong
        cung scan -> khong can giu ban cu -> PURGE NGAY (thoi gian thuc).
      - MISSING (file removed / TTL expired): giu lam backup ngan roi purge sau
        missing_grace_days (mac dinh 5 ngay, env CLM_HARD_PURGE_MISSING_DAYS).
      - reason khac (purge tay boi actor khac): giu grace missing de an toan.

    Fix-2c 2026-08-20: watcher chay PRAGMA foreign_keys=ON (F026) nen ban dau tien
    xoa parent truoc child -> 'FOREIGN KEY constraint failed', purge khong bao gio
    chay. Nay xoa dung thu tu la->goc (grandchild -> child -> raw_turns) va phu het
    bang con: vector_chunks_semantic, memory_tags, qwen_semantic_scores,
    query_feedback. Batch 400 id/lan de khong vuot gioi han SQL variable.
    Toan bo trong 1 savepoint: FK fail -> rollback sach, khong de DB nua voi."""
    if missing_grace_days is None:
        try:
            missing_grace_days = int(os.environ.get("CLM_HARD_PURGE_MISSING_DAYS", "5"))
        except Exception:
            missing_grace_days = 5
    missing_cutoff = f"-{int(missing_grace_days)} days"
    stats: dict[str, int] = {}
    _bump, _batches, _del, _finish_chunk, _abort_chunk = _purge_chunk_helpers(conn, stats)
    # FW v15 §7: cursor/LIMIT pagination replaces the two unbounded SELECTs +
    # sorted(set(dead)). ALL original predicates are carried into each branch
    # unchanged; the two deleted_reason branches are disjoint, so per-branch id
    # cursors are a pure pagination of the original query. Branch "changed" runs
    # to completion first, then "grace"; each chunk gets its own savepoint
    # (FK isolation), a commit (durability), then the per-step cursor save.
    branches = (
        ("changed", "SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL "
         "AND deleted_reason LIKE '%chunk changed%'", ()),
        ("grace", "SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL "
         "AND (deleted_reason IS NULL OR deleted_reason NOT LIKE '%chunk changed%') "
         "AND datetime(deleted_at) < datetime('now', ?)", (missing_cutoff,)),
    )
    stopped_early: str | None = None
    for bname, sql, params in branches:
        ckey = "hard_purge_dead:" + bname
        cursor = int(_PURGE_CURSOR.get(ckey, 0))
        while True:
            stopped_early = _purge_stop_reason()
            if stopped_early is not None:
                break
            try:
                dead = [int(r[0]) for r in conn.execute(
                    sql + " AND id > ? ORDER BY id LIMIT ?",
                    (*params, cursor, _PURGE_CHUNK)).fetchall()]
            except sqlite3.OperationalError as exc:
                if "no such table" in str(exc) or "no such column" in str(exc):
                    break  # schema absent: nothing to purge
                raise
            if not dead:
                _save_purge_cursor(ckey, 0)  # branch drained: restart fresh next cycle
                break
            conn.execute("SAVEPOINT folder_watcher_hard_purge")
            try:
                # 0) Thu id derived se bi xoa, de don grandchild truoc.
                point_ids: list[int] = []
                chunk_ids: list[int] = []
                qm = ",".join("?" * len(dead))
                try:
                    point_ids += [int(r[0]) for r in conn.execute(
                        f"SELECT id FROM distilled_points WHERE raw_turn_id IN ({qm})", dead)]
                except sqlite3.OperationalError:
                    pass
                try:
                    chunk_ids += [int(r[0]) for r in conn.execute(
                        f"SELECT id FROM rag_chunks WHERE raw_turn_id IN ({qm})", dead)]
                except sqlite3.OperationalError:
                    pass
                if point_ids:
                    for part in _batches(sorted(set(point_ids))):
                        pqm = ",".join("?" * len(part))
                        try:
                            chunk_ids += [int(r[0]) for r in conn.execute(
                                f"SELECT id FROM rag_chunks WHERE point_id IN ({pqm})", part)]
                        except sqlite3.OperationalError:
                            pass
                point_ids = sorted(set(point_ids))
                chunk_ids = sorted(set(chunk_ids))

                # 1) Grandchild cua rag_chunks: vector_chunks* (chunk_id) + FTS.
                if chunk_ids:
                    for tbl in ("vector_chunks", "vector_chunks_v2", "vector_chunks_semantic"):
                        _del(tbl, "chunk_id", chunk_ids)
                    _del("rag_chunks_fts", "rowid", chunk_ids, key="rag_chunks_fts")

                # 2) Con cua distilled_points (point_id / distilled_point_id).
                if point_ids:
                    for tbl in ("vector_chunks", "vector_chunks_v2", "vector_chunks_semantic",
                                "memory_tags"):
                        _del(tbl, "point_id", point_ids)
                    for tbl in ("qwen_semantic_scores", "query_feedback"):
                        _del(tbl, "distilled_point_id", point_ids)

                # 3) Con truc tiep cua raw_turns (raw_turn_id).
                for tbl in ("vector_chunks", "vector_chunks_v2", "memory_tags", "zone_index"):
                    _del(tbl, "raw_turn_id", dead)

                # 4) rag_chunks roi distilled_points (parent cua nhom tren).
                if chunk_ids:
                    _del("rag_chunks", "id", chunk_ids)
                _del("rag_chunks", "raw_turn_id", dead)
                if point_ids:
                    _del("distilled_points", "id", point_ids)
                _del("distilled_points", "raw_turn_id", dead)

                # 5) Cuoi cung: raw_turns.
                _del("raw_turns", "id", dead)
                _finish_chunk("folder_watcher_hard_purge", ckey, dead[-1])
            except Exception as exc:
                _abort_chunk("folder_watcher_hard_purge")
                _append_watcher_log("hard_purge_dead chunk failed: " + err_type_and_tail(exc, 120))
                stopped_early = "chunk_failed"
                break
            cursor = dead[-1]
        if stopped_early is not None:
            break
    out: dict[str, int | str] = dict(stats)
    out["total"] = stats.get("raw_turns", 0)
    if stopped_early is not None:
        out["stopped_early"] = stopped_early
    return out


def hard_purge_skipped_derived(conn: sqlite3.Connection) -> dict:
    """Purge derived rows behind a raw_turn that distill REJECTED (status='skipped').

    Fix-3 (2026-08-20), tra loi truc tiep cho "hard purge o distill thi db hard
    purge theo". clm_librarian_distill.py co 2 duong tu choi mot raw turn:
      - code-dump reject  (_turn_is_code_dump -> status='skipped')
      - khong rut duoc point nao (distill_turn tra ve [] -> status='skipped')
    Ca hai chi UPDATE status, KHONG set deleted_at. hard_purge_dead() lai loc
    bang `deleted_at IS NOT NULL`, nen no khong bao gio nhin thay nhom nay =>
    rac o lai vinh vien. Do thuc te 2026-08-20 trong librarian.db: 575 raw_turns
    status='skipped' ma van con 251 distilled_points + 251 rag_chunks + 177
    vector_chunks_semantic SONG - retrieval van tra ve dung thu tri thuc ma
    distill da phan la rac.

    Vi sao GIU raw_turns lai (khac hard_purge_dead - no xoa den tan raw_turns):
    raw_turns.content_hash la UNIQUE va la tombstone DUY NHAT chan re-ingest.
    Xoa raw_turns thi vong scan sau walk_files() gap lai dung file do, ingest lai,
    distill lai reject -> churn vo han tren HDD. Vay: purge sach moi thu phai sinh
    (point / chunk / vector / fts / tag / score), giu lai raw_turns nhu mot bia mo
    re. Idempotent: sau lan dau moi scan sau khong tim thay gi.

    Thu tu xoa la->goc giong hard_purge_dead vi watcher chay PRAGMA
    foreign_keys=ON (F026); nguoc thu tu se 'FOREIGN KEY constraint failed'.
    """
    stats: dict[str, int] = {}
    _bump, _batches, _del, _finish_chunk, _abort_chunk = _purge_chunk_helpers(conn, stats)
    # FW v15 §7: chunked pagination, predicate unchanged. raw_turns rows are KEPT
    # (the content_hash tombstone stops re-ingest churn), so this step saves its
    # own per-step id cursor — a chunk whose derived rows are already gone commits
    # zero deletes but still advances the cursor.
    step = "hard_purge_skipped_derived"
    cursor = int(_PURGE_CURSOR.get(step, 0))
    stopped_early: str | None = None
    while True:
        stopped_early = _purge_stop_reason()
        if stopped_early is not None:
            break
        try:
            skipped = [int(r[0]) for r in conn.execute(
                "SELECT id FROM raw_turns WHERE status='skipped' AND deleted_at IS NULL "
                "AND id > ? ORDER BY id LIMIT ?", (cursor, _PURGE_CHUNK)).fetchall()]
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc) or "no such column" in str(exc):
                break
            raise
        if not skipped:
            _save_purge_cursor(step, 0)
            break
        conn.execute("SAVEPOINT folder_watcher_purge_skipped")
        try:
            point_ids: list[int] = []
            chunk_ids: list[int] = []
            qm = ",".join("?" * len(skipped))
            try:
                point_ids += [int(r[0]) for r in conn.execute(
                    f"SELECT id FROM distilled_points WHERE raw_turn_id IN ({qm})", skipped)]
            except sqlite3.OperationalError:
                pass
            try:
                chunk_ids += [int(r[0]) for r in conn.execute(
                    f"SELECT id FROM rag_chunks WHERE raw_turn_id IN ({qm})", skipped)]
            except sqlite3.OperationalError:
                pass
            if point_ids:
                for part in _batches(sorted(set(point_ids))):
                    pqm = ",".join("?" * len(part))
                    try:
                        chunk_ids += [int(r[0]) for r in conn.execute(
                            f"SELECT id FROM rag_chunks WHERE point_id IN ({pqm})", part)]
                    except sqlite3.OperationalError:
                        pass
            point_ids = sorted(set(point_ids))
            chunk_ids = sorted(set(chunk_ids))

            if chunk_ids:
                for tbl in ("vector_chunks", "vector_chunks_v2", "vector_chunks_semantic"):
                    _del(tbl, "chunk_id", chunk_ids)
                _del("rag_chunks_fts", "rowid", chunk_ids, key="rag_chunks_fts")
            if point_ids:
                for tbl in ("vector_chunks", "vector_chunks_v2", "vector_chunks_semantic",
                            "memory_tags"):
                    _del(tbl, "point_id", point_ids)
                for tbl in ("qwen_semantic_scores", "query_feedback"):
                    _del(tbl, "distilled_point_id", point_ids)
            for tbl in ("vector_chunks", "vector_chunks_v2", "memory_tags"):
                _del(tbl, "raw_turn_id", skipped)
            if chunk_ids:
                _del("rag_chunks", "id", chunk_ids)
            _del("rag_chunks", "raw_turn_id", skipped)
            if point_ids:
                _del("distilled_points", "id", point_ids)
            _del("distilled_points", "raw_turn_id", skipped)
            _finish_chunk("folder_watcher_purge_skipped", step, skipped[-1])
        except Exception as exc:
            _abort_chunk("folder_watcher_purge_skipped")
            _append_watcher_log("hard_purge_skipped_derived chunk failed: " + err_type_and_tail(exc, 120))
            stopped_early = "chunk_failed"
            break
        cursor = skipped[-1]
    out: dict[str, int | str] = dict(stats)
    out["total"] = stats.get("rag_chunks", 0) + stats.get("distilled_points", 0)
    if stopped_early is not None:
        out["stopped_early"] = stopped_early
    return out


def hard_purge_orphan_soft_deleted(conn: sqlite3.Connection,
                                   grace_days: int | None = None) -> dict:
    """Purge derived rows soft-deleted by ANOTHER actor while raw_turns stays live.

    Fix-5 (2026-08-20) - Gap-3. hard_purge_dead() only ever enters on
    raw_turns.deleted_at IS NOT NULL, and hard_purge_skipped_derived() only on
    status='skipped'. A rag_chunk / distilled_point that some other actor retired
    on its own verdict - dedup, too-short, too-old, corrupt - while its raw turn
    stayed live is therefore unreachable by every purge in this file. It sits
    soft-deleted forever, still paying for its row and its vector.

    Do 2026-08-20 tren librarian.db: 843 rag_chunks + 1090 distilled_points +
    616 vector_chunks_semantic dung o trang thai nay, cu nhat tu 2026-08-04.
    deleted_by: 'apply_all' (dedup_parent_removed 695/902, 'old >30d obs<2'
    83/88, 'too short (<15)' 62/63, low-confidence 2, filler 1) va
    'clau_campaign' (corrupt_replacement_char 34). ZERO row la folder_watcher.

    deleted_by='folder_watcher' bi LOAI TRU CO Y: revive_derived() hoi sinh dung
    nhung row do khi replace_file_atomic() re-ingest text byte-identical, nen
    purge chung se bat QNight distil lai cung mot chunk. Soft-delete cua moi
    actor khac la mot phan quyet, khong phai trang thai trung gian.

    An toan FK: chi purge distilled_point nao KHONG con rag_chunks nao ngoai tap
    chunk_ids tro vao (mot chunk con song van giu point cua no). Grace
    CLM_PURGE_ORPHAN_DERIVED_DAYS (mac dinh 5 ngay) de mot phan quyet vua ra con
    kip dao nguoc bang tay. raw_turns KHONG bao gio bi cham o day."""
    if grace_days is None:
        try:
            grace_days = int(os.environ.get("CLM_PURGE_ORPHAN_DERIVED_DAYS", "5"))
        except Exception:
            grace_days = 5
    cutoff = f"-{int(grace_days)} days"
    stats: dict[str, int] = {}
    _bump, _batches, _del, _finish_chunk, _abort_chunk = _purge_chunk_helpers(conn, stats)
    _orphan = (" AND {t}.deleted_at IS NOT NULL"
               " AND ({t}.deleted_by IS NULL OR {t}.deleted_by <> 'folder_watcher')"
               " AND datetime({t}.deleted_at) < datetime('now', ?)")
    # FW v15 §7: chunked pagination, predicates unchanged. Chunks retire first,
    # then points: a point whose ONLY chunks were chunk-orphans is retired once
    # those chunks are gone (a later cycle), and the FK keep-guard below still
    # holds every point referenced by a chunk outside this chunk.
    stopped_early: str | None = None
    phases = (
        ("chunks", "hard_purge_orphan:chunks",
         "SELECT ch.id FROM rag_chunks ch JOIN raw_turns rt ON rt.id=ch.raw_turn_id "
         "WHERE rt.deleted_at IS NULL" + _orphan.format(t="ch")),
        ("points", "hard_purge_orphan:points",
         "SELECT dp.id FROM distilled_points dp JOIN raw_turns rt ON rt.id=dp.raw_turn_id "
         "WHERE rt.deleted_at IS NULL" + _orphan.format(t="dp")),
    )
    for pname, ckey, sql in phases:
        cursor = int(_PURGE_CURSOR.get(ckey, 0))
        while True:
            stopped_early = _purge_stop_reason()
            if stopped_early is not None:
                break
            try:
                ids = [int(r[0]) for r in conn.execute(
                    sql + " AND {t}.id > ? ORDER BY {t}.id LIMIT ?".format(
                        t=("ch" if pname == "chunks" else "dp")),
                    (cutoff, cursor, _PURGE_CHUNK)).fetchall()]
            except sqlite3.OperationalError as exc:
                if "no such table" in str(exc) or "no such column" in str(exc):
                    break
                raise
            if not ids:
                _save_purge_cursor(ckey, 0)
                break
            chunk_ids = ids if pname == "chunks" else []
            point_ids = list(ids) if pname == "points" else []
            # FK guard: giu lai point nao con mot rag_chunks khac (khong nam trong
            # chunk_ids) tro vao - xoa no se lam FK constraint failed.
            if point_ids:
                cset = set(chunk_ids)
                pset = set(point_ids)
                keep: set[int] = set()
                for part in _batches(sorted(pset)):
                    qm = ",".join("?" * len(part))
                    try:
                        for pid, cid in conn.execute(
                                f"SELECT point_id, id FROM rag_chunks WHERE point_id IN ({qm})", part):
                            if pid is not None and int(cid) not in cset:
                                keep.add(int(pid))
                    except sqlite3.OperationalError:
                        keep |= pset
                        break
                point_ids = sorted(pset - keep)
                if keep:
                    stats["points_kept_referenced"] = stats.get("points_kept_referenced", 0) + len(keep)
            conn.execute("SAVEPOINT folder_watcher_purge_orphan")
            try:
                if chunk_ids:
                    for tbl in ("vector_chunks", "vector_chunks_v2", "vector_chunks_semantic"):
                        _del(tbl, "chunk_id", chunk_ids)
                    _del("rag_chunks_fts", "rowid", chunk_ids, key="rag_chunks_fts")
                    _del("rag_chunks", "id", chunk_ids)
                if point_ids:
                    for tbl in ("vector_chunks", "vector_chunks_v2", "vector_chunks_semantic",
                                "memory_tags"):
                        _del(tbl, "point_id", point_ids)
                    for tbl in ("qwen_semantic_scores", "query_feedback"):
                        _del(tbl, "distilled_point_id", point_ids)
                    _del("distilled_points", "id", point_ids)
                _finish_chunk("folder_watcher_purge_orphan", ckey, ids[-1])
            except Exception as exc:
                _abort_chunk("folder_watcher_purge_orphan")
                _append_watcher_log("hard_purge_orphan chunk failed: " + err_type_and_tail(exc, 120))
                stopped_early = "chunk_failed"
                break
            cursor = ids[-1]
        if stopped_early is not None:
            break
    out: dict[str, int | str] = dict(stats)
    out["total"] = stats.get("rag_chunks", 0) + stats.get("distilled_points", 0)
    if stopped_early is not None:
        out["stopped_early"] = stopped_early
    return out


def hard_purge_semantic_soft_deleted(conn: sqlite3.Connection,
                                     grace_days: int | None = None) -> dict:
    """F2 (25/11): reclaim embedding BLOBs cua vector semantic da soft-delete.

    PURGE_STALL report F2: 82.106 row soft-deleted (~336MB) ma KHONG buoc purge
    nao voi toi - tombstone q7_near_dup_merge nam sau chunk LIVE (orphan phase
    can chunk deleted, hard_purge_dead can raw_turn deleted), con row
    k37_orphan_cascade cua muse1 nam sau chunk ma raw_turn da MAT (orphan phase
    JOIN raw_turns nen missing rt la unreachable). Do 25/11 07:50: strip-set
    77.993 row / 319.459.328 B + delete-set 558 row / 2.285.568 B.

    Hai hanh dong, mot cursor, grace cung ho orphan
    (CLM_PURGE_ORPHAN_DERIVED_DAYS, mac dinh 5 ngay):
      STRIP  deleted_reason LIKE 'near_duplicate%' AND LENGTH(embedding)>0:
             embedding := zeroblob(0), GIU nguyen row. Row CHINH LA tombstone -
             ca 3 chot chong re-embed chi doc deleted_reason/deleted_at, khong
             doc BLOB: select_pending NOT EXISTS (clm_semantic_embed.py:677-681),
             resolved recheck (:862-876), upsert guard (:907-908). ~4KB/row duoc
             giai phong, ~100B/row tombstone o lai vinh vien - dung nhu
             content_hash tombstone cua skipped raw_turns (:1567-1572).
      DELETE non-near-duplicate, deleted_by<>'folder_watcher', chunk deleted
             hoac missing, qua grace: xoa han row. Khong guard nao doc cac
             reason nay; chunk khong live nen select_pending khong bao gio
             chon lai. Row folder_watcher bi LOAI TRU CO Y - revive_derived()
             hoi sinh chung khi re-ingest byte-identical (cung exclusion nhu
             hard_purge_orphan_soft_deleted).
    Vector LIVE (deleted_at IS NULL) khong bao gio bi cham. Epoch trigger
    (semantic_epoch.py) fire moi row dung nhu cac semantic delete san co trong
    orphan phase; row stripped von da non-live nen snapshot delta ke tiep cua
    daemon khong thay doi live nao.
    """
    if grace_days is None:
        try:
            grace_days = int(os.environ.get("CLM_PURGE_ORPHAN_DERIVED_DAYS", "5"))
        except Exception:
            grace_days = 5
    cutoff = f"-{int(grace_days)} days"
    ckey = "hard_purge_semantic_soft_deleted"
    stats: dict[str, int] = {}
    _bump, _batches, _del, _finish_chunk, _abort_chunk = _purge_chunk_helpers(conn, stats)
    stopped_early: str | None = None
    cursor = int(_PURGE_CURSOR.get(ckey, 0))
    while True:
        stopped_early = _purge_stop_reason()
        if stopped_early is not None:
            break
        try:
            rows = conn.execute(
                "SELECT s.id, CASE WHEN s.deleted_reason LIKE 'near_duplicate%' "
                "AND LENGTH(s.embedding) > 0 THEN 1 ELSE 0 END AS do_strip, "
                "LENGTH(s.embedding) AS blen "
                "FROM vector_chunks_semantic s "
                "LEFT JOIN rag_chunks ch ON ch.id = s.chunk_id "
                "WHERE s.deleted_at IS NOT NULL "
                "AND datetime(s.deleted_at) < datetime('now', ?) AND s.id > ? "
                "AND ((s.deleted_reason LIKE 'near_duplicate%' AND LENGTH(s.embedding) > 0) "
                "OR (COALESCE(s.deleted_reason, '') NOT LIKE 'near_duplicate%' "
                "AND (s.deleted_by IS NULL OR s.deleted_by <> 'folder_watcher') "
                "AND (ch.id IS NULL OR ch.deleted_at IS NOT NULL))) "
                "ORDER BY s.id LIMIT ?",
                (cutoff, cursor, _PURGE_CHUNK)).fetchall()
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc) or "no such column" in str(exc):
                break
            raise
        if not rows:
            _save_purge_cursor(ckey, 0)
            break
        # F2 verify R1 (25/11): classify in SQL ONLY (do_strip above). SQLite
        # LIKE is ASCII-case-insensitive and '_' is a single-char wildcard; a
        # Python startswith() re-check diverged on both, routing a case-variant
        # near-dup tombstone into delete_ids (row + guard signal lost). The
        # embed guards and the count mirror use the same LIKE predicate.
        strip_ids = [int(r[0]) for r in rows if int(r[1]) == 1]
        delete_ids = [int(r[0]) for r in rows if int(r[1]) == 0]
        conn.execute("SAVEPOINT folder_watcher_purge_semantic")
        try:
            for part in _batches(strip_ids):
                qm = ",".join("?" * len(part))
                cur = conn.execute(
                    "UPDATE vector_chunks_semantic SET embedding = zeroblob(0) "
                    f"WHERE id IN ({qm})", part)
                _bump("semantic_stripped", cur.rowcount)
            _del("vector_chunks_semantic", "id", delete_ids, key="semantic_deleted")
            _bump("bytes_freed", sum(int(r[2] or 0) for r in rows))
            _finish_chunk("folder_watcher_purge_semantic", ckey, int(rows[-1][0]))
        except Exception as exc:
            _abort_chunk("folder_watcher_purge_semantic")
            _append_watcher_log("hard_purge_semantic chunk failed: " + err_type_and_tail(exc, 120))
            stopped_early = "chunk_failed"
            break
        cursor = int(rows[-1][0])
    out: dict[str, int | str] = dict(stats)
    out["total"] = stats.get("semantic_stripped", 0) + stats.get("semantic_deleted", 0)
    if stopped_early is not None:
        out["stopped_early"] = stopped_early
    return out


def hard_purge_dead_run_derived(conn: sqlite3.Connection) -> dict:
    """Retire derived rows whose source file lives in a dead-run directory.

    Fix-6 (2026-08-20) - Gap-4, va la cau tra loi cho "Q phai tu clean rac".
    Ba purge truoc do deu KHONG voi toi duoc loai rac nay:
      hard_purge_dead()            vao bang raw_turns.deleted_at IS NOT NULL
      hard_purge_skipped_derived() vao bang status='skipped'
      hard_purge_orphan_...()      vao bang derived.deleted_at IS NOT NULL
    Rac _failed_runs thi raw_turn SONG, status='captured'/'distilled', va derived
    LIVE 100% - khong cua nao mo. Do 2026-08-20: 15785 raw_turns (11167
    _failed_runs + 4618 _failed) sinh 92847 rag_chunks + 92847 distilled_points,
    tat ca live. Toan bo vao DB trong DUNG mot gio 13:xx UTC, truoc khi Fix-4 kip
    len - Fix-4 chi chan duong VAO (0 capture moi sau 13:50 UTC), khong don duoc
    cai da lot.

    Vi sao phai co ham nay chu khong xoa tay mot lan: distill van dang nhai 7308
    raw_turns backlog, moi cycle 10 phut sinh ~10000 chunk moi tu chinh dong rac
    ay, va moi chunk la mot viec embed. Do 2026-08-20: 97064 live chunk chua co
    vector, 81090 trong so do la _failed_runs -> ~84% hang doi embed la rac. Xoa
    tay chi sach mot lan roi lai day len; ham nay chay moi scan nen no tu can.

    Nguon su that DUY NHAT la DEAD_RUN_DIRS - cung tap ma walk_files() dung de
    prune. Khong hardcode duong dan thu hai: them mot ten vao DEAD_RUN_DIRS la ca
    ingress (Fix-4) va cleanup (Fix-6) doi theo cung luc, khong bao gio lech nhau.

    Khop theo SEGMENT, khong phai substring: pattern la BS + ten + BS tren ban sao
    duong dan da boc hai dau. Do do file ledger THAT 'qsleep_failed_groups.jsonl'
    duoc THA, du ten no co chua '_failed'. Do 2026-08-20:
    substring match an oan dung 88 row nay; segment match = 15785, khop chinh xac
    con so Python tinh duoc, va Z5-only (zero collateral tren Z1/Z2/Z3/Z4/Z6).

    raw_turns KHONG bao gio bi xoa o day: content_hash UNIQUE la tombstone duy
    nhat chan re-ingest. Thay vi xoa, danh status='skipped' - dung trang thai ma
    distill dung cho rac - nen tu lan sau hard_purge_skipped_derived() (Fix-3) tu
    nhan tiep, va distill khong con chon chung de nhai nua.

    Tat bang CLM_PURGE_DEAD_RUN_DERIVED=0 (mac dinh ON, di cung Fix-4)."""
    if os.environ.get("CLM_PURGE_DEAD_RUN_DERIVED", "1").strip().lower() in (
            "0", "false", "off", "no"):
        return {"total": 0, "disabled": True}
    if not _dead_run_dirs_enabled():
        # Fix-4 dang tat -> nguoi goi CO Y muon ingest lai cay failed-run. Don o
        # day se dau lai chinh y do ay, nen im lang khong lam gi.
        return {"total": 0, "skipped_ingress_off": True}

    stats: dict[str, int] = {}
    # Fix-7b: ly do dung som la mot chuoi, khong phai counter. Giu rieng o day
    # de stats van la dict[str, int] thuan - _bump()/stats.get()+0 o duoi cong
    # so, va mot union int|str se lam ca ba phep cong do khong con kiem tra duoc.
    stopped_early: str | None = None
    _bs = chr(92)
    # Boc ca hai dau va doi / thanh \ de mot segment o dau/cuoi duong dan van co
    # delimiter hai ben - neu khong, path bat dau bang '_failed\...' se truot.
    _norm = ("('" + _bs + "' || replace(lower(rt.source_path), '/', '"
             + _bs + "') || '" + _bs + "')")
    _seg = " OR ".join("instr(" + _norm + ", ?)>0" for _ in DEAD_RUN_DIRS)
    _pats = [_bs + d.lower() + _bs for d in sorted(DEAD_RUN_DIRS)]
    _where = ("rt.source_type='file' AND rt.deleted_at IS NULL AND (" + _seg + ")")

    def _batches(seq, size: int = 400):
        for i in range(0, len(seq), size):
            yield seq[i:i + size]

    def _bump(key: str, n: int) -> None:
        if n:
            stats[key] = stats.get(key, 0) + n

    def _ids_for(tbl: str, rt_part: list[int]) -> list[int]:
        """Live derived ids for ONE batch of raw_turn ids (Fix-7b: per-batch, so the
        selection no longer materialises 191k ids before the first delete)."""
        out: list[int] = []
        for part in _batches(rt_part):
            qm = ",".join("?" * len(part))
            try:
                out += [int(r[0]) for r in conn.execute(
                    "SELECT id FROM " + tbl + " WHERE deleted_at IS NULL"
                    " AND raw_turn_id IN (" + qm + ")", part).fetchall()]
            except sqlite3.OperationalError:
                return out
        return out

    def _del(tbl: str, col: str, ids: list[int], key: str | None = None) -> None:
        """DELETE tbl WHERE col IN ids, theo batch.

        Fix-7b: "bang khong ton tai" va "database is locked" la HAI viec khac nhau,
        du sqlite3 nem cung mot OperationalError. qwen_semantic_scores va
        query_feedback khong co trong moi schema, nen bo qua chung la dung. Nhung
        lock thi PHAI noi len de vong lo ngoai rollback lo do va dung lai - neu
        nuot ca hai (nhu ban dau) thi mot bang thieu se giet ca purge, va do dung
        la loi verify_fix7b H1/H4 bat duoc: purge chi xoa 1 lo roi bao stopped_early.
        """
        if not ids:
            return
        for part in _batches(ids):
            qm = ",".join("?" * len(part))
            try:
                cur = conn.execute(
                    "DELETE FROM " + tbl + " WHERE " + col + " IN (" + qm + ")", part)
            except sqlite3.OperationalError as exc:
                if "no such table" in str(exc) or "no such column" in str(exc):
                    return
                raise
            _bump(key or tbl, cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0)

    now = utc_now()
    # Fix-7b (2026-08-20): CHIA LO, khong mot savepoint khong lo.
    #
    # Ban dau ca ham nay nam trong DUNG mot SAVEPOINT. Do that 23:28-23:40 khi lan
    # dau chay tren backlog tich 93h: 191568 chunk + 191568 point => ~640s CPU va
    # WAL phinh 305MB, va vi WAL chi cho MOT writer, run watcher tiep theo chet ngay
    # o ensure_schema voi "database is locked". Mot transaction cang dai thi cang
    # nhieu tien trinh khac bi chan - va Q chay 24/24 nen "khong bao gio nhanh nhung
    # phai on dinh" (Anh) co nghia la KHONG duoc giu lock lau.
    #
    # Nen: moi LO raw_turns (mac dinh 2000) la mot savepoint rieng, commit ngay sau
    # do. Lo nao loi thi ROLLBACK dung lo ay va dung lai, cac lo truoc DA commit nen
    # cong viec khong mat. Dieu nay an toan vi cac lo doc lap nhau: lo N chi xoa
    # derived cua chinh rt_ids trong lo N, khong doc gi tu lo khac. Xoa nua roi dung
    # giua duong khong tao trang thai xau - raw_turn con lai chi don gian la se duoc
    # don o cycle sau, va cycle sau chay sau 10 phut.
    #
    # FK order trong tung lo van la leaf -> root (F026), khong doi.
    RT_BATCH = 2000
    last_id: int | None = None
    while True:
        if _step_budget_exhausted() or _purge_stop_reason() is not None:
            stopped_early = _purge_stop_reason() or "budget_exhausted"
            break
        # Limit the input page as well as output, even when matches are sparse.
        after = " WHERE id > ?" if last_id is not None else ""
        params = [last_id, RT_BATCH] if last_id is not None else [RT_BATCH]
        try:
            page = conn.execute(
                "WITH page AS MATERIALIZED (SELECT id, source_type, deleted_at, source_path"
                " FROM raw_turns" + after + " ORDER BY id LIMIT ?) "
                "SELECT rt.id, (" + _where + ") FROM page rt ORDER BY rt.id",
                [*params, *_pats]).fetchall()
        except sqlite3.OperationalError as exc:
            if "no such table" not in str(exc) and "no such column" not in str(exc):
                stopped_early = err_type_and_tail(exc, 80)
            break
        if not page:
            break
        last_id = int(page[-1][0])
        rt_part = [int(row[0]) for row in page if row[1]]
        if not rt_part:
            continue
        if _step_budget_exhausted() or _purge_stop_reason() is not None:
            stopped_early = _purge_stop_reason() or "budget_exhausted"
            break
        # Snapshot de rollback counter cung voi rollback DB (xem except ben duoi).
        _snap = dict(stats)
        chunk_ids = _ids_for("rag_chunks", rt_part)
        point_ids = _ids_for("distilled_points", rt_part)
        conn.execute("SAVEPOINT folder_watcher_purge_deadrun")
        try:
            if chunk_ids:
                for tbl in ("vector_chunks", "vector_chunks_v2", "vector_chunks_semantic"):
                    _del(tbl, "chunk_id", chunk_ids)
                _del("rag_chunks_fts", "rowid", chunk_ids, key="rag_chunks_fts")
                _del("rag_chunks", "id", chunk_ids)
            if point_ids:
                for tbl in ("vector_chunks", "vector_chunks_v2", "vector_chunks_semantic",
                            "memory_tags"):
                    _del(tbl, "point_id", point_ids)
                for tbl in ("qwen_semantic_scores", "query_feedback"):
                    _del(tbl, "distilled_point_id", point_ids)
                _del("distilled_points", "id", point_ids)
            # Tombstone: giu raw_turns, chi doi status. 'skipped' la trang thai distill
            # dung cho rac, nen Fix-3 nhan tiep tu lan sau va distill khong chon lai.
            marked = 0
            for part in _batches(rt_part):
                qm = ",".join("?" * len(part))
                cur = conn.execute(
                    "UPDATE raw_turns SET status='skipped',"
                    " deleted_reason=COALESCE(deleted_reason,?)"
                    " WHERE status<>'skipped' AND id IN (" + qm + ")",
                    ["folder_watcher: dead-run dir (Fix-6) " + now] + list(part))
                if cur.rowcount and cur.rowcount > 0:
                    marked += cur.rowcount
            if marked:
                stats["raw_turns_marked_skipped"] = (
                    stats.get("raw_turns_marked_skipped", 0) + marked)
            conn.execute("RELEASE SAVEPOINT folder_watcher_purge_deadrun")
            conn.commit()
        except sqlite3.OperationalError as _lock:
            # Lock/busy la binh thuong khi Q chay 24/24: nhuong lai, cycle sau don
            # tiep. Cac lo da commit van con.
            #
            # Fix-7b: phai HOAN LAI counter cua lo bi huy. _bump() da cong vao stats
            # truoc khi biet lo nay se rollback, nen neu khong tra lai thi ham bao
            # "da xoa N" trong khi DB khong xoa gi - operator doc log se tin la sach.
            stats.clear()
            stats.update(_snap)
            try:
                conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_purge_deadrun")
                conn.execute("RELEASE SAVEPOINT folder_watcher_purge_deadrun")
            except sqlite3.OperationalError:
                pass
            stopped_early = err_type_and_tail(_lock, 80)
            break
        except Exception:
            conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_purge_deadrun")
            conn.execute("RELEASE SAVEPOINT folder_watcher_purge_deadrun")
            raise
    out: dict[str, int | str] = dict(stats)
    out["total"] = stats.get("rag_chunks", 0) + stats.get("distilled_points", 0)
    if stopped_early is not None:
        out["stopped_early"] = stopped_early
    return out


def reconcile_orphans(conn: sqlite3.Connection, reason: str = "folder_watcher: orphan of deleted raw_turn") -> dict:
    """Soft-delete derived rows whose raw_turn is already deleted.

    soft_delete_source()/apply_ttl() cascade only over the ids THEY delete. Any raw
    turn retired by someone else - a noise purge, a zone migration, an older watcher
    build without the cascade - left its distilled_points / rag_chunks / vectors LIVE,
    so retrieval kept serving knowledge derived from content that no longer exists.
    Measured 2026-07-24 before this landed: 6762 orphaned points, 6761 orphaned chunks,
    190 orphaned v2 vectors.

    Idempotent and cheap: after the first pass each scan finds nothing.
    """
    now = utc_now()
    stats: dict[str, int] = {}
    stopped_early: str | None = None
    # FW v15 §7: chunked pagination per table — no COUNT-then-unbounded-UPDATE.
    # Each chunk selects at most _PURGE_CHUNK matching ids (ORDER BY id, id >
    # cursor), marks them in its own savepoint, commits, then saves the per-table
    # id cursor. The count is len(selected ids), NOT cur.rowcount: on the first
    # live run the UPDATEs retired 6762 + 6761 + 190 rows while rowcount reported
    # 0 (kept from the original comment). Idempotent: marked rows no longer match.
    for tbl in ("distilled_points", "rag_chunks", "vector_chunks", "vector_chunks_v2"):
        ckey = "reconcile:" + tbl
        cursor = int(_PURGE_CURSOR.get(ckey, 0))
        while True:
            stopped_early = _purge_stop_reason()
            if stopped_early is not None:
                break
            try:
                ids = [int(r[0]) for r in conn.execute(
                    f"SELECT id FROM {tbl} WHERE deleted_at IS NULL AND raw_turn_id IN "
                    f"(SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL) "
                    f"AND id > ? ORDER BY id LIMIT ?", (cursor, _PURGE_CHUNK)).fetchall()]
            except sqlite3.OperationalError:
                stats.setdefault(tbl, 0)  # table or column absent on this schema version
                break
            if not ids:
                _save_purge_cursor(ckey, 0)
                break
            conn.execute("SAVEPOINT folder_watcher_reconcile")
            try:
                qm = ",".join("?" * len(ids))
                conn.execute(
                    f"UPDATE {tbl} SET deleted_at=?, deleted_by='folder_watcher', deleted_reason=? "
                    f"WHERE id IN ({qm})", (now, reason, *ids))
                conn.execute("RELEASE SAVEPOINT folder_watcher_reconcile")
                conn.commit()
            except Exception as exc:
                conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_reconcile")
                conn.execute("RELEASE SAVEPOINT folder_watcher_reconcile")
                _append_watcher_log("reconcile chunk failed (" + tbl + "): " + err_type_and_tail(exc, 120))
                stopped_early = "chunk_failed"
                break
            stats[tbl] = stats.get(tbl, 0) + len(ids)
            cursor = ids[-1]
            _save_purge_cursor(ckey, cursor)
        if stopped_early is not None:
            break
    # rag_indexed drift guard: orphan tombstone above marks the distilled_point but
    # leaves rag_indexed=1 in place. Reset the flag here, chunked, same protocol.
    if stopped_early is None:
        ckey = "reconcile:rag_indexed"
        cursor = int(_PURGE_CURSOR.get(ckey, 0))
        while True:
            stopped_early = _purge_stop_reason()
            if stopped_early is not None:
                break
            try:
                ids = [int(r[0]) for r in conn.execute(
                    "SELECT id FROM distilled_points WHERE rag_indexed != 0 "
                    "AND deleted_at IS NOT NULL AND raw_turn_id IN "
                    "(SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL) "
                    "AND id > ? ORDER BY id LIMIT ?", (cursor, _PURGE_CHUNK)).fetchall()]
            except sqlite3.OperationalError:
                break  # rag_indexed column absent on older schema
            if not ids:
                _save_purge_cursor(ckey, 0)
                break
            conn.execute("SAVEPOINT folder_watcher_reconcile")
            try:
                qm = ",".join("?" * len(ids))
                conn.execute(f"UPDATE distilled_points SET rag_indexed=0 WHERE id IN ({qm})", ids)
                conn.execute("RELEASE SAVEPOINT folder_watcher_reconcile")
                conn.commit()
            except Exception as exc:
                conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_reconcile")
                conn.execute("RELEASE SAVEPOINT folder_watcher_reconcile")
                _append_watcher_log("reconcile rag_indexed chunk failed: " + err_type_and_tail(exc, 120))
                stopped_early = "chunk_failed"
                break
            cursor = ids[-1]
            _save_purge_cursor(ckey, cursor)
    # vector_chunks_semantic: same chunked mark, keyed by the semantic row id.
    if stopped_early is None:
        ckey = "reconcile:vector_chunks_semantic"
        cursor = int(_PURGE_CURSOR.get(ckey, 0))
        while True:
            stopped_early = _purge_stop_reason()
            if stopped_early is not None:
                break
            try:
                ids = [int(r[0]) for r in conn.execute(
                    "SELECT id FROM vector_chunks_semantic WHERE deleted_at IS NULL AND chunk_id IN "
                    "(SELECT id FROM rag_chunks WHERE deleted_at IS NOT NULL) "
                    "AND id > ? ORDER BY id LIMIT ?", (cursor, _PURGE_CHUNK)).fetchall()]
            except sqlite3.OperationalError:
                stats.setdefault("vector_chunks_semantic", 0)
                break
            if not ids:
                _save_purge_cursor(ckey, 0)
                break
            conn.execute("SAVEPOINT folder_watcher_reconcile")
            try:
                qm = ",".join("?" * len(ids))
                conn.execute(
                    "UPDATE vector_chunks_semantic SET deleted_at=?, deleted_by='folder_watcher', deleted_reason=? "
                    f"WHERE id IN ({qm})", (now, reason, *ids))
                conn.execute("RELEASE SAVEPOINT folder_watcher_reconcile")
                conn.commit()
            except Exception as exc:
                conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_reconcile")
                conn.execute("RELEASE SAVEPOINT folder_watcher_reconcile")
                _append_watcher_log("reconcile semantic chunk failed: " + err_type_and_tail(exc, 120))
                stopped_early = "chunk_failed"
                break
            stats["vector_chunks_semantic"] = stats.get("vector_chunks_semantic", 0) + len(ids)
            cursor = ids[-1]
            _save_purge_cursor(ckey, cursor)
    # zone_index / rag_chunks_fts: chunked DELETEs. The PARENT rows persist after
    # the child delete, so the cursor must advance to the last parent id of the
    # page (not by a fixed id increment, which would re-select the same parents).
    for tbl, col, parent in (("zone_index", "raw_turn_id", "raw_turns"),
                             ("rag_chunks_fts", "rowid", "rag_chunks")):
        if stopped_early is not None:
            break
        ckey = "reconcile:" + tbl
        cursor = int(_PURGE_CURSOR.get(ckey, 0))
        while True:
            stopped_early = _purge_stop_reason()
            if stopped_early is not None:
                break
            try:
                page = [int(r[0]) for r in conn.execute(
                    f"SELECT id FROM {parent} WHERE deleted_at IS NOT NULL "
                    f"AND id > ? ORDER BY id LIMIT ?", (cursor, _PURGE_CHUNK)).fetchall()]
            except sqlite3.OperationalError:
                break
            if not page:
                _save_purge_cursor(ckey, 0)
                break
            conn.execute("SAVEPOINT folder_watcher_reconcile")
            try:
                qm = ",".join("?" * len(page))
                conn.execute(f"DELETE FROM {tbl} WHERE {col} IN ({qm})", page)
                conn.execute("RELEASE SAVEPOINT folder_watcher_reconcile")
                conn.commit()
            except sqlite3.OperationalError:
                conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_reconcile")
                conn.execute("RELEASE SAVEPOINT folder_watcher_reconcile")
                break  # fts/zone table absent on this schema version
            except Exception as exc:
                conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_reconcile")
                conn.execute("RELEASE SAVEPOINT folder_watcher_reconcile")
                _append_watcher_log("reconcile delete chunk failed (" + tbl + "): " + err_type_and_tail(exc, 120))
                stopped_early = "chunk_failed"
                break
            cursor = page[-1]
            _save_purge_cursor(ckey, cursor)
    # FW v15 fix: stopped_early is a STRING, so it cannot go into
    # stats: dict[str, int]. Same widening HEAD already used for
    # hard_purge_dead_run_derived (fw_740dc08.py:1711).
    out: dict[str, int | str] = dict(stats)
    out["total"] = sum(v for k, v in stats.items() if k != "total")
    if int(out["total"] or 0) > 0:
        try:
            from clm_semantic_embed import invalidate_live_rows_cache
            invalidate_live_rows_cache()
        except Exception:
            pass
    if stopped_early is not None:
        out["stopped_early"] = stopped_early
    return out


def revive_derived(conn: sqlite3.Connection, raw_turn_id: int) -> int:
    """Revive watcher-retired lineage and its missing FTS mirror atomically.

    Other deletion owners stay retired. Optional vector tables may be absent;
    an FTS failure must roll back this revival, never leave a live unindexed row.
    """
    if not conn.in_transaction:
        conn.execute("BEGIN")
    conn.execute("SAVEPOINT revive_derived")
    try:
        revived = 0
        for tbl in ("distilled_points", "rag_chunks", "vector_chunks", "vector_chunks_v2"):
            try:
                cur = conn.execute(
                    f"UPDATE {tbl} SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
                    f"WHERE raw_turn_id=? AND deleted_at IS NOT NULL AND deleted_by='folder_watcher'",
                    (raw_turn_id,),
                )
                revived += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            except sqlite3.OperationalError:
                if tbl == "rag_chunks":
                    raise
        try:
            conn.execute(
                "UPDATE vector_chunks_semantic SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
                "WHERE deleted_at IS NOT NULL AND deleted_by='folder_watcher' AND chunk_id IN "
                "(SELECT id FROM rag_chunks WHERE raw_turn_id=? AND deleted_at IS NULL)",
                (raw_turn_id,),
            )
        except sqlite3.OperationalError:
            pass
        conn.execute(
            "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) "
            "SELECT r.id, COALESCE(r.chunk_text,''), COALESCE(r.subject,''), COALESCE(r.subtopic,''), "
            "COALESCE(r.tags_json,'') || ' ' || COALESCE(r.aliases_json,'') "
            "FROM rag_chunks r WHERE r.raw_turn_id=? AND r.deleted_at IS NULL "
            "AND NOT EXISTS (SELECT 1 FROM rag_chunks_fts f WHERE f.rowid=r.id)",
            (raw_turn_id,),
        )
        conn.execute("RELEASE revive_derived")
        return revived
    except BaseException:
        conn.execute("ROLLBACK TO revive_derived")
        conn.execute("RELEASE revive_derived")
        raise


def soft_delete_source(conn: sqlite3.Connection, source_path: str, zone: str | None, subzone=None) -> int:
    """Soft-delete exact live file rows and all downstream indexes for one source.

    subzone=None keeps the legacy behaviour byte-for-byte. With a subzone
    (S6 line-level law, PLAN.md:35(iii)): retire only this track's
    zone_index lines; a row that still holds a live line of another track
    is kept, and only a row with no live line left is soft-deleted.
    The return value keeps its meaning: number of rows soft-deleted.
    """
    where = "source_path=? AND deleted_at IS NULL"
    params: list = [source_path]
    try:
        if _has_column(conn, "raw_turns", "source_type"):
            where += " AND source_type='file'"
    except Exception:
        pass
    if zone is None:
        where += " AND zone IS NULL"
    else:
        where += " AND zone=?"
        params.append(zone)
    ids = [r[0] for r in conn.execute(
        "SELECT id FROM raw_turns WHERE " + where,
        params).fetchall()]
    if not ids:
        return 0
    if subzone is not None:
        stamp = utc_now()
        doomed = []
        for row_id in ids:
            _retire_track_line(conn, int(row_id), zone, subzone, stamp=stamp)
            if not _has_live_line_outside_track(conn, int(row_id), zone, subzone):
                doomed.append(int(row_id))
        ids = doomed
        if not ids:
            return 0
    soft_delete_subtree(
        conn, raw_turn_ids=ids, actor="folder_watcher",
        reason="folder_watcher: source file removed",
    )
    return len(ids)


def replace_file_atomic(
    conn: sqlite3.Connection,
    path: str,
    zone: str,
    subzone,
    project: str,
    content: str,
) -> int:
    """Incremental replace (Fix-1 2026-08-20): chi distill lai chunk THAY DOI.

    Cu: soft-delete het chunk cua file roi ingest lai -> QNight phai distill lai TOAN BO
    du chi doi 1 dong (con lam shift turn_index -> content_hash doi hang loat). Moi:
    so tung chunk theo prompt_sha256 (hash rieng NOI DUNG chunk, khong kem idx):
      - chunk trung prompt_sha con song -> GIU NGUYEN row + distilled (chi update idx/line).
      - chunk moi (prompt_sha chua co) -> INSERT (se duoc distill sau).
      - chunk cu khong con trong ban moi -> soft-delete (cascade distilled/rag).
    Tat ca trong 1 savepoint. Returns so chunk moi insert."""
    from clm_lib.input_contract import contract_enabled
    if contract_enabled():
        return ingest_file(conn, path, zone, subzone, project, content=content)
    from clm_lib.file_snapshot import prepare_file_snapshot
    content, redacted, reason = prepare_file_snapshot(path, content)
    if reason:
        _report_policy_skip(reason, path)
        return 0
    from clm_lib.routes_write import _retire_stale_file_chunks

    def _retire_track_scoped(conn_, *, raw_turn_ids, actor, reason, stamp=None, **_ignored):
        # S7 (PLAN.md:35(iii)): retire only rows owned by the track being
        # written. A stale row that still holds a live zone_index line of
        # another track keeps its row; only this track's line is retired.
        # Rows with no live line outside this track retire as before.
        doomed = []
        for row_id in raw_turn_ids or []:
            _retire_track_line(conn_, int(row_id), zone, subzone, stamp=stamp)
            if not _has_live_line_outside_track(conn_, int(row_id), zone, subzone):
                doomed.append(int(row_id))
        if doomed:
            soft_delete_subtree(conn_, raw_turn_ids=doomed, actor=actor,
                                reason=reason, stamp=stamp)

    conn.execute("SAVEPOINT folder_watcher_replace")
    try:
        # D1 code-dump gate: neu ban moi la code-dump, giu nguyen hanh vi cu (khong doi).
        reject_reason = _code_dump_filter_reason("A", path, content)
        if reject_reason is not None:
            _record_code_dump_reject(conn, path, zone, reject_reason)
            conn.execute("RELEASE SAVEPOINT folder_watcher_replace")
            return 0
        new_chunks = chunk_text(content)
        ts = utc_now()
        session_id = f"watch-{hashlib.md5(path.encode()).hexdigest()[:12]}"
        # prompt_sha -> (chunk, ls, le, idx) cho ban moi.
        new_by_sha = {}
        for idx, (chunk, ls, le) in enumerate(new_chunks):
            psha = hashlib.sha256(chunk.encode("utf-8")).hexdigest()
            new_by_sha[(psha, idx)] = (chunk, ls, le, idx)
        # Cac raw_turns LIVE cua source nay: prompt_sha256 -> (id, idx).
        where = "writer=? AND source_path=? COLLATE NOCASE AND deleted_at IS NULL"
        params = ["A", path]
        try:
            if _has_column(conn, "raw_turns", "source_type"):
                where += " AND source_type='file'"
        except Exception:
            pass
        if zone is None:
            where += " AND zone IS NULL"
        else:
            where += " AND zone=?"
            params.append(zone)
        live = {}
        for rid, psha, tidx, rls, rle, rred in conn.execute(
            "SELECT id, prompt_sha256, turn_index, source_line_start, "
            "source_line_end, redacted FROM raw_turns WHERE " + where, params
        ).fetchall():
            live.setdefault(psha, []).append((int(rid), tidx, rls, rle, rred))
        # Retire only after the complete replacement has been assembled.
        keep_ids = set()
        inserted = 0
        # 2) Duyet chunk moi theo thu tu.
        for (psha, _ordinal), (chunk, ls, le, idx) in new_by_sha.items():
            if live.get(psha):
                # C5 (section 6 item 6): turn_index + line span are ROW-level,
                # but a row may carry live zone_index lines of several tracks
                # (Q1 attach model). Reuse a candidate in place only when this
                # replace cannot move another track: the row holds no live
                # line outside this track, or its stored position already
                # equals the target (the UPDATE is then value-identical). A
                # shared row at a different position is left untouched; the
                # chunk falls through to the insert branch. That branch
                # resolves identity by (sha, idx) and mints this track's
                # own row, except when the identity resolves to a live row
                # whose stored position already equals the target in full
                # (turn_index and line span) -- then that row is simply
                # kept, which is sound because neither track's
                # reconstruction order moves and the row is never
                # UPDATE-written from here. If the identity hash instead
                # collides with a live row stored at a different position
                # (e.g. minted at this idx and later moved), the insert
                # branch forces a distinct identity -- see the F1
                # pre-check there. The retire step below
                # drops only this track's line from a shared row that was
                # not kept (S7 law), so it survives for the other track.
                chosen = None
                for cand_pos, cand in enumerate(live[psha]):
                    if (cand[1], cand[2], cand[3], cand[4]) == (idx, ls, le, redacted) or not _has_live_line_outside_track(
                        conn, cand[0], zone, subzone
                    ):
                        chosen = cand_pos
                        break
                if chosen is not None:
                    # Chunk noi dung khong doi -> giu row + distilled; chi cap nhat vi tri.
                    rid = live[psha].pop(chosen)[0]
                    keep_ids.add(rid)
                    conn.execute(
                        "UPDATE raw_turns SET turn_index=?, source_line_start=?, source_line_end=?, redacted=? WHERE id=?",
                        (idx, ls, le, redacted, rid),
                    )
                    try:
                        conn.execute(
                            "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?) "
                            "ON CONFLICT(raw_turn_id, zone, COALESCE(subzone, '')) WHERE deleted_at IS NULL "
                            "DO UPDATE SET ingested_at=excluded.ingested_at",
                            (rid, zone, subzone, ts),
                        )
                    except sqlite3.OperationalError:
                        pass
                    continue
            # 3) Chunk moi that su -> insert (co the revive neu tung ton tai va bi xoa).
            ch = _watch_file_identity(conn, "A", path, psha, idx, zone, keep_ids)
            # C5/F1 (G3b round 1): the identity hash may collide with a LIVE
            # row that was minted at this very idx but has since been moved
            # elsewhere -- its content_hash still encodes idx. The INSERT
            # below would be swallowed and the fallback would keep that row,
            # pinning this chunk at the row's stored position and corrupting
            # this track's reconstruction (silently, inserted=0). If the
            # hash owner is live at a different stored position, force a
            # distinct identity -- the owner's id joins used_ids, so the
            # identity function's |moved: loop mints a new hash -- and give
            # this track its own row at idx. A live owner already AT the
            # target position stays a plain attach; a deleted owner still
            # goes through the revive path below.
            _owner = conn.execute(
                "SELECT id, deleted_at, turn_index, source_line_start, source_line_end "
                "FROM raw_turns WHERE content_hash=?", (ch,),
            ).fetchone()
            if (
                _owner is not None
                and _owner[1] is None
                and (_owner[2], _owner[3], _owner[4]) != (idx, ls, le)
            ):
                ch = _watch_file_identity(conn, "A", path, psha, idx, zone, keep_ids | {_owner[0]})
            cur = conn.execute(
                "INSERT OR IGNORE INTO raw_turns(writer,session_id,project,source_path,"
                "source_line_start,source_line_end,source_user_id,source_assistant_id,turn_index,"
                "user_timestamp,assistant_timestamp,user_prompt,assistant_response,prompt_sha256,"
                "response_sha256,content_hash,redacted,status,created_at,zone,source_type) "
                "SELECT ?,?,?,?,?,?, '', '', ?, ?, NULL, ?, '', ?, '', ?, ?, 'captured', ?, ?, ? "
                "WHERE NOT EXISTS (SELECT 1 FROM raw_turns WHERE content_hash=?)",
                ("A", session_id, project, path, ls, le, idx, ts, chunk, psha, ch, redacted, ts, zone, "file", ch),
            )
            row_id = cur.lastrowid if cur.rowcount > 0 else None
            row_changed = row_id is not None
            if row_id is None:
                existing = conn.execute(
                    "SELECT id, deleted_at FROM raw_turns WHERE content_hash=?", (ch,)
                ).fetchone()
                if existing and existing[1] is not None:
                    row_id = existing[0]
                    conn.execute(
                        "UPDATE raw_turns SET session_id=?, project=?, source_path=?, "
                        "source_line_start=?, source_line_end=?, turn_index=?, user_timestamp=?, "
                        "user_prompt=?, prompt_sha256=?, redacted=?, status='captured', created_at=?, zone=?, "
                        "source_type='file', deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
                        "WHERE id=?",
                        (session_id, project, path, ls, le, idx, ts, chunk, psha, redacted, ts, zone, row_id),
                    )
                    revive_derived(conn, row_id)
                    row_changed = True
                if existing:
                    row_id = existing[0]
            if row_id is not None:
                keep_ids.add(row_id)
                try:
                    conn.execute(
                        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?) "
                        "ON CONFLICT(raw_turn_id, zone, COALESCE(subzone, '')) WHERE deleted_at IS NULL "
                        "DO UPDATE SET ingested_at=excluded.ingested_at",
                        (row_id, zone, subzone, ts),
                    )
                except sqlite3.OperationalError:
                    pass
                inserted += int(row_changed)
        _retire_stale_file_chunks(conn, writer="A", source_type="file",
                                  source_path=path, zone=zone, keep_hashes=set(),
                                  keep_ids=keep_ids, now=ts, retire=_retire_track_scoped)
        conn.execute("RELEASE SAVEPOINT folder_watcher_replace")
        return inserted
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_replace")
        conn.execute("RELEASE SAVEPOINT folder_watcher_replace")
        raise

def apply_ttl(
    conn: sqlite3.Connection,
    zone: str,
    root: str,
    ttl_hours: int,
    current_files: set[str] | None = None,
    subzone=None,
) -> int:
    """Soft-delete expired rows only when their exact source no longer exists.

    A persistent watched file must never oscillate between live and deleted on
    every scan. File presence is authoritative; TTL is a retention fallback for
    missing sources, while explicit removal cleanup still happens immediately.
    """
    now = utc_now()
    cutoff_ms = int((time.time() - int(ttl_hours) * 3600) * 1000)
    root_path = str(Path(root).resolve())
    root_prefix = root_path.rstrip("\\/") + os.sep
    rows = conn.execute(
        "SELECT id, source_path FROM raw_turns WHERE zone=? AND source_type='file' "
        "AND deleted_at IS NULL AND (source_path=? OR source_path LIKE ?) "
        "AND (CASE WHEN typeof(created_at) IN ('integer','real') "
        "OR (trim(CAST(created_at AS TEXT)) <> '' "
        "AND trim(CAST(created_at AS TEXT)) NOT GLOB '*[^0-9]*') "
        "THEN CAST(created_at AS INTEGER) < ? "
        "ELSE datetime(created_at) < datetime('now', ?) END)",
        (zone, root_path, root_prefix + "%", cutoff_ms, f"-{int(ttl_hours)} hours"),
    ).fetchall()
    present = {Path(source).resolve() for source in current_files} if current_files is not None else None
    ids = []
    selected_root = Path(root_path)
    for row_id, source in rows:
        try:
            source_path = Path(str(source)).resolve()
        except (OSError, ValueError):
            continue
        # LIKE is only a prefilter: '_' and '%' in a literal folder name
        # must never expand the set of sources eligible for retirement.
        if source_path != selected_root and not source_path.is_relative_to(selected_root):
            continue
        if source_path in present if present is not None else source_path.exists():
            continue
        ids.append(int(row_id))
    if subzone is not None and ids:
        # S6 line-level law (PLAN.md:35(iii)): an expired, absent row is
        # purged only when it holds no live line of another track. Retire
        # this track's own lines first, then judge what is left.
        stamp = utc_now()
        purge_ids = []
        for row_id in ids:
            _retire_track_line(conn, int(row_id), zone, subzone, stamp=stamp)
            if not _has_live_line_outside_track(conn, int(row_id), zone, subzone):
                purge_ids.append(row_id)
        ids = purge_ids
    if not ids:
        return 0
    reason = f"folder_watcher: TTL {ttl_hours}h expired and source missing"
    soft_delete_subtree(conn, raw_turn_ids=ids, actor="folder_watcher", reason=reason)
    return len(ids)



def _has_column(conn: sqlite3.Connection, table: str, column: str) -> bool:
    try:
        return column in {str(row[1]) for row in conn.execute("PRAGMA table_info(%s)" % table)}
    except sqlite3.OperationalError:
        return False


def audit_missing_source_files(
    conn: sqlite3.Connection,
    limit: int = 1000,
    zone: str | None = None,
    include_full_missing: bool = False,
) -> dict:
    """Bounded dry-run audit for live file captures whose exact source_path is gone."""
    limit = max(1, min(10000, int(limit or 1000)))
    required = {"source_path", "source_type", "deleted_at", "zone"}
    missing_cols = sorted(col for col in required if not _has_column(conn, "raw_turns", col))
    if missing_cols:
        return {"ok": False, "error": "raw_turns missing columns", "missing_columns": missing_cols}
    where = ["deleted_at IS NULL", "source_type='file'", "COALESCE(TRIM(source_path),'')<>''"]
    params: list = []
    if zone:
        where.append("zone=?")
        params.append(str(zone).strip().upper())
    rows = conn.execute(
        "SELECT source_path, zone, COUNT(*) AS raw_count, MIN(id) AS first_raw_id "
        "FROM raw_turns WHERE " + " AND ".join(where) +
        " GROUP BY source_path, zone ORDER BY first_raw_id LIMIT ?",
        (*params, limit),
    ).fetchall()
    missing = []
    checked = 0
    for row in rows:
        source_path = row["source_path"] if isinstance(row, sqlite3.Row) else row[0]
        source_zone = row["zone"] if isinstance(row, sqlite3.Row) else row[1]
        raw_count = row["raw_count"] if isinstance(row, sqlite3.Row) else row[2]
        first_raw_id = row["first_raw_id"] if isinstance(row, sqlite3.Row) else row[3]
        checked += 1
        try:
            exists = Path(str(source_path)).exists()
        except Exception:
            exists = False
        if not exists:
            missing.append({
                "source_path": str(source_path),
                "zone": source_zone,
                "raw_count": int(raw_count or 0),
                "first_raw_id": int(first_raw_id or 0),
            })
    return {
        "ok": True,
        "result": "missing_source_files_audit",
        "checked": checked,
        "limit": limit,
        "bounded": checked >= limit,
        "missing_count": len(missing),
        "missing": missing if include_full_missing else missing[:100],
        "repair_command": "python bin/clm_folder_watcher.py --db librarian.db --repair-missing-sources --repair-limit %d" % limit,
    }


def repair_missing_source_files(
    conn: sqlite3.Connection,
    limit: int = 1000,
    dry_run: bool = True,
    zone: str | None = None,
) -> dict:
    audit = audit_missing_source_files(conn, limit=limit, zone=zone, include_full_missing=not dry_run)
    audit["dry_run"] = bool(dry_run)
    audit["applied"] = False
    if not audit.get("ok") or dry_run:
        return audit
    deleted = 0
    conn.execute("SAVEPOINT folder_watcher_missing_sources")
    try:
        for item in audit.get("missing", []):
            deleted += soft_delete_source(conn, item["source_path"], item.get("zone"))
        conn.execute("RELEASE SAVEPOINT folder_watcher_missing_sources")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_missing_sources")
        conn.execute("RELEASE SAVEPOINT folder_watcher_missing_sources")
        raise
    audit["applied"] = True
    audit["soft_deleted_raw_turns"] = deleted
    return audit


def _load_zone_paths_config(main_db_path: Path) -> dict:
    candidates = [main_db_path.parent / "zone_paths.json", Path(__file__).resolve().parent / "zone_paths.json"]
    for candidate in candidates:
        if not candidate.exists():
            continue
        try:
            data = json.loads(candidate.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {"enabled": False, "zones": {}}
        except Exception as exc:
            return {"enabled": False, "zones": {}, "error": f"zone_paths load failed: {exc}"}
    return {"enabled": False, "zones": {}}


def _zone_config_paths(config: dict, zone: str) -> list[dict]:
    zones = config.get("zones") if isinstance(config, dict) else {}
    raw = zones.get(zone) if isinstance(zones, dict) else None
    if raw is None:
        raw = zones.get(zone.upper()) if isinstance(zones, dict) else None
    if raw is None:
        return []
    if isinstance(raw, str):
        raw = [raw]
    if not isinstance(raw, list):
        return []
    out = []
    for item in raw:
        if isinstance(item, str):
            out.append({"path": item, "recursive": True, "subzone": None, "auto_delete_after_hours": None})
        elif isinstance(item, dict) and item.get("path"):
            out.append({
                "path": str(item.get("path")),
                "recursive": bool(item.get("recursive", True)),
                "subzone": item.get("subzone"),
                "auto_delete_after_hours": item.get("auto_delete_after_hours"),
            })
    return out


def _scan_auto_zones(conn: sqlite3.Connection, main_db_path: Path, dry_run: bool = False) -> dict:
    config = _load_zone_paths_config(main_db_path)
    stats = {"enabled": bool(config.get("enabled")), "zones": 0, "paths": 0, "details": []}
    if not stats["enabled"]:
        if config.get("error"):
            stats["warning"] = config.get("error")
        return stats
    try:
        rows = conn.execute("SELECT name, subzones_json FROM zones WHERE auto_update=1").fetchall()
    except sqlite3.OperationalError as exc:
        stats["warning"] = f"zones query failed: {exc}"
        return stats
    for zone, subzones_json in rows:
        zone = str(zone).upper()
        paths = _zone_config_paths(config, zone)
        if not paths:
            stats["details"].append({"zone": zone, "warning": "auto_update enabled but no zone_paths mapping"})
            continue
        stats["zones"] += 1
        for item in paths:
            row = (
                item["path"],
                str(main_db_path),
                zone,
                item.get("subzone"),
                1 if item.get("recursive", True) else 0,
                item.get("auto_delete_after_hours"),
                None,
                None,
            )
            result = watch_folder(conn, row, dry_run, main_db_path=main_db_path)
            stats["paths"] += 1
            stats["details"].append(result)
    return stats


def run_maintenance_purges(conn: sqlite3.Connection) -> dict:
    """Chay ca 4 hard-purge, doc lap hoan toan voi viec quet thu muc.

    Fix-7 (2026-08-20). Truoc do 4 purge nay nam INLINE trong watch_folder(), tuc
    la "don rac" chi xay ra sau khi "quet xong mot thu muc". Do duoc 2026-08-20:
    pid 107516 giu lock singleton folder_watcher tu 21:28 de ingest Z6 (8242 file,
    ~93h o toc do do duoc 87 file/h). Suot 93h do moi run 10 phut chi in
    {"skipped_overlap": true} nen KHONG mot purge nao chay, trong khi distill van
    nhai 8932 raw_turns backlog va sinh ~65000 chunk rac moi gio. Ket qua: rac tu
    92847 len 147806 chunk = 90.2% hang doi embed, va con ~220000 chunk dang tren
    duong vao. Rac tu sinh nhanh hon toc do Q don duoc chinh la loi thiet ke, khong
    phai loi so lieu.

    Purge khong doc mot byte nao tu filesystem va khong can biet folder nao vua
    quet - no chi doc DB. Nen no phai chay duoc DOC LAP, va day la ham do.

    Thu tu KHONG doi ngau nhien; moi buoc thu hep dau vao cua buoc sau:
      1. reconcile_orphans        - derived mo côi cua raw_turn da xoa
      2. hard_purge_dead          - raw_turns.deleted_at IS NOT NULL
      3. hard_purge_skipped_derived   - status='skipped'
      4. hard_purge_orphan_soft_deleted - derived.deleted_at trong khi rt song
      5. hard_purge_dead_run_derived   - path trong DEAD_RUN_DIRS, rt SONG
      6. hard_purge_semantic_soft_deleted - vector semantic soft-deleted (F2 25/11):
         STRIP BLOB cua tombstone near_duplicate (giu row), DELETE phan con lai
         sau chunk khong song; folder_watcher giu cho revive_derived.
    Buoc 5 dat status='skipped' nen tu lan sau buoc 3 tu dong nhan tiep - khong
    ton tai duong nao de mot row vua bi buoc 5 danh dau lai roi ra ngoai.

    Moi buoc tu bat exception rieng: mot purge loi khong duoc keo 4 cai kia xuong
    theo, va loi phai noi ro ten purge nao de operator khong phai doan.
    """
    stats: dict = {"errors": []}
    step_timings: dict = {}
    steps = (
        ("orphans_cleaned", reconcile_orphans, "reconcile_orphans"),
        ("hard_purged", hard_purge_dead, "hard_purge"),
        ("skipped_derived_purged", hard_purge_skipped_derived, "hard_purge_skipped"),
        ("orphan_derived_purged", hard_purge_orphan_soft_deleted, "hard_purge_orphan"),
        ("dead_run_derived_purged", hard_purge_dead_run_derived, "hard_purge_dead_run"),
        ("semantic_soft_deleted_purged", hard_purge_semantic_soft_deleted, "hard_purge_semantic"),
    )
    for index, (key, fn, label) in enumerate(steps):
        # FW v15 §7: Job 3 runs on its OWN budget (CLM_PURGE_MAX_SEC/_PURGE_T0),
        # not the scan budget. _PURGE_T0 is None outside Job 3, so the monolith
        # path keeps the legacy _budget_exhausted() guard.
        stop = _purge_stop_reason() if _PURGE_T0 is not None else (
            "budget_exhausted" if _budget_exhausted() else None)
        if stop is not None:
            stats["stopped_early"] = stop
            break
        _step_t0 = time.monotonic()
        try:
            result = fn(conn)
            # Step 5 already commits each page. The other steps commit per chunk
            # (FW v15 §7); this release covers any trailing no-op transaction.
            if index < 4:
                conn.commit()
            stats[key] = result.get("total", 0)
            if result.get("stopped_early"):
                # FW-L1: keep the FIRST stop reason (a later step must not erase
                # an earlier purge_deadline/chunk_failed). A chunk_failed is a
                # REAL error: record it in errors (the verdict reads errors) and
                # STOP the loop -- the old code overwrote stopped_early and ran
                # the next step, so a chunk failure reported complete/ok=True.
                stats.setdefault("stopped_early", result["stopped_early"])
                if result["stopped_early"] == "chunk_failed":
                    stats["errors"].append(label + ": chunk_failed")
                    break
        except (WriterBusy, WriterDeadline) as exc:
            # FW-H3: a transient admission busy on this purge step is a DEFER, not
            # a step failure. The chunk that raised rolled back its own savepoint;
            # earlier chunks committed and saved their cursor (commit-then-save),
            # so the step resumes next cycle. Record stopped_early=writer_busy and
            # stop the loop WITHOUT appending to errors -- a busy must not fail the
            # cycle (ok=True / status=deferred). FencingError/_LeaseLostError are
            # NOT caught here: they cross to run_purge_job's fatal handler.
            if conn.in_transaction:
                conn.rollback()
            stats[key] = 0
            stats["stopped_early"] = "writer_busy"
            _append_watcher_log(label + " deferred (writer busy): " + err_type_and_tail(exc, 120), event="defer")
            break
        except Exception as exc:
            if conn.in_transaction:
                conn.rollback()
            stats[key] = 0
            stats["errors"].append(label + ": " + err_type_and_tail(exc, 120))
        finally:
            # FW-M3: per-step timing (S1 needs these numbers to attribute a long
            # purge: loop vs count vs rebuild). Recorded even on a busy/error stop.
            step_timings[label] = round(time.monotonic() - _step_t0, 3)
    stats["step_timings"] = step_timings
    return stats


# --- FW v15 S5: Job 2 - processor (bounded consumer) --------------------------
# Plan: fw_plan_split/w_04.txt (S5, plan lines 116-120) + w_05.txt (S6, queue
# contract). Batch-pop loop over input_pipeline.run_job (no batch-pop API
# exists), two-phase reaper between batches every 2 scans, per-pass queue
# collapse (Q_max=256) with a durable collapse record + on-disk visited set.
#
# API EVIDENCE (live source verified 2026-11-22; file:line -> signature):
#   bin/clm_lib/input_pipeline.py:145 -> submit(conn, body, *, snapshot=None) -> dict
#   bin/clm_lib/input_pipeline.py:173 -> transition(conn, job_id, action) -> dict
#       mapping at :175 = {"cancel": ("queued","cancelled"), "retry": ("failed","queued")}
#   bin/clm_lib/input_pipeline.py:184 -> run_job(conn, job_id, consume) -> dict
#       ONE job per call; requires idle connection (:187-188); commits internally
#   bin/clm_lib/input_pipeline.py:229 -> recover_job(conn, job_id, owner, *, now=None)
#       -> 'failed' + INPUT_OWNER_ABANDONED (:251-252); idle required (:238-239)
#   bin/clm_lib/input_pipeline.py:37  -> RECOVERY_GRACE_SECONDS = 300.0
#   bin/clm_lib/input_pipeline.py:21-33 -> input_requests SCHEMA; indexes
#       input_requests_pending(state,created_at) :30,
#       idx_input_requests_state_updated_at :32 (clone-provisioned, no runtime DDL)
#   bin/clm_lib/input_pipeline.py:129-134 -> normalize() allowed set includes "pass_id" (:133)
#   bin/clm_lib/input_pipeline.py:163-165 -> dedup early-return carries duplicate=True
#   bin/clm_lib/runlock.py:513 -> class SingletonLease (.name :523, .identity :526,
#       .check_lease() :566)
#   bin/clm_lib/runlock.py:602 -> acquire_singleton_lock_with_lease(name) -> SingletonLease|None
#       (acquisition belongs to the caller/main; the reaper REUSES the identity)
#   bin/clm_lib/writer_admission.py:544 -> connect_writer(database, timeout=60., *,
#       writer="writer", uri=False, lock_name=None, lease_identity=None, **kwargs)
#   bin/clm_lib/writer_admission.py:74 -> class FencingError(RuntimeError)
#   bin/clm_lib/writer_admission.py:463-479 -> commit-time lease fence
#   bin/clm_lib/routes_write.py:878 -> _handle_ingest_path_legacy(body, *,
#       _validated_file, _job_conn, _db_target)
#   bin/clm_folder_watcher.py:28 -> _HERE (bin\); :40 -> MAIN_DB
#   bin/clm_folder_watcher.py:81-108 -> _JOB_TAG, _ACTIVE_LEASE, _SIDECAR_WRITE_FAILED,
#       _BATCH_CLAIM_DEADLINE, _RESCAN_CANCELLED/_RESCAN_VISITED_PATH/_RESCAN_PASS_ID
#   bin/clm_folder_watcher.py:115 -> _reset_vision_strikes(); :117 -> _LeaseLostError
#   bin/clm_folder_watcher.py:125 -> _batch_claim_deadline_exceeded(); :216 -> _budget_exhausted()
#   bin/clm_folder_watcher.py:175 -> _checkpoint(phase, last_file); :198 -> _finish_run(summary, db_path)
#   bin/clm_folder_watcher.py:465,568 -> walk_files(root, recursive=True, scan_errors=None,
#       filtered_out=None, *, cursor=None) yields (str(path), mtime, size)
#   bin/clm_folder_watcher.py:2740-2746 -> consume idiom (snapshot + _handle_ingest_path_legacy)
#   bin/clm_folder_watcher.py:3410 -> PRAGMA busy_timeout idiom; :3475-3478 -> watched_folders SELECT
#   bin/clm_folder_watcher.py:3646 -> _append_watcher_log(detail, db_path=None)
#   bin/clm_folder_watcher.py:34 -> err_type_and_tail (clm_lib.error_format)
# Host module imports already present (clm_folder_watcher.py:11-21): json, os,
# sqlite3, time, Path. This block adds no new top-level import.

# S5 batch bound: 64 jobs per batch (w_04:45, starting value, re-tuned in S12).
PROCESSOR_BATCH_SIZE = 64
# S5 batch-level claim deadline: 240s true hold (host comment :88); in-flight
# jobs finish after the deadline - the loop stops only BETWEEN claims.
PROCESSOR_BATCH_CLAIM_SECONDS = 240.0
# S5 reaper grace: now-300s cutoff (w_04:19) == input_pipeline.RECOVERY_GRACE_SECONDS
# (input_pipeline.py:37); local constant so the reaper reads one pinned value.
REAPER_GRACE_SECONDS = 300.0
# S5 retry phase: attempt<3 IN THE WHERE CLAUSE, ORDER BY updated_at ASC LIMIT 100
# (w_04:20-22). attempt>=3 stays 'failed' with its error = the dead-letter marking.
REAPER_MAX_ATTEMPTS = 3
REAPER_RETRY_LIMIT = 100
# S5 reaper fail-fast: 5s busy_timeout, NOT the FW's 60s (w_04:27-29); a wedged
# writer-holder blocks BEGIN IMMEDIATE -> log the block, retry next cycle.
REAPER_BUSY_TIMEOUT_MS = 5000
# Reaper cadence: BETWEEN batches, every 2 scans (task hard requirement 2).
REAPER_EVERY_N_SCANS = 2
# S5 collapse trigger: PER-INVENTORY-PASS item_count > Q_max=256 (w_04:49-52).
# Borrowed from CGraph; MUST be re-tuned against measured per-file cost (S12).
# Total queue depth (the chronic ~2500-2708 backlog) NEVER fires the collapse.
COLLAPSE_Q_MAX = 256
# Rescan cursor checkpoint cadence. The plan pins temp+rename cursor updates
# "as the rescan walks" (w_04:161-162) but gives no per-file frequency; a
# per-file rewrite of the full record is O(files x record_size). Every 256
# files + every folder boundary bounds the re-walk window; re-walked covered
# items are dedup no-ops (input_pipeline.py:163-165).
RESCAN_CURSOR_CHECKPOINT_FILES = 256
# FW v15 §6 (sec_05:128): bounded durable queue. The producer BLOCKS at the
# high-water mark - it never drops and never sheds to a fallback ("deferred
# files retried, never silently dropped", §13.4). Two thresholds, not one, so
# the gate cannot flap. Starting values; §12 re-tunes them against measurement.
QUEUE_MAX_ITEMS = 10000
QUEUE_HIGH_WATER = 0.80
QUEUE_LOW_WATER = 0.40
# Depth poll cadence while Job 1 waits for space (plan 128: "polls the queue
# depth every 30s"). Each poll also checks _budget_exhausted().
QUEUE_POLL_SEC = 30.0


def _pass_marker_path(pass_id) -> Path:
    # S5 pass-completion marker bin\pass_<pass_id>.json (w_04:80-83).
    return _HERE / ("pass_%s.json" % pass_id)


def _collapse_record_path(pass_id) -> Path:
    # S5 durable collapse record bin\collapse_<pass_id>.json (w_04:122,180-182).
    return _HERE / ("collapse_%s.json" % pass_id)


def _collapse_visited_path(pass_id) -> Path:
    # S5 visited set is a SEPARATE line-delimited file - never inside the JSON
    # record, never a RAM set (w_04:182-185, R2 N2 two-files/two-formats).
    return _HERE / ("collapse_%s.visited" % pass_id)


def _read_sidecar_json(path: Path) -> dict | None:
    """Read a JSON sidecar; absent -> None, corrupt/unreadable -> log + None."""
    try:
        with open(path, encoding="utf-8") as fh:
            obj = json.load(fh)
        return obj if isinstance(obj, dict) else None
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        _append_watcher_log("sidecar unreadable: " + str(path))
        return None


def _write_collapse_record(record: dict, path: Path) -> bool:
    """temp+rename, host idiom (_save_purge_cursor :145-156). False = not durable."""
    global _SIDECAR_WRITE_FAILED, _SIDECAR_WRITE_FAILED_BY_SITE
    try:
        tmp = str(path) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(record, fh, ensure_ascii=False)
        os.replace(tmp, path)
        return True
    except OSError:
        _SIDECAR_WRITE_FAILED += 1
        _SIDECAR_WRITE_FAILED_BY_SITE["collapse_record"] = _SIDECAR_WRITE_FAILED_BY_SITE.get("collapse_record", 0) + 1
        _append_watcher_log("collapse record write failed: " + str(path))
        return False


def _list_open_collapse_records() -> list[tuple[int, Path, dict]]:
    """Resume-first scan (w_04:153-158): record EXISTENCE alone is the predicate.

    Sorted oldest pass_id first. The glob matches live records only: quarantined
    forms (collapse_<id>.json.corrupt-*) and .tmp sidecars do not match *.json
    with a parseable int stem.
    """
    out: list[tuple[int, Path, dict]] = []
    for path in _HERE.glob("collapse_*.json"):
        try:
            pid = int(path.stem.split("_", 1)[1])
        except (IndexError, ValueError):
            continue
        obj = _read_sidecar_json(path)
        if not isinstance(obj, dict) or "cancelled" not in obj:
            # NOTE: quarantine rename (.corrupt-*) is the S7 rebuild path, not
            # Job 2's; log and leave the file for that path (see OPEN QUESTIONS).
            _append_watcher_log("collapse record unreadable; left for quarantine rebuild: " + str(path))
            continue
        out.append((pid, path, obj))
    out.sort(key=lambda item: item[0])
    return out


def _newest_completed_marker(skip_pass_ids: set[int]) -> tuple[int, dict] | None:
    """Newest COMPLETED pass marker wins (w_04:84-85); a pass with NO marker is
    still running/crashed and is never counted (w_04:99-101). Markers whose
    pass_id has an in-progress collapse record are skipped (w_04:91-92)."""
    best: tuple[int, dict] | None = None
    for path in _HERE.glob("pass_*.json"):
        try:
            pid = int(path.stem.split("_", 1)[1])
        except (IndexError, ValueError):
            continue
        if pid in skip_pass_ids:
            continue
        obj = _read_sidecar_json(path)
        if obj is None:
            continue
        try:
            int(obj["item_count"])
        except (KeyError, TypeError, ValueError):
            _append_watcher_log("pass marker missing item_count; skipped: " + str(path))
            continue
        if best is None or pid > best[0]:
            best = (pid, obj)
    return best


def _pass_state_tallies(conn: sqlite3.Connection, pass_id) -> dict[str, int]:
    """Per-pass terminal-state tallies for the cancel identity (w_04:70-76).
    'rejected' is absent here by construction: a rejected submission's body_json
    carries no pass_id, so rejected_count MUST come from the marker (N2)."""
    rows = conn.execute(
        "SELECT state, COUNT(*) FROM input_requests "
        "WHERE json_extract(body_json, '$.pass_id') = ? GROUP BY state",
        (pass_id,)).fetchall()
    return {str(row[0]): int(row[1]) for row in rows}


def _enumerate_pass_jobs(conn: sqlite3.Connection, pass_id, state: str) -> list[dict]:
    """The S5 enumeration query (w_04:73-74,108-109): json_extract pass_id value
    test + state filter. Resubmit body fields (subzone/project/writer) are read
    from body_json NOW and persisted in the record, so a resume never re-derives
    the cancelled set (w_04:160-161)."""
    rows = conn.execute(
        "SELECT job_id, source_path, zone, body_json FROM input_requests "
        "WHERE json_extract(body_json, '$.pass_id') = ? AND state = ? "
        "ORDER BY created_at ASC", (pass_id, state)).fetchall()
    out: list[dict] = []
    for row in rows:
        try:
            body = json.loads(row[3]) if row[3] else {}
        except ValueError:
            body = {}
        out.append({"job_id": row[0], "source_path": row[1], "zone": row[2],
                    "subzone": body.get("subzone"), "project": body.get("project"),
                    "writer": body.get("writer") or "A"})
    return out


def _rederive_cancelled_jobs(conn: sqlite3.Connection, pass_id, completed_at: float) -> list[dict]:
    """No-record re-fire re-derivation (w_04:124-131) with the S7 rebuild bound
    updated_at >= completed_at (w_04:81; completed_at is float epoch seconds,
    same unit as updated_at).
    # NOTE: the full S7 text was not in the provided split; the bound and the
    # value-test selection are cited from w_04 itself (see OPEN QUESTIONS)."""
    rows = conn.execute(
        "SELECT job_id, source_path, zone, body_json FROM input_requests "
        "WHERE json_extract(body_json, '$.pass_id') = ? AND state = 'cancelled' "
        "AND updated_at >= ? ORDER BY created_at ASC", (pass_id, completed_at)).fetchall()
    out: list[dict] = []
    for row in rows:
        try:
            body = json.loads(row[3]) if row[3] else {}
        except ValueError:
            body = {}
        out.append({"job_id": row[0], "source_path": row[1], "zone": row[2],
                    "subzone": body.get("subzone"), "project": body.get("project"),
                    "writer": body.get("writer") or "A"})
    return out


def _mint_resubmit_pass_id(record: dict, record_path: Path) -> str | None:
    """collapse-<pass_id>-<epoch>, minted ONCE per attempt at the FIRST
    re-submission, stored in the record, shared by steps 4+6 across resumed
    cycles (w_04:138-144). The string namespace is disjoint from Job 1's bare
    int pass_ids, so the enumeration value test can never select these jobs.
    None = record write failed; caller must defer (durability before submit)."""
    existing = record.get("resubmit_pass_id")
    if existing:
        return str(existing)
    rpid = "collapse-%s-%d" % (record["pass_id"], int(time.time()))
    record["resubmit_pass_id"] = rpid
    if not _write_collapse_record(record, record_path):
        record["resubmit_pass_id"] = None
        return None
    return rpid


def _resubmit_item(conn: sqlite3.Connection, entry: dict, resubmit_pass_id: str) -> dict:
    """A cancelled job cannot be retried - transition has NO cancelled->queued
    path (input_pipeline.py:175) - so re-queueing is a NEW submit with a new
    job_id for the same stream_key (w_04:117-119). Dedup makes a second
    submission a no-op (input_pipeline.py:163-165)."""
    from clm_lib import input_pipeline
    body = {"source_type": "file", "path": entry["source_path"], "zone": entry["zone"],
            "subzone": entry.get("subzone"), "project": entry.get("project"),
            "writer": entry.get("writer") or "A", "pass_id": resubmit_pass_id}
    result = input_pipeline.submit(conn, body)
    conn.commit()  # host idiom: submit then commit (_process_contract_file :2731-2732)
    return result


def _collapse_start(conn: sqlite3.Connection, pass_id, marker: dict) -> dict | None:
    """Step 3 (w_04:120-132): record FIRST, then cancel queued-only.

    No-record re-fire: re-derive the cancelled set via the rebuild bound; rows
    found -> rebuild the record and re-enter at step 4 (never re-cancel). ZERO
    rows -> run the normal collapse from step 3 with a fresh record; the S7
    zero-row no-op belongs ONLY to the quarantine path (w_04:129-132, N11)."""
    record_path = _collapse_record_path(pass_id)
    completed_at = float(marker.get("completed_at") or 0.0)
    rederived = _rederive_cancelled_jobs(conn, pass_id, completed_at)
    if rederived:
        record = {"pass_id": pass_id, "created_at": time.time(),
                  "item_count": int(marker["item_count"]),
                  "rejected_count": int(marker.get("rejected_count") or 0),
                  "cancelled": rederived, "newly_cancelled": 0,
                  "rescan_cursor": {}, "rescan_completed": False,
                  "resubmit_pass_id": None}
        if not _write_collapse_record(record, record_path):
            return None
        _append_watcher_log("collapse re-fire: rebuilt record from %d cancelled rows; resuming at step 4" % len(rederived), event="defer")
        return record
    queued = _enumerate_pass_jobs(conn, pass_id, "queued")
    tallies = _pass_state_tallies(conn, pass_id)
    item_count = int(marker["item_count"])
    rejected_count = int(marker.get("rejected_count") or 0)
    # Identity (w_04:70-76): newly-cancelled = item_count - running - done
    # - failed - rejected_count(marker) - already-cancelled. The enumeration
    # selects state='queued' ONLY, so already-cancelled jobs are never re-cancelled.
    expected = (item_count - tallies.get("running", 0) - tallies.get("done", 0)
                - tallies.get("failed", 0) - rejected_count - tallies.get("cancelled", 0))
    record = {"pass_id": pass_id, "created_at": time.time(),
              "item_count": item_count, "rejected_count": rejected_count,
              "cancelled": queued, "newly_cancelled": len(queued),
              "expected_newly_cancelled": expected,
              "rescan_cursor": {}, "rescan_completed": False,
              "resubmit_pass_id": None}
    # Record is durable BEFORE the first transition(..., "cancel") (w_04:122-124).
    if not _write_collapse_record(record, record_path):
        return None
    if len(queued) != expected:
        _append_watcher_log("collapse identity mismatch pass_id=%s enumerated=%d expected=%d tallies=%s"
                            % (pass_id, len(queued), expected, json.dumps(tallies, ensure_ascii=False)))
    from clm_lib import input_pipeline
    for entry in queued:
        try:
            input_pipeline.transition(conn, entry["job_id"], "cancel")
        except ValueError as exc:
            # INPUT_STATE_CONFLICT: raced out of 'queued' between enumerate and
            # cancel (running jobs cannot be cancelled). Leave it; it is not a
            # queued item any more and the tallies/identity log carries the drift.
            _append_watcher_log("collapse cancel conflict job_id=%s: %s" % (entry["job_id"], exc))
    conn.commit()
    return record


def _collapse_rescan(conn: sqlite3.Connection, record: dict, record_path: Path,
                     db_path: Path) -> bool:
    """Step 4 (w_04:132-136): full rescan of the affected zones, RESUME from the
    stored cursor (w_04:176-179). Visited paths append to the on-disk visited
    file AS IT WALKS; covered cancelled items are re-submitted here with the
    attempt's resubmit_pass_id (manifest diff bypassed for cancelled items
    only); non-cancelled files submit NOTHING. Returns rescan_completed.
    # NOTE: the host defines _RESCAN_* globals (:106-108) but no live walk-side
    # consumer exists yet; this walker IS that consumer, built on walk_files
    # (:465) directly - run_folder_slices returns counts, not paths (w_04:167-169)."""
    global _RESCAN_CANCELLED, _RESCAN_VISITED_PATH, _RESCAN_PASS_ID
    pass_id = record["pass_id"]
    visited_path = _collapse_visited_path(pass_id)
    cancelled = {os.path.normcase(e["source_path"]): e for e in record.get("cancelled") or []}
    _RESCAN_CANCELLED = cancelled
    _RESCAN_VISITED_PATH = str(visited_path)
    _RESCAN_PASS_ID = record.get("resubmit_pass_id")
    cursor = record.get("rescan_cursor") or {}
    cur_folder = os.path.normcase(str(cursor.get("folder") or ""))
    cur_last = os.path.normcase(str(cursor.get("last_path") or ""))
    cur_done = bool(cursor.get("folder_done"))
    zones = {e["zone"] for e in cancelled.values()}
    rows = conn.execute(
        "SELECT path, db_path, zone, subzone, recursive, auto_delete_after_hours, added_at, last_scanned_at "
        "FROM watched_folders ORDER BY path ASC").fetchall()
    roots = [row for row in rows if row[2] in zones]
    completed = True
    since_checkpoint = 0
    last_folder = cursor.get("folder")
    last_path = cursor.get("last_path")
    last_done = cur_done
    try:
        with open(visited_path, "a", encoding="utf-8") as visited_fh:
            for row in roots:
                root = str(row[0])
                nroot = os.path.normcase(root)
                if cur_folder and (nroot < cur_folder or (nroot == cur_folder and cur_done)):
                    continue
                if _ACTIVE_LEASE is not None and not _ACTIVE_LEASE.check_lease():
                    raise _LeaseLostError("folder_watcher lease lost during collapse rescan")
                walk_errors: list[str] = []
                for fp, _mtime, _size in walk_files(Path(root), recursive=bool(row[4]),
                                                    scan_errors=walk_errors):
                    # FW v15 §7 (audit D.2): the rescan shares Job 3's _PURGE_T0 and
                    # runs BEFORE the chunk loop, so it must honour the 120s
                    # sub-budget too - not only the 300s outer net.
                    if _step_budget_exhausted() or _purge_stop_reason() is not None:
                        completed = False
                        break
                    nfp = os.path.normcase(fp)
                    if nroot == cur_folder and not cur_done and cur_last and nfp <= cur_last:
                        continue
                    visited_fh.write(fp + "\n")
                    entry = cancelled.get(nfp)
                    if entry is not None:
                        rpid = _mint_resubmit_pass_id(record, record_path)
                        if rpid is None:
                            completed = False
                            break
                        _RESCAN_PASS_ID = rpid
                        _resubmit_item(conn, entry, rpid)
                    last_folder, last_path, last_done = root, fp, False
                    since_checkpoint += 1
                    if since_checkpoint >= RESCAN_CURSOR_CHECKPOINT_FILES:
                        visited_fh.flush()
                        record["rescan_cursor"] = {"folder": last_folder, "last_path": last_path,
                                                   "folder_done": False}
                        if not _write_collapse_record(record, record_path):
                            completed = False
                            break
                        _checkpoint("collapse_rescan", str(last_path or ""))
                        since_checkpoint = 0
                if walk_errors:
                    _append_watcher_log("collapse rescan walk: " + "; ".join(walk_errors[:5]), db_path)
                if not completed:
                    break
                # FW v15 §7 (audit D.2): stop on EITHER check, like the step-5 loop.
                # Outside Job 3 _purge_stop_reason() is None, so Job 1/2/monolith
                # keep the legacy _budget_exhausted() guard untouched.
                if _step_budget_exhausted() or _purge_stop_reason() is not None:
                    completed = False
                    break
                last_folder, last_path, last_done = root, None, True
                record["rescan_cursor"] = {"folder": last_folder, "last_path": last_path,
                                           "folder_done": True}
                if not _write_collapse_record(record, record_path):
                    completed = False
                    break
                visited_fh.flush()
        if completed:
            # rescan_completed set via temp+rename when the rescan finishes
            # (w_04:149-151); it is the operational incompleteness test (SA/n7).
            record["rescan_completed"] = True
            record["rescan_cursor"] = {"folder": last_folder, "last_path": last_path,
                                       "folder_done": True}
            if not _write_collapse_record(record, record_path):
                record["rescan_completed"] = False
                completed = False
        else:
            record["rescan_cursor"] = {"folder": last_folder, "last_path": last_path,
                                       "folder_done": last_done}
            _write_collapse_record(record, record_path)
    finally:
        _RESCAN_CANCELLED = {}
        _RESCAN_VISITED_PATH = None
        _RESCAN_PASS_ID = None
    return completed


def _collapse_reconcile(conn: sqlite3.Connection, record: dict, record_path: Path) -> dict:
    """Steps 5-7 (w_04:136-148), guarded by rescan_completed (w_04:149-153).
    Step 5 streams the visited file (the big set stays ON DISK); step 6
    re-submits uncovered items; step 7 deletes MARKER first, then RECORD, so
    an interruption invites a step-5 RESUME, never a no-record re-fire."""
    pass_id = record["pass_id"]
    if not record.get("rescan_completed"):
        return {"reconcile": "skipped_rescan_incomplete"}
    remaining = {os.path.normcase(e["source_path"]): e for e in record.get("cancelled") or []}
    visited_path = _collapse_visited_path(pass_id)
    try:
        with open(visited_path, encoding="utf-8") as fh:
            for line in fh:
                remaining.pop(os.path.normcase(line.rstrip("\r\n")), None)
    except FileNotFoundError:
        pass
    except OSError as exc:
        _append_watcher_log("visited file unreadable; reconcile deferred: " + err_type_and_tail(exc, 160))
        return {"reconcile": "deferred_visited_read"}
    uncovered = list(remaining.values())
    resubmitted = 0
    duplicates = 0
    for entry in uncovered:
        rpid = _mint_resubmit_pass_id(record, record_path)
        if rpid is None:
            return {"reconcile": "deferred_record_write", "uncovered": len(uncovered)}
        result = _resubmit_item(conn, entry, rpid)
        if result.get("duplicate"):
            duplicates += 1
        else:
            resubmitted += 1
    # Step 7 order is load-bearing: MARKER first, then RECORD (w_04:144-148).
    try:
        os.unlink(_pass_marker_path(pass_id))
    except FileNotFoundError:
        pass
    except OSError as exc:
        _append_watcher_log("collapse marker delete failed; record kept: " + err_type_and_tail(exc, 160))
        return {"reconcile": "deferred_marker_delete"}
    try:
        os.unlink(record_path)
    except FileNotFoundError:
        pass
    except OSError as exc:
        _append_watcher_log("collapse record delete failed; resume next batch: " + err_type_and_tail(exc, 160))
        return {"reconcile": "deferred_record_delete"}
    # NOTE: the plan names marker+record only; the visited file is their
    # auxiliary and is removed after the record (see OPEN QUESTIONS).
    try:
        os.unlink(visited_path)
    except OSError:
        pass
    return {"reconcile": "complete", "uncovered_resubmitted": resubmitted,
            "uncovered_duplicates": duplicates}


def _collapse_phase(conn: sqlite3.Connection, db_path: Path) -> dict:
    """Resume-first, ONE collapse per batch (w_04:153-166). The count step does
    not run in a batch that resumes a collapse; the count always precedes any
    run_job claim (w_04:62-63) because this phase runs before the batch loop."""
    open_records = _list_open_collapse_records()
    if open_records:
        pass_id, record_path, record = open_records[0]  # OLDEST pass_id first
        # Resume uses the EXISTING record - never re-derived (w_04:160-161).
        done = True
        if not record.get("rescan_completed"):
            done = _collapse_rescan(conn, record, record_path, db_path)
        out: dict = {"resumed": pass_id}
        if done:
            out.update(_collapse_reconcile(conn, record, record_path))
        return out
    marker = _newest_completed_marker(set())
    if marker is None:
        return {"counted": None}
    pass_id, marker_obj = marker
    item_count = int(marker_obj["item_count"])
    if item_count <= COLLAPSE_Q_MAX:
        # <=256: delete the marker AFTER counting (w_04:87-89); no record needed.
        try:
            os.unlink(_pass_marker_path(pass_id))
        except FileNotFoundError:
            pass
        except OSError as exc:
            _append_watcher_log("pass marker delete failed: " + err_type_and_tail(exc, 160))
        return {"counted": item_count, "collapsed": False}
    # >256: marker KEPT until step 7 (w_04:89-91).
    record = _collapse_start(conn, pass_id, marker_obj)
    if record is None:
        return {"counted": item_count, "collapse_deferred": True}
    record_path = _collapse_record_path(pass_id)
    done = _collapse_rescan(conn, record, record_path, db_path)
    out = {"counted": item_count, "collapsed": True, "pass_id": pass_id}
    if done:
        out.update(_collapse_reconcile(conn, record, record_path))
    return out


def _reaper_pass(db_path: Path) -> dict:
    """Two phases, TWO separate scans in one pass (w_04:16-23): (a) discover
    expired 'running' claims -> recover_job (-> 'failed'); (b) retry 'failed'
    with attempt<3 IN THE WHERE CLAUSE. OWN connection, writer
    'folder_watcher.reaper' mapped to lock 'folder_watcher', REUSING Job 2's
    lease identity - no separate acquire (same-process acquire returns None,
    runlock.py:602-668; w_04:23-29). busy_timeout=5000 via explicit PRAGMA."""
    from clm_lib import input_pipeline
    from clm_lib.writer_admission import connect_writer
    stats = {"recovered": 0, "retried": 0, "conflicts": 0, "dead_letter": 0, "blocked": False}
    uri = Path(db_path or MAIN_DB).resolve().as_uri() + "?mode=rw"
    lease = _ACTIVE_LEASE
    try:
        rconn = connect_writer(uri, uri=True, timeout=60, writer="folder_watcher.reaper",
                               lock_name=("folder_watcher" if lease is not None else None),
                               lease_identity=(lease.identity if lease is not None else None))
    except (FencingError, _LeaseLostError):
        # W2-R2 N4: identity lost is the FATAL lease signal - propagate, never
        # swallow as a routine defer (the body branch below already documents
        # FencingError as fatal; the connect side must match).
        raise
    except (WriterBusy, WriterDeadline) as exc:
        stats["blocked"] = True
        _append_watcher_log("reaper connect deferred: " + err_type_and_tail(exc, 160), db_path, event="defer")
        return stats
    except Exception as exc:
        # W2-R2 N4: a non-busy connect failure (FileNotFoundError, schema error,
        # ...) is a REAL error, not a routine defer. Keep the fail-safe blocked
        # return (the reaper must not kill the scan) but log it in the error
        # category so the monitor's error counter sees it.
        stats["blocked"] = True
        _append_watcher_log("reaper connect error: " + err_type_and_tail(exc, 160), db_path, event="error")
        return stats
    try:
        rconn.execute("PRAGMA busy_timeout=%d" % REAPER_BUSY_TIMEOUT_MS)
        # Phase (a): discovery. Cutoff = now - RECOVERY_GRACE_SECONDS (300s).
        cutoff = time.time() - REAPER_GRACE_SECONDS
        rows = rconn.execute(
            "SELECT job_id, owner FROM input_requests WHERE state='running' AND updated_at < ?",
            (cutoff,)).fetchall()
        for row in rows:
            try:
                input_pipeline.recover_job(rconn, row[0], row[1] or "")
                stats["recovered"] += 1
            except ValueError:
                # INPUT_RECOVERY_CONFLICT / INPUT_OWNER_REQUIRED: the claim
                # finished or changed owner between scan and fence. Not an error.
                stats["conflicts"] += 1
        # Phase (b): retry. attempt<3 filter lives IN THE WHERE CLAUSE so the
        # query never returns an exhausted job; attempt>=3 IS the dead-letter.
        rows = rconn.execute(
            "SELECT job_id FROM input_requests WHERE state='failed' AND attempt < ? "
            "ORDER BY updated_at ASC LIMIT ?", (REAPER_MAX_ATTEMPTS, REAPER_RETRY_LIMIT)).fetchall()
        for row in rows:
            try:
                input_pipeline.transition(rconn, row[0], "retry")
                stats["retried"] += 1
            except ValueError:
                stats["conflicts"] += 1
        rconn.commit()
        dl_row = rconn.execute(
            "SELECT COUNT(*) FROM input_requests WHERE state='failed' AND attempt >= ?",
            (REAPER_MAX_ATTEMPTS,)).fetchone()
        stats["dead_letter"] = int(dl_row[0]) if dl_row else 0
        if stats["dead_letter"]:
            # Logged + alerted (S10 metric) + manually recoverable via the
            # --resubmit-job CLI flag (w_04:30-37); never silently dropped.
            _append_watcher_log("reaper dead-letter count=%d (attempt>=%d; manual path --resubmit-job)"
                                % (stats["dead_letter"], REAPER_MAX_ATTEMPTS), db_path, event="info")
    except sqlite3.OperationalError as exc:
        # Wedged writer-holder: BEGIN IMMEDIATE blocked past the 5s busy_timeout.
        # Fail fast, log, retry next cycle (w_04:39-43). FencingError is a
        # RuntimeError, NOT caught here - it propagates as the fatal lease signal.
        # W2-R2 N4: only the DESIGNED busy/locked wedge is a routine defer; any
        # other OperationalError (e.g. "no such table" = schema missing) is a REAL
        # error and must land in the error category, not masquerade as a defer.
        stats["blocked"] = True
        try:
            rconn.rollback()
        except sqlite3.Error:
            pass
        _msg = str(exc).lower()
        # W2-R3 L1: a schema error ("no such table"/"no such column") is ALWAYS a
        # real error, even when the missing object's NAME contains busy/locked
        # (e.g. "no such table: busy_queue"). The old substring test matched the
        # name and mislabelled it a routine defer. Check the schema-error prefix
        # FIRST; only then fall back to the busy/locked wedge substring.
        _schema_error = "no such table" in _msg or "no such column" in _msg
        if not _schema_error and ("locked" in _msg or "busy" in _msg):
            _append_watcher_log("reaper blocked (busy_timeout=%dms); retry next cycle: %s"
                                % (REAPER_BUSY_TIMEOUT_MS, err_type_and_tail(exc, 160)), db_path, event="defer")
        else:
            _append_watcher_log("reaper error (not a busy wedge): " + err_type_and_tail(exc, 160),
                                db_path, event="error")
    finally:
        rconn.close()
    return stats


def _ensure_api_module() -> None:
    """Register clm_librarian_api in sys.modules before any routes_write ingest.

    _handle_ingest_path_legacy opens with _bind_api_globals(), which looks the API
    module up in sys.modules (routes_write.py:46-54) and raises
    RuntimeError("active clm_librarian_api module is not loaded") when it is
    absent. The FW process never imports it, so Job 2 claimed a queue row and then
    FAILED every consume (measured 2026-11-22 by tests/test_fw_job_dispatch.py::
    test_processor_job_consumes_the_queue; the live monolith never hit it because
    CLM_INPUT_CONTRACT=0 means it never reaches this call). Same FIX 2026-09-11
    reasoning as clm_lib/retrieval_deadline_worker.py:11-22.

    A PLAIN import, not spec_from_file_location: bin/ is already on sys.path
    (:29-30, FixQ-2623), so the import binds the real file with a real __file__
    -- exactly what _active_api_module() matches on -- and it adds no
    file-location-loader site to the QSAVE static gate. That gate enumerates
    spec_from_file_location / module_from_spec / exec_module, and its ENUMERATION
    is outside FW scope, so production code is what bends here. Precedents for the
    idiom: clm_lib/retrieval_deadline_worker.py:11-22 and
    tests/fixtures/fix277_routes_read.py:3971 ("binds config/functions, does not run
    main()") -- main() sits behind if __name__ == "__main__" (clm_librarian_api.py:
    4298), so no listener is opened.
    Measured cost inside this process (2026-11-22, temp probe fw_import_cost.log):
    0.203 s, 129 new modules, NO heavy module pulled (no torch/transformers/numpy/
    sentence_transformers/onnxruntime/sklearn/scipy), and threading.enumerate() still
    MainThread only -- the sidecar startup threads at :692/:3691/:4282 are all inside
    main() or a request handler, never module scope. Lazy and idempotent, so Job 1
    (producer) and Job 3 (purge) never pay it.
    """
    if "clm_librarian_api" in sys.modules:
        return
    import clm_librarian_api  # noqa: F401  (registers in sys.modules)

def _processor_batch(conn: sqlite3.Connection, db_path: Path) -> dict:
    """Batch-pop LOOP over run_job (w_04:43-46): ONE job per call, bounded by
    PROCESSOR_BATCH_SIZE and the 240s claim deadline set HERE at batch start.
    The deadline is checked BEFORE each claim; an in-flight job always finishes
    (run_job is blocking), then the loop yields."""
    global _BATCH_CLAIM_DEADLINE
    from clm_lib import input_pipeline
    from clm_lib.routes_write import _handle_ingest_path_legacy
    _ensure_api_module()  # every consume in this batch binds API globals
    _BATCH_CLAIM_DEADLINE = time.monotonic() + PROCESSOR_BATCH_CLAIM_SECONDS
    counts = {"claimed": 0, "done": 0, "failed": 0, "other": 0}
    rows = conn.execute(
        "SELECT job_id FROM input_requests WHERE state='queued' ORDER BY created_at ASC LIMIT ?",
        (PROCESSOR_BATCH_SIZE,)).fetchall()

    def consume(payload: dict) -> dict:
        # Same consume contract as _process_contract_file (:2740-2745): the
        # normalized payload already carries captured content; vision ingest +
        # raw_turns insert happen inside _handle_ingest_path_legacy.
        snapshot = {"ok": True, "content": payload["content"],
                    "source_path": payload["source_path"],
                    "symbol_chunks": payload.get("symbol_chunks")}
        return _handle_ingest_path_legacy(payload, _validated_file=snapshot,
                                          _job_conn=conn, _db_target=db_path)

    for row in rows:
        if _batch_claim_deadline_exceeded() or _budget_exhausted():
            break
        if _ACTIVE_LEASE is not None and not _ACTIVE_LEASE.check_lease():
            raise _LeaseLostError("folder_watcher lease lost between processor claims")
        result = input_pipeline.run_job(conn, row[0], consume)
        counts["claimed"] += 1
        state = result.get("state")
        if state == "done":
            counts["done"] += 1
        elif state == "failed":
            counts["failed"] += 1
            _append_watcher_log("processor job failed job_id=%s error=%s"
                                % (row[0], str(result.get("error") or "")), db_path)
        else:
            # Claim lost to another owner / superseded / already terminal:
            # run_job returned the current status without consuming.
            counts["other"] += 1
        _checkpoint("processor_batch", str(result.get("source_path") or ""))
    return counts


def run_processor(conn: sqlite3.Connection, db_path: Path) -> dict:
    """Job 2 entry point (--job processor). Caller acquires the lease, opens the
    fenced writer connection and sets _RUN_T0 before calling; FencingError /
    _LeaseLostError propagate to the caller's fatal-exit handler (host :3558).
    Order per batch: collapse phase (count BEFORE any claim) -> batch-pop ->
    reaper between batches every 2 scans. Yields when the queue is drained and
    no collapse work remains, or when the 300s run budget is exhausted."""
    global _JOB_TAG
    _JOB_TAG = "processor"
    _reset_vision_strikes()  # S9.2 strikes are per processing cycle (host :3511)
    summary: dict = {"batches": 0, "claimed": 0, "done": 0, "failed": 0, "other": 0,
                     "collapse": [], "reaper": []}
    scan = 0
    while not _budget_exhausted():
        if _ACTIVE_LEASE is not None and not _ACTIVE_LEASE.check_lease():
            raise _LeaseLostError("folder_watcher lease lost between processor batches")
        scan += 1
        cphase = _collapse_phase(conn, db_path)
        summary["collapse"].append(cphase)
        batch = _processor_batch(conn, db_path)
        summary["batches"] += 1
        for key in ("claimed", "done", "failed", "other"):
            summary[key] += batch[key]
        active = (cphase.get("resumed") is not None or cphase.get("collapsed")
                  or cphase.get("collapse_deferred"))
        idle = batch["claimed"] == 0 and not active
        # Reaper BETWEEN batches: every 2 scans, plus one final pass on the idle
        # exit so failed jobs still get their retry when the queue drains on an
        # odd scan. The batch connection is idle here (run_job/submit/transition
        # paths all commit); commit defensively so the reaper's BEGIN IMMEDIATE
        # on its OWN connection never waits on this one.
        if scan % REAPER_EVERY_N_SCANS == 0 or idle:
            if conn.in_transaction:
                conn.commit()
            summary["reaper"].append(_reaper_pass(db_path))
        if idle:
            break
    # FW-M10: the wrapper run_processor_job owns the SINGLE last_run.json write
    # (it adds status/failed_items/queue_depth). This inner write was the first
    # of two writes per Job 2 run; removed.
    return summary

# OPEN QUESTIONS
# 1. S7 full text was not in the provided split (only w_04/w_05). The no-record
#    re-fire rebuild query is reconstructed from w_04:81 (updated_at >=
#    completed_at bound) and w_04:124-131 (value-test selection); the exact S7
#    SELECT column list is unknown.
# 2. Who owns the quarantine rename collapse_<id>.json.corrupt-*: unknown from
#    the provided splits. This draft logs unreadable records and leaves them
#    for the S7 rebuild path; it never renames or deletes them.
# 3. walk_files/os.walk does not guarantee sorted order; the plan's "last
#    processed path" cursor (w_04:176-179) assumes a monotonic walk. Implemented
#    literally; any path wrongly skipped by the <= comparison is caught by the
#    step-5/6 coverage check (uncovered -> re-submit, dedup-safe). Whether S4
#    pins a sorted walk: unknown.
# 4. Step-7 visited-file deletion: the plan names MARKER then RECORD only
#    (w_04:144-148). The draft deletes the auxiliary .visited file after the
#    record; explicit S5 sanction for that third deletion: unknown.
# 5. Cursor checkpoint cadence ("as the rescan walks", w_04:161-162) has no
#    pinned frequency; the draft uses every 256 files + folder boundaries.
#    The exact intended cadence: unknown.
# 6. CLI wiring (--job processor dispatch, --resubmit-job flag, w_04:32-35) is
#    NOT in this block; main() currently has no --job argument (host
#    :3304-3312). The caller/main draft must add it and handle FencingError /
#    _LeaseLostError / WriterBusy around run_processor as main does at :3558.
# 7. Dead-letter alerting (S10 metric: alert if >0 for 3 consecutive days) is a
#    monitor concern; this draft only logs the count. The alert wiring: unknown
#    from the provided splits.

def _process_contract_file(conn: sqlite3.Connection, db_path: Path, path: str,
                           zone: str, subzone, project: str) -> dict:
    """Capture first, commit a durable job, then atomically write its receipt.

    FW v15 §4/§5: in inventory mode (_PASS_ID set) the job is stamped with the
    pass_id and left queued for Job 2 — no content is read here. Every submit
    whose return lacks duplicate=True counts toward the pass marker item_count
    (rejected submissions insert a row too); rejected returns also count as
    rejected_count. The dedup early-return inserts no row and is not counted.
    """
    from clm_lib import input_pipeline
    from clm_lib.routes_write import _handle_ingest_path_legacy
    if conn.in_transaction:
        raise RuntimeError("INPUT_COMMIT_QUEUED_BEFORE_RUN")
    body = {"source_type": "file", "path": path, "zone": zone, "subzone": subzone,
            "project": project, "writer": "A"}
    if _PASS_ID is not None:
        body["pass_id"] = _PASS_ID
    job = input_pipeline.submit(conn, body)
    conn.commit()
    if _PASS_ID is not None and not job.get("duplicate"):
        global _PASS_ITEM_COUNT, _PASS_REJECTED_COUNT
        _PASS_ITEM_COUNT += 1
        if job.get("state") == "rejected":
            _PASS_REJECTED_COUNT += 1
    if job["state"] != "queued" or _PASS_ID is not None:
        return job
    _ensure_api_module()  # routes_write._bind_api_globals needs it in sys.modules
    def consume(payload):
        snapshot = {"ok": True, "content": payload["content"],
                    "source_path": payload["source_path"],
                    "symbol_chunks": payload.get("symbol_chunks")}
        return _handle_ingest_path_legacy(payload, _validated_file=snapshot,
                                         _job_conn=conn, _db_target=db_path)
    return input_pipeline.run_job(conn, job["job_id"], consume)
    return input_pipeline.run_job(conn, job["job_id"], consume)


def _defer_folder_on_writer_busy(stats, folder_db, cursor, dry_run,
                                 deferred_busy_paths, ordered_paths, durable_paths,
                                 path, db_path, exc) -> None:
    """FW-H1 / R2-F1: defer a folder when a commit/flush-point admission busy
    escapes the per-file handler (rotation progress, cursor save, removal/TTL,
    final commit).

    Same semantics as the dispatch defer in watcher_scan.run_folder_slices: roll
    back the uncommitted batch, keep every NOT-YET-DURABLE file pending for the
    next cycle, mark the folder deferred (processing incomplete -> PARTIAL, never
    a false "complete"). folder_failed / commit_failed stay unset so the run is not
    counted as a failure. Extracted from watch_folder's except clause to keep that
    function under pyright's complexity ceiling (the R3C subroutine pattern).

    R2-F1: pending is computed from durable_paths (files whose work was committed
    at the last successful commit point), NOT from completed. A shared batch
    transaction means a visited-but-uncommitted file is rolled back by the
    rollback below; excluding it from pending (the old completed-based formula)
    lost it -- the next cycle resumed only the remaining files and reported
    complete while the rolled-back file never landed.
    """
    try:
        folder_db.rollback()
    except Exception:
        pass
    stats["processing_complete"] = False
    stats["folder_deferred"] = True
    pending = sorted(set(deferred_busy_paths) | (set(ordered_paths) - set(durable_paths)))
    if pending:
        stats["_remaining_paths"] = sorted(
            set(stats.get("_remaining_paths") or []) | set(pending))
    stats["errors"].append(f"folder deferred (writer busy): {type(exc).__name__}: {exc}")
    _append_watcher_log(f"folder deferred (writer busy) {path}: {type(exc).__name__}: {exc}", db_path, event="defer")
    if not dry_run and cursor is not None and stats.get("_remaining_paths"):
        # Persist the pending files so the next cycle resumes them. A busy gate may
        # still block this save; the in-memory stats already carry the pending list
        # for this run's verdict. If the save itself stays busy the cursor row is
        # unchanged, so the next cycle re-walks the full inventory and rediscover
        # every pending file (the rolled-back files are in pending now, R2-F1).
        try:
            cursor.state["remaining"] = stats["_remaining_paths"]
            cursor.save()
        except (WriterBusy, WriterDeadline):
            pass


def watch_folder(main_conn: sqlite3.Connection, row: tuple, dry_run: bool, main_db_path: Path | None = None,
                 *, slice_deadline: float | None = None, resume_paths: set[str] | None = None,
                 inventory_only: bool = False) -> dict:
    """Process one watched_folders row. Returns stats.

    FW v15 §4: inventory_only=True is Job 1's mode - the manifest diff decides
    which files are submitted, the submit is the whole unit of work, and no
    content decode / vision / text-rotation runs in this pass.
    """
    path, db_path_str, zone, subzone, recursive, ttl, added_at, last_scanned = row
    stats = {"path": path, "zone": zone, "inserted": 0, "deleted": 0, "ttl_purged": 0,
             "code_dump_rejected": 0,
             # FW v15 §4/§5: pass-level submit counters (queued includes rejected
             # rows, matching the marker's item_count definition).
             "queued": 0, "rejected": 0,
             # Fix-AAK 2026-08-23 (Bug 4): so file anh/PDF duoc bo qua nho chu ky
             # nguon khop, va so file lan dau duoc gan chu ky (adopt).
             "vision_skipped_unchanged": 0, "vision_adopted": 0,
             # Read guards: a skip keeps existing rows and is re-evaluated
             # next cycle, so it is never data loss.
             "guard_skipped_empty": 0, "guard_skipped_fresh_mtime": 0,
             "guard_skipped_changed_during_read": 0,
             "guard_skipped_undecodable": 0,
             "inventory_complete": False, "processing_complete": False,
             "errors": []}

    from clm_lib.ingest_paths import IngestPathError, open_directory_contained
    try:
        with open_directory_contained(path):
            pass
    except (OSError, IngestPathError) as exc:
        stats["errors"].append(f"watched folder rejected; kept existing rows: {path}: {exc}")
        return stats

    db_path = Path(db_path_str)
    if not db_path.exists():
        fallback = Path(main_db_path or MAIN_DB)
        # F020: single-DB is the committed design. A row still pointing at a
        # never-created per-folder file routes to the main DB; keep the note
        # loud so stale watched_folders rows get re-registered via /zone/watch.
        stats["errors"].append(
            f"stale db_path {db_path_str}; routing to main db: {fallback} "
            f"(single-DB design; re-run /zone/watch to update this row)")
        db_path = fallback

    try:
        mode = "ro" if dry_run else "rw"
        from clm_lib.writer_admission import connect_writer
        uri = db_path.resolve().as_uri() + "?mode=" + mode
        folder_db = (sqlite3.connect(uri, uri=True, timeout=30) if dry_run else
                     connect_writer(uri, uri=True, timeout=60, writer="folder_watcher.scan",
                                    lock_name=("folder_watcher" if _ACTIVE_LEASE is not None else None),
                                    lease_identity=(_ACTIVE_LEASE.identity if _ACTIVE_LEASE is not None else None)))
        folder_db.execute("PRAGMA busy_timeout=%d" % (30000 if dry_run else 60000))  # F021 standardized
        folder_db.execute("PRAGMA foreign_keys=ON")  # F026
    except Exception as e:
        stats["errors"].append(f"connect error: {e}")
        return stats

    # FW-H1: bind the defer-handler inputs at function scope (before the try) so
    # pyright sees them bound on every except path, even when a busy fires before
    # the inventory/work list is built. Real values are assigned inside the try.
    cursor = None
    deferred_busy_paths: list = []
    ordered_paths: list = []
    completed: set = set()
    durable_paths: set = set()
    try:
        from clm_lib.input_contract import contract_enabled
        contract_on = contract_enabled()
        if inventory_only and not contract_on:
            # FW v15 §4: Job 1 must never read content or ingest directly. With
            # the contract off there is no queue path, so refuse this folder
            # loudly instead of silently falling back to the legacy ingest.
            stats["errors"].append("inventory_only requires CLM_INPUT_CONTRACT=1")
            stats["inventory_complete"] = False
            return stats
        if not dry_run:
            if contract_on:
                from clm_lib.input_pipeline import require_schema
                require_schema(folder_db)
            else:
                ensure_schema(folder_db)
            folder_db.commit()  # schema_versions INSERT must not lock the inventory/vision pass
        else:
            folder_db.execute("PRAGMA query_only=ON")

        # Commit-tree Pha 1, package 2 (Q8 promote window, PLAN:158): the
        # per-root stop flag is the narrowest possible gate -- checked
        # ONCE here, after the folder DB is open and before ANY scan
        # work, so a stopped root skips its whole round (no ingest, no
        # removal-detect, no TTL) while every other root scans as
        # before. Fail-closed on read error (F-2 fix, G3b pkg2): if
        # is_root_stopped raises (any query error other than a missing
        # table, which it maps to False itself), the root is treated
        # as STOPPED for this round and the error is logged, so a
        # broken stop-flag read can never silently reopen the promote
        # window. Skipping one round only defers the next scan.
        _stop_check_error = None
        try:
            from clm_lib.commit_tree import is_root_stopped
            _root_stopped = is_root_stopped(folder_db, path)
        except Exception as exc:
            _root_stopped = True
            _stop_check_error = exc
        if _root_stopped:
            stats["root_stopped"] = True
            if _stop_check_error is not None:
                stats["root_stop_check_error"] = (
                    f"{type(_stop_check_error).__name__}: {_stop_check_error}")
                _append_watcher_log(
                    f"root stop check failed; scan skipped (fail-closed): "
                    f"{path}: {type(_stop_check_error).__name__}: "
                    f"{_stop_check_error}", db_path)
            else:
                _append_watcher_log(f"root stopped; scan skipped: {path}", db_path, event="defer")
            return stats

        project = os.path.basename(path)
        recursive_bool = bool(recursive)

        # Read DB membership only after enumeration completes.
        from clm_lib.watcher_inventory import Inventory
        cursor = None
        inventory_start = time.monotonic()
        if not dry_run and RUN_MAX_SEC > 0:
            policy = (zone, subzone, recursive_bool, VISION_INGEST_ENABLED, MAX_FILE_MB, MAX_PDF_MB,
                      MAX_IMAGE_MB, _dead_run_dirs_enabled(), _skip_qsleep_runtime_enabled(),
                      _skip_self_logs_enabled(), sorted(TEXT_EXT_ALLOWLIST), sorted(SKIP_DIRS), sorted(DEAD_RUN_DIRS))
            cursor = Inventory(folder_db, path, policy, lambda: _budget_exhausted() or
                               (slice_deadline is not None and time.monotonic() >= slice_deadline))
        scan_errors: list[str] = list(cursor.state["errors"]) if cursor else []
        current_files = cursor.state["files"] if cursor else {}
        filtered_files = set(cursor.state["filtered"]) if cursor else set()
        # R2-F2: a cursor created BEFORE the FW-H2 filter (policy key unchanged)
        # resumes current_files straight from cursor.state["files"]; when dirs is
        # empty walk_files never runs, so a heartbeat already enumerated would
        # reach _read_file -> file_errors=1. Apply the same sidecar filter on the
        # resume path: move self-bin sidecars out of the data inventory into
        # filtered (Fix-AAE semantics: still on disk, rows preserved) and drop them
        # from pending. Narrower than bumping the policy key (which would force a
        # full re-walk of every existing cursor).
        if cursor is not None and _skip_self_bin_sidecars_enabled():
            _resumed_sidecars = [fp for fp in current_files if _is_self_bin_sidecar(fp)]
            for fp in _resumed_sidecars:
                del current_files[fp]
                filtered_files.add(fp)
            if _resumed_sidecars:
                cursor.state["filtered"] = sorted(filtered_files)
                if cursor.pending is not None:
                    cursor.pending.difference_update(_resumed_sidecars)
                    cursor.state["remaining"] = sorted(cursor.pending)
        if cursor is None or cursor.state["dirs"]:
            walk_options = {"cursor": cursor} if cursor else {}
            for fp, mtime, size in walk_files(Path(path), recursive=recursive_bool,
                    scan_errors=scan_errors, filtered_out=filtered_files, **walk_options):
                if cursor:
                    cursor.observe(fp, mtime, size)
                else:
                    current_files[fp] = (mtime, size)
        stats.update(filtered_kept=0, filtered_seen=len(filtered_files), inventory_seen=len(current_files),
                     inventory_resumed=bool(cursor and cursor.resumed),
                     inventory_sec=round(time.monotonic() - inventory_start, 3), processing_sec=0.0)
        stats["errors"].extend(scan_errors)
        stats["inventory_complete"] = not scan_errors and not (cursor and cursor.paused)
        if cursor:
            cursor.state["filtered"] = sorted(filtered_files)
            if cursor.pending is not None:
                cursor.state["remaining"] = sorted(cursor.pending)
            cursor.state["errors"] = scan_errors
            if cursor.paused:
                cursor.save()
                message = "inventory budget exhausted; scan incomplete"
                stats.update(budget_exhausted=_budget_exhausted(), slice_exhausted=True, inventory_complete=False)
                stats["errors"].append(message)
                _append_watcher_log(f"{message}: root={path} cursor={cursor.state['after']} seen={len(current_files)}", db_path, event="defer")
                return stats
        if any("inventory budget exhausted" in error for error in scan_errors):
            stats["budget_exhausted"] = True
            return stats
        processing_start = time.monotonic()
        # current DB state for this zone/path only; avoids cross-folder deletes.
        db_state = get_db_file_state(folder_db, zone=zone, root=path, keys_only=True)
        # S2 §4: per-track state for this folder's (zone, subzone) track,
        # bulk-loaded beside db_state and never overwriting it. db_state
        # stays the merged state for outside-scope, removal and TTL key
        # sets; track_state drives the digest decision of this scan.
        track_state = get_track_file_state(folder_db, zone=zone, root=path, subzone=subzone, keys_only=True)
        outside_scan_scope: set[str] = set()
        if not recursive_bool:
            root_path = Path(path).resolve()
            outside_scan_scope = {source for source in db_state
                                  if Path(source).resolve().parent != root_path}
            db_state = {source: digest for source, digest in db_state.items()
                        if source not in outside_scan_scope}
            track_state = {source: digest for source, digest in track_state.items()
                           if source not in outside_scan_scope}
        # F021 fix (2026-07-11): commit in small batches. One implicit write
        # transaction across a full folder scan held the DB write lock for
        # MINUTES on large folders, starving every other writer (capture,
        # distill, API rule-bridge refresh, even API startup DDL).
        #
        # 2026-08-18 (vision root fix, §4a): the batch threshold alone is not
        # enough now that vision is on by default. _read_file() below runs the
        # Qwen-VL describe for images / augmented PDF pages, which takes 40-90s
        # PER PAGE. Any uncommitted INSERT from a prior file keeps the single
        # SQLite writer lock held for the WHOLE of that vision decode, so a
        # graphic PDF could pin the lock for many minutes and starve metadata /
        # capture / API writers (observed as "database is locked"). Fix: commit
        # any pending batch BEFORE each _read_file so no write transaction is
        # ever open while vision runs. Threshold also dropped 50 -> 8 so a burst
        # of cheap text inserts still can't hold the lock across the next slow
        # read. The two together bound lock-hold to a single file's write, ~ms.
        _batch = 0

        def _tick():
            nonlocal _batch
            _batch += 1
            if _batch >= 8 and not dry_run:
                _commit_file_batch(folder_db)
                durable_paths.update(completed)  # R2-F1: batch commit landed
                _batch = 0

        def _flush():
            nonlocal _batch
            if _batch and not dry_run:
                _commit_file_batch(folder_db)
                durable_paths.update(completed)  # R2-F1: flush commit landed
                _batch = 0

        # Compare complete decoded content with all live chunks in deterministic
        # turn order. Reading first guarantees a transient read failure cannot
        # delete the last good copy.
        # Fix-AAK 2026-08-23 (Bug 4): chu ky nguon cua file phai decode qua
        # vision. Doc MOT lan cho ca folder, giong db_state. Chot trang thai flag
        # mot lan luon: env doc lazy nen neu doc lai moi file, mot lan doi env
        # giua chu ky co the lam nua folder skip nua folder khong.
        _sig_on = _source_signature_enabled()
        sig_state = get_source_signatures(folder_db, zone=zone) if _sig_on else {}
        from clm_lib.watcher_scan import (
            TextRotation, record_verified_text, text_signature_enabled, text_signatures, verified_digests,
        )
        _text_on = text_signature_enabled() and not contract_on and not dry_run and not inventory_only
        text_sigs = text_signatures(folder_db, zone) if _text_on else {}
        verified = {}
        rotation = None
        if _text_on:
            try:
                verified = verified_digests(folder_db, zone)
                rotation = TextRotation(folder_db, path, zone, {
                    fp: sig for fp, sig in current_files.items()
                    if os.path.splitext(fp)[1].lower() not in VISION_EXT
                }, continuing=(resume_paths is not None and not (cursor and cursor.invalidated))
                   or bool(cursor and cursor.state["remaining"] is not None))
            except (sqlite3.Error, ValueError, TypeError, KeyError) as exc:
                # This is an acceleration cache, not ingest's source of truth.
                folder_db.rollback()
                _text_on = False
                stats["text_cache_fallback"] = f"{type(exc).__name__}: {exc}"
                _append_watcher_log(f"text cache fallback: {exc}", db_path)
        stats["text_skipped_unchanged"] = 0
        stats["text_quarantined"] = []
        stats["text_verify_slice"] = len(rotation.selected) if rotation else 0
        stats["text_verify_attempted"] = stats["text_verified"] = 0

        def _ensure_track(fp):
            # C3 gate: an early return (or a digest-equal skip) must not
            # swallow this track's membership line for a shared row. The
            # presence check rides on track_state, the bulk load of exactly
            # this track's live zone_index lines for this scan.
            if dry_run or fp in track_state:
                return
            attached = ensure_track_membership(
                folder_db, fp, zone, subzone, utc_now())
            if attached:
                track_state[fp] = db_state.get(fp, "")
                _tick()

        def _visit_file(fp, fp_mtime, fp_size):
            if _ACTIVE_LEASE is not None:
                # FW v15 §3.2 check point: top of _visit_file. A lost lease must
                # stop BEFORE the next unit of work, not after a whole folder.
                if not _ACTIVE_LEASE.check_lease():
                    raise _LeaseLostError("folder_watcher lease lost at file visit: %s" % fp)
                _checkpoint("visit", fp)
            _ext = os.path.splitext(fp)[1].lower()
            if contract_on and not dry_run:
                _flush()
                result = _process_contract_file(folder_db, db_path, fp, zone, subzone, project)
                state = result["state"]
                if state == "done":
                    if not result.get("duplicate"):
                        stats["inserted"] += int((result.get("receipt") or {}).get("inserted") or 0)
                elif state == "running":
                    stats["errors"].append(f"input job owned by another worker: {result['job_id']}")
                elif state in ("queued", "claimed"):
                    # FW v15 §4: under a pass_id the submit IS the whole job - the
                    # row is left for Job 2. Counting it as an error (the old else
                    # branch) made EVERY inventory file a failure, so Job 1 could
                    # never report ok. A duplicate submit inserts no row and is
                    # not counted toward the pass marker either.
                    if not result.get("duplicate"):
                        stats["queued"] += 1
                elif state == "rejected":
                    # A rejected submit still inserts a durable row (it counts in
                    # item_count); it is a per-file outcome, not a scan failure.
                    if not result.get("duplicate"):
                        stats["rejected"] += 1
                        stats["queued"] += 1
                    stats["errors"].append(f"input rejected: {fp}: {result.get('error')}")
                else:
                    stats["errors"].append(f"input {state}: {fp}: {result.get('error')}")
                return
            if _sig_on and _ext in VISION_EXT:
                _sig = sig_state.get(fp)
                if fp in db_state and _source_unchanged(_sig, fp_size, fp_mtime):
                    _ensure_track(fp)
                    stats["vision_skipped_unchanged"] += 1
                    return
                if _sig is None and fp in db_state:
                    _ensure_track(fp)
                    if not dry_run:
                        record_source_signature(
                            folder_db, fp, zone, fp_size, fp_mtime,
                            get_db_file_state(folder_db, zone=zone, source=fp).get(fp),
                        )
                        _tick()
                    stats["vision_adopted"] += 1
                    return
            # Release the writer lock before the (possibly minute-long) vision
            # decode inside _read_file, so no other writer is starved meanwhile.
            _flush()
            # Read guards: never ingest an empty file, a file that is still
            # being written, a file that changed mid-read, or undecodable
            # bytes. A skipped file keeps its existing rows and is
            # re-evaluated next cycle, so a skip is never data loss.
            _skip = _guard_skip_reason(fp, fp_mtime, fp_size)
            if _skip is not None:
                _counter, _detail = _skip
                stats[_counter] += 1
                return
            if _text_on and _ext not in VISION_EXT and fp in db_state:
                signature = text_sigs.get(fp)
                if (signature and signature[2] == verified.get(fp)
                        and _source_unchanged(signature[:2], fp_size, fp_mtime)
                        and fp not in (rotation.selected if rotation else ())):
                    # Containment proof is from the opened handle, never the path string.
                    from clm_lib.ingest_paths import open_contained
                    with open_contained(fp) as source:
                        stat = os.fstat(source.fileno())
                    if not _source_unchanged((stat.st_size, stat.st_mtime), fp_size, fp_mtime):
                        stats["guard_skipped_changed_during_read"] += 1
                        return
                    _ensure_track(fp)
                    stats["text_skipped_unchanged"] += 1
                    return
            _undecodable: list = []
            content = _read_file(fp, on_skip=_undecodable.append, slice_deadline=slice_deadline)
            if _undecodable:
                stats["guard_skipped_undecodable"] += 1
                return
            if content is None:
                raise OSError(f"read error; kept existing rows: {fp}")
            if _file_changed_during_read(fp, fp_mtime, fp_size):
                stats["guard_skipped_changed_during_read"] += 1
                return
            # D1 ingress: count code-dump rejects even when dry_run (visibility).
            reject_reason = _code_dump_filter_reason("A", fp, content)
            if reject_reason is not None:
                stats["code_dump_rejected"] += 1
            from clm_lib.file_snapshot import prepare_file_snapshot
            persisted, _redacted, policy_skip = prepare_file_snapshot(fp, content)
            if policy_skip:
                _report_policy_skip(policy_skip, fp)
                return
            db_digest = (get_track_file_state(folder_db, zone=zone, subzone=subzone, source=fp).get(fp)
                         if fp in track_state else None)
            content_digest = _content_digest(persisted)
            if dry_run:
                return
            # BEGIN keeps RELEASE from committing the savepoint implicitly.
            # Only this file rolls back on a partial multi-chunk insert failure.
            if not folder_db.in_transaction:
                folder_db.execute("BEGIN")
            folder_db.execute("SAVEPOINT watcher_file")
            inserted_before = stats["inserted"]
            try:
                if db_digest is None:
                    if not dry_run:
                        stats["inserted"] += ingest_file(
                            folder_db, fp, zone, subzone, project, content=content
                        )
                        if _sig_on and _ext in VISION_EXT:
                            record_source_signature(folder_db, fp, zone, fp_size,
                                                    fp_mtime, content_digest)
                elif db_digest != content_digest and not dry_run:
                    stats["inserted"] += replace_file_atomic(
                        folder_db, fp, zone, subzone, project, content
                    )
                    if _sig_on and _ext in VISION_EXT:
                        record_source_signature(folder_db, fp, zone, fp_size,
                                                fp_mtime, content_digest)
                elif _sig_on and _ext in VISION_EXT and not dry_run:
                    # Fix-AAK: digest trung (rat hiem voi vision non-deterministic,
                    # nhung co the xay ra voi PDF co lop text that). Van phai ghi
                    # chu ky, neu khong cycle sau lai decode lai tu dau.
                    record_source_signature(folder_db, fp, zone, fp_size,
                                            fp_mtime, content_digest)
                elif db_digest == content_digest and not dry_run:
                    # S2 ruling 4 / C3: a digest-equal skip still owes this
                    # track its membership line on a shared row.
                    _ensure_track(fp)
                if _text_on and _ext not in VISION_EXT:
                    landed = record_verified_text(folder_db, fp, zone, fp_size, fp_mtime, content_digest)
                    if landed and rotation and fp in rotation.selected:
                        stats["text_verified"] += 1
            except Exception:
                stats["inserted"] = inserted_before
                folder_db.execute("ROLLBACK TO SAVEPOINT watcher_file")
                folder_db.execute("RELEASE SAVEPOINT watcher_file")
                raise
            else:
                folder_db.execute("RELEASE SAVEPOINT watcher_file")
            _tick()

        failures = 0
        stats["file_errors"] = 0
        stats["processing_complete"] = True
        # C2 (R3 2026-11-28): files deferred on transient writer busy; merged into
        # _remaining_paths after the loop so the cursor keeps them for next cycle.
        deferred_busy_paths = []
        # FW-H1: bind the work list + completed set BEFORE any commit point so the
        # folder-level WriterBusy defer handler can keep unvisited files pending
        # even when the busy fires at the rotation-progress commit (before the
        # per-file loop). A commit-point busy must defer the folder, not fail it.
        ordered_paths = []
        completed = set()
        # R2-F1: files whose work is DURABLE (committed) at the last successful
        # commit point. completed alone is not enough -- a shared batch transaction
        # means a visited file's INSERT may still be uncommitted when a later
        # commit-point busy rolls the whole batch back. pending = ordered - durable.
        durable_paths: set = set()
        ordered_paths = list(dict.fromkeys(
            [fp for fp in (rotation.selected if rotation else []) if fp in current_files]
            + list(current_files)))
        remaining_paths = resume_paths if cursor is None or not cursor.invalidated else None
        if cursor is not None and cursor.state["remaining"] is not None:
            remaining_paths = set(cursor.state["remaining"] or [])
        if remaining_paths is not None:
            ordered_paths = [fp for fp in ordered_paths if fp in remaining_paths]
        # The scheduler/cursor supplies only unvisited paths from this inventory.
        completed = set(rotation.selected).difference(ordered_paths) if rotation else set()
        if rotation:
            rotation.finish(completed)
            _commit_file_batch(folder_db)  # absent-prefix progress must not span decoding
            durable_paths.update(completed)  # R2-F1: absent-prefix progress committed

        def _visit_with_busy_defer(fp, fp_mtime, fp_size, failures):
            """R3C: pure refactor of the audited R3/R3B per-file handler into a
            nested subroutine (pyright complexity of watch_folder). Semantics
            unchanged: F1 post-sleep re-check, F2 defer_file, streak, pairing.
            Returns (failures, done); done=True means the caller adds fp to
            completed. A busy defer returns done=False without touching it.
            """
            verifying = rotation is not None and fp in rotation.selected
            try:
                _visit_file(fp, fp_mtime, fp_size)
            except _WatcherCommitError:
                stats["commit_failed"] = True
                stats["processing_complete"] = False
                raise
            except (WriterBusy, WriterDeadline) as exc:
                # C2 (R3 2026-11-28): transient admission busy is a DEFER, not a
                # file error (same semantics as folder dispatch in watcher_scan.py).
                # Retry bounded (max 2 retries, 1s apart) while budget remains; else
                # leave the file pending for the next cycle. Never mark it completed
                # on failure, and never count it toward file_errors / the failure
                # streak. A real error still goes through except Exception below.
                busy_attempts = 0
                while True:
                    budget_left = not _budget_exhausted() and (
                        slice_deadline is None or time.monotonic() < slice_deadline)
                    if busy_attempts >= 2 or not budget_left:
                        stats["files_deferred_busy"] = stats.get("files_deferred_busy", 0) + 1
                        _append_watcher_log(
                            f"file deferred (writer busy): {fp}: {type(exc).__name__}", db_path, event="defer")
                        deferred_busy_paths.append(fp)
                        if verifying and rotation is not None:
                            _flush()
                            rotation.defer_file()
                        return failures, False
                    busy_attempts += 1
                    time.sleep(1)
                    # F1 (R3B): the sleep can cross the cutoff; re-check immediately
                    # before the retry so no new file operation starts past deadline.
                    if _budget_exhausted() or (
                            slice_deadline is not None and time.monotonic() >= slice_deadline):
                        continue
                    try:
                        _visit_file(fp, fp_mtime, fp_size)
                    except _WatcherCommitError:
                        stats["commit_failed"] = True
                        stats["processing_complete"] = False
                        raise
                    except (WriterBusy, WriterDeadline) as retry_exc:
                        exc = retry_exc
                        continue
                    except Exception as retry_exc:
                        failures += 1
                        stats["file_errors"] += 1
                        detail = f"file error {fp}: {type(retry_exc).__name__}: {retry_exc}"
                        stats["errors"].append(detail)
                        stats["processing_complete"] = False
                        _append_watcher_log(detail, db_path)
                        if verifying and rotation is not None:
                            _flush()
                            rotation.end_file()
                        return failures, True
                    else:
                        failures = 0
                        if verifying and rotation is not None:
                            _flush()
                            rotation.end_file()
                        return failures, True
            except Exception as exc:
                failures += 1
                stats["file_errors"] += 1
                detail = f"file error {fp}: {type(exc).__name__}: {exc}"
                stats["errors"].append(detail)
                stats["processing_complete"] = False
                _append_watcher_log(detail, db_path)
            else:
                failures = 0
            if verifying and rotation is not None:
                _flush()
                rotation.end_file()
            return failures, True

        for index, fp in enumerate(ordered_paths):
            if index and slice_deadline is not None and time.monotonic() >= slice_deadline:
                stats["slice_exhausted"] = True
                stats["processing_complete"] = False
                stats["_remaining_paths"] = ordered_paths[index:]
                break
            fp_mtime, fp_size = current_files[fp]
            if _budget_exhausted():
                stats["errors"].append(
                    "run budget %ds het sau %ds - con %d file, tiep o cycle sau"
                    % (int(RUN_MAX_SEC), int(time.monotonic() - _RUN_T0),
                       len(current_files) - index))
                stats["budget_exhausted"] = True
                stats["processing_complete"] = False
                stats["_remaining_paths"] = ordered_paths[index:]
                break
            verifying = rotation is not None and fp in rotation.selected
            if rotation and fp in rotation.quarantined:
                stats["text_quarantined"].append(fp)
                stats["file_errors"] += 1
                stats["processing_complete"] = False
                stats["errors"].append(f"repeated interrupted read quarantined: {fp}")
                completed.add(fp)
                continue
            if verifying and rotation is not None:
                _flush()
                rotation.finish(completed)
                rotation.begin_file(fp, (fp_mtime, fp_size))
                durable_paths.update(completed)  # R2-F1: begin_file committed prior batch
                stats["text_verify_attempted"] += 1
            failures, done = _visit_with_busy_defer(fp, fp_mtime, fp_size, failures)
            if done:
                completed.add(fp)
            if failures >= 3:
                stats["errors"].append("stopped folder after 3 consecutive file errors")
                # FW-M7: a systemic abort is NOT a completed inventory. Mark it
                # incomplete so Job 1's pass-marker decision (which reads
                # inventory_complete) suppresses the "complete" marker, the
                # last_scanned_at stamp guard holds, and cursor.finish() does not
                # wipe the continuation. Keep the UNVISITED tail pending so the
                # next cycle resumes it (the 3 failed files keep their existing
                # rows and are re-evaluated by the manifest diff). A single file
                # error and a budget/slice partial do NOT reach this branch, so
                # their stamp-advance behaviour is unchanged.
                stats["processing_complete"] = False
                stats["inventory_complete"] = False
                stats["_remaining_paths"] = ordered_paths[index + 1:]
                break
        # C2 (R3 2026-11-28): a busy-deferred file stays pending for the next
        # cycle. Merge it into _remaining_paths so cursor.save() keeps it; when
        # cursor is None (dry_run) there is no ingest to resume, so skip.
        if deferred_busy_paths and cursor is not None:
            stats["_remaining_paths"] = sorted(
                set(stats.get("_remaining_paths") or []) | set(deferred_busy_paths))
        _flush()
        durable_paths.update(completed)  # R2-F1: post-loop flush landed the batch
        if rotation:
            rotation.finish(completed)
            _commit_file_batch(folder_db)
            durable_paths.update(completed)  # R2-F1: rotation progress commit landed
            stats["text_rotation_offset"] = rotation.state["offset"]
            stats["text_rotation_bytes"] = rotation.written_bytes
        if stats.get("_remaining_paths"):
            _append_watcher_log(f"processing deferred: root={path} pending={len(stats['_remaining_paths'])}", db_path, event="defer")
        # The walk finished, but a later rename/create can invalidate negative evidence
        # under that directory. Retain these sources for both removal and TTL. Actual
        # enumeration errors continue to disable absence-based cleanup for the whole root.
        changed_dirs = cursor.changed_directories() if cursor and not scan_errors else set()
        held_sources = set()
        if changed_dirs:
            changed_keys = {os.path.normcase(p) for p in changed_dirs}
            for source in db_state:
                if any(os.path.normcase(str(p)) in changed_keys for p in Path(os.path.abspath(source)).parents):
                    held_sources.add(source)
            stats["cleanup_deferred_dirs"] = len(changed_dirs)
            stats["cleanup_protected_sources"] = len(held_sources)
        # Detect removals only after a complete inventory. A partial scan keeps
        # every prior row and fails loud for operator follow-up.
        #
        # Fix-AAE 2026-08-23 (Bug #13): "khong co trong current_files" KHONG dong
        # nghia "da bi xoa khoi dia". walk_files() con loai file vi CHINH SACH:
        # qua MAX_FILE_MB / MAX_PDF_MB / MAX_IMAGE_MB, anh khi CLM_VISION_INGEST=0,
        # va *access.log*. Ba nhom nay van nam tren dia. Truoc fix nay chung bi
        # soft_delete_source() gan nhan "folder_watcher: source file removed" -
        # mot nhan SAI SU THAT. Bang chung do duoc: orchestrator.log (8.18 MB >
        # cap 5 MB) ingest 2026-08-21T07:58:28 roi bi soft-delete 11:31:13 du
        # dang duoc ghi lien tuc (mtime 08/23). Nang hon: tat vision mot cycle se
        # xoa TOAN BO anh da ingest, roi bat lai phai vision-describe lai tu dau
        # (~283 s/anh).
        #
        # filtered_files = con tren dia nhung bi policy loai. Giu nguyen row.
        if not scan_errors:
            present = set()
            for key in current_files:
                try:
                    present.add(str(Path(key).resolve()))
                except Exception:
                    present.add(key)
            for fp in list(db_state.keys()):
                try:
                    resolved_fp = str(Path(fp).resolve())
                except Exception:
                    resolved_fp = fp
                if resolved_fp in present or fp in current_files or fp in held_sources or dry_run:
                    continue
                if fp in filtered_files:
                    stats["filtered_kept"] += 1
                    continue
                # FW-REPARSE: rows under a filtered reparse dir (junction/symlink)
                # resolve to the target; when the target is absent they must not be
                # soft-deleted -- the entry is policy-excluded, not removed.
                _nfp = os.path.normcase(str(fp))
                if any(_nfp == _d or _nfp.startswith(_d + os.sep)
                       for _d in (os.path.normcase(p) for p in filtered_files)):
                    stats["filtered_kept"] += 1
                    continue
                stats["deleted"] += soft_delete_source(folder_db, fp, zone, subzone=subzone)
                _tick()

        # TTL cleanup is also absence-driven and must not run on partial scans.
        if ttl and not dry_run and not scan_errors:
            # FW-REPARSE: a filtered reparse DIR excludes its whole subtree from
            # the walk, so rows under it are absent from current_files. Keep them
            # in the TTL keep-set (the entry is policy-excluded, not removed).
            _reparse_dirs = [os.path.normcase(p) for p in filtered_files]
            _ttl_keep = set(current_files) | filtered_files | outside_scan_scope | held_sources
            for _src in db_state:
                _n = os.path.normcase(str(_src))
                if any(_n == _d or _n.startswith(_d + os.sep) for _d in _reparse_dirs):
                    _ttl_keep.add(_src)
            stats["ttl_purged"] = apply_ttl(
                folder_db, zone, path, int(ttl),
                _ttl_keep,
                subzone=subzone,
            )

        # FixQ-2607: sweep derived rows that outlived their raw turn. The per-source
        # cascades only cover the ids they delete themselves, so anything retired by
        # another actor kept feeding retrieval stale knowledge. Runs on every scan and
        # is idempotent, so "watcher saw new data" now also means "stale data is gone".
        # FW v15 §7: Job 3 owns all maintenance purges (own hourly schedule,
        # own lock, own budget). Both legacy call sites removed — the per-folder
        # post-ingest invocation and the main()-pre-scan invocation.

        if not dry_run:
            # Keep the scan and its timestamp on one connection. Updating through
            # main_conn can leave a second write transaction open when this is the
            # single-DB deployment, locking the next watched folder or scan.
            # Criterion 7 (R1 deliberate extension): do not advance last_scanned_at
            # while a writer-busy defer still owes pending work. The C2 per-file
            # busy defer leaves files in _remaining_paths (files_deferred_busy) yet
            # the inventory is complete, so pre-fix the stamp advanced while those
            # files were unprocessed. Guard on the pending list, but EXCLUDE a
            # budget/slice partial: that path keeps advancing the stamp (pinned by
            # test_p5_watcher_progress) and a file-error run keeps it too (pinned by
            # test_ingest_watcher_reliability) -- neither is a writer-busy defer.
            _busy_pending = bool(stats.get("_remaining_paths")) and not (
                stats.get("budget_exhausted") or stats.get("slice_exhausted"))
            if stats["inventory_complete"] and not _busy_pending:
                folder_db.execute(
                    "UPDATE watched_folders SET last_scanned_at=? WHERE path=?",
                    (utc_now(), path),
                )
            folder_db.commit()
            if cursor is not None:
                if stats.get("_remaining_paths"):
                    cursor.state["remaining"] = stats["_remaining_paths"]
                    cursor.save()
                else:
                    cursor.finish()
        stats["processing_sec"] = round(time.monotonic() - processing_start, 3)
    except (FencingError, _LeaseLostError):
        # FW v15 §3.7: fatal lease signals cross every except Exception and
        # reach main, which stops the lease and exits non-zero.
        raise
    except Exception as e:
        if isinstance(e, (WriterBusy, WriterDeadline)):
            # FW-H1: a commit/flush-point busy outside the per-file handler defers
            # the folder (not a failure). Dispatched inside the existing except so
            # watch_folder stays under pyright's complexity ceiling (R3C pattern);
            # the body lives in _defer_folder_on_writer_busy.
            _defer_folder_on_writer_busy(stats, folder_db, cursor, dry_run,
                                         deferred_busy_paths, ordered_paths, durable_paths,
                                         path, db_path, e)
        else:
            folder_db.rollback()
            stats["processing_complete"] = False
            stats["folder_failed"] = True
            if isinstance(e, _WatcherCommitError):
                stats["commit_failed"] = True
            stats["errors"].append(str(e))
            _append_watcher_log(f"folder error {path}: {type(e).__name__}: {e}", db_path)
    finally:
        try:
            folder_db.close()
        except Exception:
            pass
    return stats


def _refresh_tool_surface_doc() -> None:
    """Regenerate ToolA's canonical tool-surface doc from the live API.

    The tool count is runtime-computed in the orchestrator, so it exists nowhere
    as distill-able text; this doc (in the Z2-watched ToolA project) is the only
    way ToolQ learns the CURRENT total. Run the generator with a numpy-free
    interpreter (this watcher's own sys.executable) and a short timeout; any
    failure is swallowed by the caller so it never blocks the folder scan.
    """
    gen = Path(r"D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/8. ToolA/project-orchestrator/docs/gen_tool_surface_doc.py")
    if not gen.is_file():
        return
    subprocess.run(
        [sys.executable, str(gen)],
        capture_output=True, text=True, timeout=30,
        creationflags=(getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0),
    )


# --- FW v15 §7: Job 3 - purge (own hourly schedule, own lock, own budget) ------
# Entry point run_purge_job (--job purge). The §7 KEEP list survives here:
# the 5-step order + per-step exception isolation (run_maintenance_purges),
# the separate folder_watcher_purge lock, the skipped_overlap + return-75
# guard, and the _verify_own_singleton_lock fail-open guard (w_06:174-177).

PURGE_QNIGHT_WAIT_MAX_SEC = 1800.0     # §7: wait at most yield_max_sec, then SKIP
PURGE_QNIGHT_POLL_SEC = 30.0           # implementation choice (plan pins no poll interval)
PURGE_ESCALATION_DEFER_CYCLES = 3      # §7: 3 consecutive qnight deferrals -> escalate
PURGE_ESCALATION_GROWTH_ROWS = 1000    # §7 response rule magnitude floor
PURGE_ESCALATION_CEILING_ROWS = 10000  # §7 absolute-level alert
PURGE_ESCALATION_WINDOW_HOURS = 24.0   # §7 decision deadline; ONE refire per 24h window,
                                       # re-armed from the LAST fire (FW-L5/W2-M6 pattern)
PURGE_ESCALATION_HISTORY_MAX = 24      # implementation choice: bounded history in state file
MARKER_RETENTION_SEC = 7 * 86400.0     # §5 (w_04:92-97): Job 1 end-of-pass marker cleanup


def _purge_state_path() -> Path:
    # Implementation choice: the plan names NO state/history file. The qnight
    # defer streak, the purge_remaining history and the escalation episode live
    # in one sidecar, temp+rename like the other §3.6/§7 sidecars, and are
    # surfaced into bin\last_run.json per cycle for the monitor.
    return _HERE / "purge_escalation_state.json"


def _read_purge_state() -> dict:
    # FW-M8 (W2-R1): the READ path must be loud too. _read_sidecar_json already
    # logs an unparseable / unreadable file; a file that EXISTS but parses to a
    # non-dict, or is missing/mistyping its known keys, was normalised silently.
    # Corrupt state is abnormal (the streak / history / episode were lost), so it
    # is logged as an error -- while the treat-as-absent fail-safe is KEPT: the
    # purge still runs on defaults and must not die on a corrupt state file.
    # An ABSENT file is the normal first run and stays silent.
    path = _purge_state_path()
    obj = _read_sidecar_json(path)
    if obj is None and path.exists():
        # exists but unreadable/unparseable/non-dict: the sidecar reader already
        # logged unparseable/OSError; a non-dict JSON value lands here silently
        # otherwise, so name it explicitly.
        _append_watcher_log("purge state corrupt (not a JSON object), treated as absent: "
                            + str(path))
    if not isinstance(obj, dict):
        obj = {}
    bad_keys = [k for k, want in (("remaining_history", list),
                                  ("qnight_defer_streak", int),
                                  ("escalation", dict))
                if k in obj and not isinstance(obj[k], want)
                and not (k == "escalation" and obj[k] is None)]
    if bad_keys:
        _append_watcher_log("purge state corrupt field(s) " + ",".join(bad_keys)
                            + ", normalised to defaults: " + str(path))
    # W2-R2 N2: validate DEEP, not just the shell. Nested corrupt values used to
    # crash downstream (history elements that are not dicts -> evaluator .get()
    # AttributeError; escalation first_fired_at non-numeric -> M6 float()
    # ValueError; escalation missing episode -> KeyError). Each bad nested piece
    # is logged loud and normalised to a safe default; the purge still runs.
    if not isinstance(obj.get("remaining_history"), list):
        obj["remaining_history"] = []
    else:
        clean_hist = []
        dropped = 0
        for entry in obj["remaining_history"]:
            if (isinstance(entry, dict)
                    and isinstance(entry.get("at"), (int, float))
                    and not isinstance(entry.get("at"), bool)
                    and (entry.get("remaining") is None
                         or (isinstance(entry.get("remaining"), int)
                             and not isinstance(entry.get("remaining"), bool)))):
                clean_hist.append(entry)
            else:
                dropped += 1
        if dropped:
            _append_watcher_log("purge state corrupt remaining_history: dropped %d non-conforming "
                                "entry/entries, kept %d: %s" % (dropped, len(clean_hist), path))
        obj["remaining_history"] = clean_hist
    if not isinstance(obj.get("qnight_defer_streak"), int) or isinstance(obj.get("qnight_defer_streak"), bool):
        obj["qnight_defer_streak"] = 0
    esc = obj.get("escalation")
    if esc is not None:
        if not isinstance(esc, dict):
            obj["escalation"] = None
        else:
            bad = []
            if not isinstance(esc.get("episode"), str) or not esc.get("episode"):
                bad.append("episode")
            for tk in ("first_fired_at", "last_fired_at"):
                if tk in esc and (not isinstance(esc[tk], (int, float)) or isinstance(esc[tk], bool)):
                    bad.append(tk)
            if "reason" in esc and not isinstance(esc["reason"], str):
                bad.append("reason")
            if "decision" in esc and esc["decision"] is not None and not isinstance(esc["decision"], str):
                bad.append("decision")
            if bad:
                # A corrupt episode cannot drive the compression/refire arithmetic
                # safely; drop it to None so the next trigger mints a fresh one
                # (fail-safe, loud). first_fired_at may be absent on a legacy
                # episode; only a PRESENT non-numeric value is corrupt.
                _append_watcher_log("purge state corrupt escalation field(s) " + ",".join(bad)
                                    + ", episode dropped to defaults: " + str(path))
                obj["escalation"] = None
    return obj


def _write_purge_state(state: dict) -> None:
    global _SIDECAR_WRITE_FAILED, _SIDECAR_WRITE_FAILED_BY_SITE
    path = _purge_state_path()
    try:
        tmp = str(path) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(state, fh, ensure_ascii=False)
        os.replace(tmp, path)
    except OSError as exc:
        _SIDECAR_WRITE_FAILED += 1
        _SIDECAR_WRITE_FAILED_BY_SITE["purge_state"] = _SIDECAR_WRITE_FAILED_BY_SITE.get("purge_state", 0) + 1
        # FW-M8: a state write failure must be LOUD, not a silent counter bump -
        # the streak / history / episode would otherwise be lost without a trace.
        _append_watcher_log("purge state write failed: " + str(path) + ": " + err_type_and_tail(exc, 120))


def _append_remaining_history(state: dict, total, now: float) -> None:
    """FW-M8: record one remaining-count observation, bounded to HISTORY_MAX.

    Called by run_purge_job BEFORE the qnight streak reset on EVERY cycle -
    including a fatal / partial one where the count is unavailable (total None) -
    so a crash mid-purge cannot persist a streak reset with no history. A None
    observation is recorded honestly; the growth rule treats it as NO baseline
    (W2-R2 N3: a failed count is evidence of neither shrink nor growth).
    """
    history = state.setdefault("remaining_history", [])
    history.append({"at": now, "remaining": (int(total) if total is not None else None)})
    if len(history) > PURGE_ESCALATION_HISTORY_MAX:
        del history[:-PURGE_ESCALATION_HISTORY_MAX]


def _purge_remaining_counts(conn: sqlite3.Connection) -> dict:
    """§7/§10: purge backlog for bin\\last_run.json (the monitor reads it).

    Every predicate mirrors its purge step EXACTLY (count only what that step
    would still DELETE), with the saved per-step cursor as the pagination lower
    bound where the step uses one. Step 5 has no cursor key (local last_id),
    so its count is unbound. Rows a step deliberately KEEPS are NOT backlog:
    skipped raw_turns stay as re-ingest tombstones (:1567-1572) and zone/fts
    reconcile keeps the deleted PARENT after the child delete (:2118-2120).
    Fix 25/11 (PURGE_STALL): counting those parents minted a phantom ~10k floor
    (5.6k skipped tombstones + 4.6k fts parents + 0.4k zone parents, all already
    clean) that tripped absolute_ceiling on actionable backlog ~0. Each key now
    counts the rows its own step would still remove, like with like for the §7
    trend rule.
    """
    counts: dict = {}
    errors: list = []
    # FW-M3: the count step ran ~17 queries (167s live) with NO budget check, so a
    # purge could overrun the outer cap and still report ok=True. Bound it by the
    # OUTER purge budget (_purge_budget_exhausted; inert when _PURGE_T0 is None, so
    # the monolith / direct-call tests stay complete). Once exhausted, every later
    # query is skipped and the partial result is flagged count_stopped_early.
    # W2-R1: the pre-query check alone could not cut a RUNNING query (one COUNT
    # measured 51.2s live). Arm a sqlite3 progress_handler for the whole step: it
    # fires every 10 VM opcodes INSIDE a statement and aborts it with
    # OperationalError("interrupted") the moment the outer budget is spent. WHY
    # progress_handler over conn.interrupt(): same-thread, no timer thread, aborts
    # only the current statement and leaves the connection usable for the
    # caller's commit/close (probed); the repo already uses this idiom
    # (dashboard_publisher / graph_deadline / review_ingest). The interval is 10,
    # not the repo's usual 1000: a per-row callback (UDF / small-row scan) runs
    # only tens of opcodes per row, and at 1000 a short-but-slow statement could
    # finish before the handler ever fires (probed: 5 rows x 100s NOT cut at
    # 1000/100, cut at 10). One monotonic comparison per 10 opcodes is negligible
    # against the 51.2s scans this bounds. The abort is caught as a STOP
    # (count_stopped), never as a count error. Disarmed in finally so the handler
    # cannot outlive the step on the shared purge connection.
    count_stopped: str | None = None
    _handler_armed = False
    if _PURGE_T0 is not None and CLM_PURGE_MAX_SEC > 0:
        conn.set_progress_handler(lambda: int(_purge_budget_exhausted()), 10)
        _handler_armed = True

    def _count(key: str, sql: str, params=()) -> None:
        nonlocal count_stopped
        if count_stopped is not None:
            return
        if _purge_budget_exhausted():
            count_stopped = "purge_budget_exhausted"
            return
        try:
            counts[key] = int(conn.execute(sql, params).fetchone()[0])
        except sqlite3.OperationalError as exc:
            if count_stopped is None and "interrupted" in str(exc) and _purge_budget_exhausted():
                # our progress_handler aborted this query at the budget cap
                count_stopped = "purge_budget_exhausted"
                return
            counts[key] = 0
            if "no such table" not in str(exc) and "no such column" not in str(exc):
                errors.append(key + ": " + err_type_and_tail(exc, 120))

    def _count_add(key: str, sql: str, params=()) -> None:
        # Accumulating variant for steps whose reported total spans several
        # tables (hard_purge_skipped_derived = distilled_points + rag_chunks).
        nonlocal count_stopped
        if count_stopped is not None:
            return
        if _purge_budget_exhausted():
            count_stopped = "purge_budget_exhausted"
            return
        try:
            counts[key] = counts.get(key, 0) + int(conn.execute(sql, params).fetchone()[0])
        except sqlite3.OperationalError as exc:
            if count_stopped is None and "interrupted" in str(exc) and _purge_budget_exhausted():
                count_stopped = "purge_budget_exhausted"
                return
            counts.setdefault(key, 0)
            if "no such table" not in str(exc) and "no such column" not in str(exc):
                errors.append(key + ": " + err_type_and_tail(exc, 120))
    out: dict = {}
    try:
        try:
            grace = int(os.environ.get("CLM_HARD_PURGE_MISSING_DAYS", "5"))
        except Exception:
            grace = 5
        _count("hard_purge_dead_changed",
               "SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NOT NULL "
               "AND deleted_reason LIKE '%chunk changed%' AND id > ?",
               (int(_PURGE_CURSOR.get("hard_purge_dead:changed", 0)),))
        _count("hard_purge_dead_grace",
               "SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NOT NULL "
               "AND (deleted_reason IS NULL OR deleted_reason NOT LIKE '%chunk changed%') "
               "AND datetime(deleted_at) < datetime('now', ?) AND id > ?",
               (f"-{grace} days", int(_PURGE_CURSOR.get("hard_purge_dead:grace", 0))))
        # The step KEEPS the skipped raw_turns (content_hash tombstone, :1567-1572)
        # and deletes only derived rows; its own total = rag_chunks + distilled_points
        # (:1653). Count those, paginated in the step's parent-id cursor space.
        _skip_cursor = int(_PURGE_CURSOR.get("hard_purge_skipped_derived", 0))
        _skip_parents = ("SELECT id FROM raw_turns WHERE status='skipped' "
                         "AND deleted_at IS NULL AND id > ?")
        _count_add("hard_purge_skipped_derived",
                   "SELECT COUNT(*) FROM distilled_points WHERE raw_turn_id IN ("
                   + _skip_parents + ")", (_skip_cursor,))
        _count_add("hard_purge_skipped_derived",
                   "SELECT COUNT(*) FROM rag_chunks WHERE raw_turn_id IN ("
                   + _skip_parents + ") OR point_id IN (SELECT id FROM distilled_points "
                   "WHERE raw_turn_id IN (" + _skip_parents + "))",
                   (_skip_cursor, _skip_cursor))
        try:
            orphan_grace = int(os.environ.get("CLM_PURGE_ORPHAN_DERIVED_DAYS", "5"))
        except Exception:
            orphan_grace = 5
        _orphan = (" AND {t}.deleted_at IS NOT NULL"
                   " AND ({t}.deleted_by IS NULL OR {t}.deleted_by <> 'folder_watcher')"
                   " AND datetime({t}.deleted_at) < datetime('now', ?)")
        _count("hard_purge_orphan_chunks",
               "SELECT COUNT(*) FROM rag_chunks ch JOIN raw_turns rt ON rt.id=ch.raw_turn_id "
               "WHERE rt.deleted_at IS NULL" + _orphan.format(t="ch") + " AND ch.id > ?",
               (f"-{orphan_grace} days", int(_PURGE_CURSOR.get("hard_purge_orphan:chunks", 0))))
        _count("hard_purge_orphan_points",
               "SELECT COUNT(*) FROM distilled_points dp JOIN raw_turns rt ON rt.id=dp.raw_turn_id "
               "WHERE rt.deleted_at IS NULL" + _orphan.format(t="dp") + " AND dp.id > ?",
               (f"-{orphan_grace} days", int(_PURGE_CURSOR.get("hard_purge_orphan:points", 0))))
        # F2 (25/11): the semantic safe-delete step processes soft-deleted rows
        # past the orphan grace - STRIP near_duplicate tombstones (BLOB only, the
        # row stays) + DELETE the rest behind a non-live chunk (folder_watcher
        # rows kept for revive_derived). Count exactly that set in the step's own
        # id-cursor space; live vectors and within-grace rows are not backlog.
        _count("hard_purge_semantic_soft_deleted",
               "SELECT COUNT(*) FROM vector_chunks_semantic s "
               "LEFT JOIN rag_chunks ch ON ch.id = s.chunk_id "
               "WHERE s.deleted_at IS NOT NULL "
               "AND datetime(s.deleted_at) < datetime('now', ?) AND s.id > ? "
               "AND ((s.deleted_reason LIKE 'near_duplicate%' AND LENGTH(s.embedding) > 0) "
               "OR (COALESCE(s.deleted_reason, '') NOT LIKE 'near_duplicate%' "
               "AND (s.deleted_by IS NULL OR s.deleted_by <> 'folder_watcher') "
               "AND (ch.id IS NULL OR ch.deleted_at IS NOT NULL)))",
               (f"-{orphan_grace} days",
                int(_PURGE_CURSOR.get("hard_purge_semantic_soft_deleted", 0))))
        for tbl in ("distilled_points", "rag_chunks", "vector_chunks", "vector_chunks_v2",
                    "vector_chunks_semantic"):
            col = "chunk_id" if tbl == "vector_chunks_semantic" else "raw_turn_id"
            parent = "rag_chunks" if tbl == "vector_chunks_semantic" else "raw_turns"
            _count("reconcile_" + tbl,
                   f"SELECT COUNT(*) FROM {tbl} WHERE deleted_at IS NULL "
                   f"AND {col} IN (SELECT id FROM {parent} WHERE deleted_at IS NOT NULL) "
                   "AND id > ?",
                   (int(_PURGE_CURSOR.get("reconcile:" + tbl, 0)),))
        # rag_indexed drift guard (reconcile_orphans' rag_indexed phase) has its OWN
        # cursor key and its OWN predicate - a flagged row on an already-deleted
        # point. Counting only the five derived tables would understate
        # purge_remaining, and the §7 trend rule compares growth against that
        # number over 3 cycles, so the set must be complete. Column absent on older
        # schema -> _count records 0 via the no-such-column path, like the step.
        _count("reconcile_rag_indexed",
               "SELECT COUNT(*) FROM distilled_points WHERE rag_indexed != 0 "
               "AND deleted_at IS NOT NULL "
               "AND raw_turn_id IN (SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL) "
               "AND id > ?",
               (int(_PURGE_CURSOR.get("reconcile:rag_indexed", 0)),))
        # zone/fts reconcile DELETEs the CHILD rows and keeps the deleted parent
        # (:2118-2120), paginating by parent id - count the children that remain,
        # bounded in that same parent-id cursor space (fix 25/11, see docstring).
        for tbl, col, parent in (("zone_index", "raw_turn_id", "raw_turns"),
                                 ("rag_chunks_fts", "rowid", "rag_chunks")):
            _count("reconcile_" + tbl,
                   f"SELECT COUNT(*) FROM {tbl} WHERE {col} IN "
                   f"(SELECT id FROM {parent} WHERE deleted_at IS NOT NULL AND id > ?)",
                   (int(_PURGE_CURSOR.get("reconcile:" + tbl, 0)),))
        if (_dead_run_dirs_enabled() and os.environ.get("CLM_PURGE_DEAD_RUN_DERIVED", "1")
                .strip().lower() not in ("0", "false", "off", "no")):
            # Same segment-match construction as hard_purge_dead_run_derived (:1795-1802).
            _bs = chr(92)
            _norm = ("('" + _bs + "' || replace(lower(rt.source_path), '/', '"
                     + _bs + "') || '" + _bs + "')")
            _seg = " OR ".join("instr(" + _norm + ", ?)>0" for _ in DEAD_RUN_DIRS)
            _pats = [_bs + d.lower() + _bs for d in sorted(DEAD_RUN_DIRS)]
            _count("dead_run_derived",
                   "SELECT COUNT(*) FROM raw_turns rt WHERE rt.source_type='file' "
                   "AND rt.deleted_at IS NULL AND (" + _seg + ")", tuple(_pats))
        else:
            counts["dead_run_derived"] = 0
        out = {"total": sum(int(v) for v in counts.values()), "by_step": counts,
               "count_errors": errors}
        if count_stopped:
            out["count_stopped_early"] = count_stopped
        return out
    finally:
        if _handler_armed:
            conn.set_progress_handler(None, 0)


def _evaluate_purge_escalation(state: dict, remaining_total: int, now: float) -> dict:
    """§7 response rule (FW side): trend + magnitude floor, OR absolute ceiling.

    Trigger: remaining HIGHER than 3 cycles ago by MORE than 1,000 rows (the
    counter does not reset on a shrink), OR remaining above the 10,000-row
    ceiling (a huge STABLE backlog triggers too). The CHANNEL is the monitor's
    alert log (PURGE-BACKLOG-ESCALATION, w_06:142-144) - the FW emits the
    signal + episode id here; the monitor surfaces it to Anh and the
    USER decides (D-3). A recorded decision suppresses re-fire within the 24h
    window; the window RE-ARMS from the last fire (one refire per window, the
    W2-M6 qnight pattern -- FW-L5 unified the old fixed-deadline/every-cycle-log
    asymmetry). A continuing trigger inside the window is silent.

    FW-M8: the remaining_history append moved OUT to _append_remaining_history,
    called by run_purge_job BEFORE the streak reset on every cycle (including a
    fatal one), so the trend survives a crash. This evaluator is now pure
    trigger / decision logic over the history it is handed.
    """
    history = state.setdefault("remaining_history", [])
    triggered = False
    reason = None
    if len(history) >= 4:
        # W2-R2 N3: a None observation (failed/unavailable count) is NOT a valid
        # growth baseline. `int(None or 0)` read it as 0, so a flat 5000 backlog
        # with one failed count 3 cycles back minted a phantom +5000 growth.
        # A failed count is evidence of NEITHER shrink NOR growth (claim M8):
        # only a real numeric baseline 3 cycles back may trigger the trend rule.
        # The absolute_ceiling below is unaffected (it needs no baseline).
        base_obs = history[-4].get("remaining")
        if base_obs is not None:
            base = int(base_obs)
            if remaining_total > base and remaining_total - base > PURGE_ESCALATION_GROWTH_ROWS:
                triggered = True
                reason = "growth_over_3_cycles"
    if remaining_total > PURGE_ESCALATION_CEILING_ROWS:
        triggered = True
        reason = "absolute_ceiling" if reason is None else reason + "+absolute_ceiling"
    esc = state.get("escalation")
    if esc and esc.get("decision") and not triggered:
        return {"escalation": "suppressed_by_decision", "episode": esc.get("episode")}
    if not triggered:
        if esc:
            esc["active"] = False
        return {"escalation": None}
    # FW-L5 (C7 asymmetry, verified from code per A1-5): the backlog evaluator
    # used a FIXED first_fired_at deadline (refire every cycle after the first
    # expiry), logged on EVERY triggered cycle, and DISCARDED a recorded decision
    # when triggered (minting a fresh episode). The qnight-defer branch (W2-M6)
    # already had the conservative pattern: re-arm the 24h window from the LAST
    # fire, honor a decision within the window, log only on first fire or refire.
    # Unify the backlog path to that pattern: a continuing backlog is a continuing
    # condition, not a fresh per-cycle trigger. first_fired_at stays the birth
    # record; last_fired_at drives the deadline. One refire per 24h window.
    first_fire = esc is None
    if esc is None:
        esc = {"episode": "purge-backlog-%d" % int(now), "first_fired_at": now,
               "decision": None}
        state["escalation"] = esc
    deadline = float(esc.get("last_fired_at") or esc.get("first_fired_at") or now) \
        + PURGE_ESCALATION_WINDOW_HOURS * 3600
    esc["deadline_at"] = deadline
    refire = now >= deadline
    if esc.get("decision") and not refire:
        return {"escalation": "suppressed_by_decision", "episode": esc.get("episode")}
    if not (first_fire or refire):
        # Continuing condition inside the 24h window, no decision -> no refire log.
        return {"escalation": None}
    esc["active"] = True
    esc["last_fired_at"] = now
    esc["reason"] = reason
    esc["remaining"] = int(remaining_total)
    _append_watcher_log("PURGE-BACKLOG-ESCALATION episode=%s remaining=%d reason=%s refire=%s"
                        % (esc["episode"], remaining_total, reason, refire), event="info")
    return {"escalation": "fired", "episode": esc["episode"], "reason": reason,
            "refire": refire, "deadline_at": deadline}


def _mirror_purge_cursor_into_collapses() -> int:
    """§7 cursor copy (w_06:60-62): rewrite every OPEN collapse record with the
    current purge_cursor dict, via the record's OWN temp+rename protocol.
    Returns the number of records mirrored."""
    mirrored = 0
    for _pid, path, record in _list_open_collapse_records():
        if record.get("purge_cursor") == _PURGE_CURSOR:
            continue
        record["purge_cursor"] = dict(_PURGE_CURSOR)
        if _write_collapse_record(record, path):
            mirrored += 1
    return mirrored


def _resume_purge_cursor_from_collapses() -> None:
    """§7 read side (w_06:60-62): resume a collapse-interrupted purge from the
    collapse record's purge_cursor field. Cursors only advance within a step's
    id space, so the per-key max of (cursor file, record copy) is the safe seed."""
    for _pid, _path, record in _list_open_collapse_records():
        field = record.get("purge_cursor")
        if not isinstance(field, dict):
            continue
        for key, value in field.items():
            try:
                v = int(value)
            except (TypeError, ValueError):
                continue
            if v > int(_PURGE_CURSOR.get(key, 0)):
                _PURGE_CURSOR[key] = v


def _list_quarantined_collapses() -> list[tuple[int, Path, str]]:
    """(pass_id, record_path, timestamp) for every .corrupt-* quarantine, oldest
    first. One timestamp per quarantine event covers record + visited file."""
    out: list[tuple[int, Path, str]] = []
    for path in _HERE.glob("collapse_*.json.corrupt-*"):
        try:
            stem, ts = path.name.split(".json.corrupt-", 1)
            pid = int(stem.split("_", 1)[1])
        except (IndexError, ValueError):
            continue
        out.append((pid, path, ts))
    out.sort(key=lambda item: item[0])
    return out


def _quarantine_unreadable_collapses(now_ts: str) -> list[dict]:
    """§7 corrupt verdict (w_06:64-66) for LIVE records: present but unparseable
    -> FAIL the purge cycle with an alert + rename to .corrupt-<timestamp>,
    record AND its visited file sharing ONE timestamp (w_06:89-92). Never
    silent treat-as-absent - that would silently drop the §5 reconciliation."""
    alerts: list[dict] = []
    for path in _HERE.glob("collapse_*.json"):
        try:
            pid = int(path.stem.split("_", 1)[1])
        except (IndexError, ValueError):
            continue
        obj = _read_sidecar_json(path)
        # Every record this build writes carries "cancelled" (_collapse_start);
        # a live record without it is malformed, so it gets the same verdict as
        # an unparseable one rather than being resumed as if it were complete.
        if isinstance(obj, dict) and "cancelled" in obj:
            continue
        target = Path(str(path) + ".corrupt-" + now_ts)
        try:
            os.replace(path, target)
        except OSError as exc:
            alerts.append({"alert": "COLLAPSE-QUARANTINE-FAILED", "pass_id": pid,
                           "error": err_type_and_tail(exc, 160)})
            continue
        visited = _collapse_visited_path(pid)
        try:
            os.replace(visited, Path(str(visited) + ".corrupt-" + now_ts))
        except OSError:
            pass  # a crash between step 3 and step 4 leaves no visited file
        _append_watcher_log("COLLAPSE-RECORD-CORRUPT quarantined pass_id=%s -> %s"
                            % (pid, target.name))
        alerts.append({"alert": "COLLAPSE-RECORD-CORRUPT", "pass_id": pid,
                       "quarantined": target.name})
    return alerts


def _rebuild_quarantined_collapse(conn: sqlite3.Connection, pid: int, qpath: Path,
                                  ts: str, db_path: Path) -> dict:
    """§7 S7 rebuild for ONE quarantined record (w_06:67-94).

    pass_id comes from the quarantine FILENAME; the cancelled set is re-derived
    by _rederive_cancelled_jobs with the marker's completed_at bound (float
    epoch seconds, so the comparison is REAL >= REAL - never parse an ISO
    string into it). Marker missing -> FAIL-CLOSED: no auto re-submit, log the
    candidate job_ids (one per --resubmit-job call), alert
    COLLAPSE-REBUILD-UNBOUNDED, quarantine kept. Zero re-derived rows -> no-op:
    quarantine deleted, no collapse re-run. Otherwise a FRESH record + EMPTY
    visited file, then re-enter at step 4 via Job 2's _collapse_rescan (the
    quarantined record's rescan cursor died with the quarantine).
    """
    out: dict = {"pass_id": pid, "quarantine": qpath.name}
    marker = _read_sidecar_json(_pass_marker_path(pid))
    if not isinstance(marker, dict) or marker.get("completed_at") is None:
        # Fail-closed (w_06:70-75): an unbound rebuild would resurrect
        # deliberate operator cancels. Candidates are counted by the SAME
        # SELECT without the bound, named, and left to --resubmit-job.
        rows = conn.execute(
            "SELECT job_id FROM input_requests "
            "WHERE json_extract(body_json, '$.pass_id') = ? AND state = 'cancelled' "
            "ORDER BY created_at ASC", (pid,)).fetchall()
        job_ids = [str(r[0]) for r in rows]
        _append_watcher_log("COLLAPSE-REBUILD-UNBOUNDED pass_id=%s candidates=%d job_ids=%s"
                            % (pid, len(job_ids), json.dumps(job_ids)))
        out.update({"rebuild": "unbounded_fail_closed", "candidate_job_ids": job_ids})
        return out
    completed_at = float(marker["completed_at"])  # unit pin (w_06:75-79)
    cancelled = _rederive_cancelled_jobs(conn, pid, completed_at)
    if not cancelled:
        for victim in (qpath, Path(str(_collapse_visited_path(pid)) + ".corrupt-" + ts)):
            try:
                os.unlink(victim)
            except OSError:
                pass
        out["rebuild"] = "noop_zero_cancelled"
        return out
    record_path = _collapse_record_path(pid)
    if record_path.exists():
        # Job 2 re-fired a live record meanwhile: never clobber it. Drop the
        # quarantine; the live record governs the resume.
        try:
            os.unlink(qpath)
        except OSError:
            pass
        out["rebuild"] = "superseded_by_live_record"
        return out
    record = {"pass_id": pid, "created_at": time.time(),
              "item_count": int(marker.get("item_count") or 0),
              "rejected_count": int(marker.get("rejected_count") or 0),
              "cancelled": cancelled, "newly_cancelled": 0,
              "rescan_cursor": {}, "rescan_completed": False,
              "resubmit_pass_id": None, "purge_cursor": dict(_PURGE_CURSOR)}
    visited = _collapse_visited_path(pid)
    if not _write_collapse_record(record, record_path):
        out["rebuild"] = "deferred_record_write"
        return out
    try:
        with open(visited, "w", encoding="utf-8"):
            pass  # FRESH empty visited file (D-1): the quarantined one is NOT reused
    except OSError as exc:
        out["rebuild"] = "deferred_visited_write"
        out["error"] = err_type_and_tail(exc, 160)
        return out
    # The quarantine is consumed once the fresh record + visited are durable.
    for victim in (qpath, Path(str(visited) + ".corrupt-" + ts)):
        try:
            os.unlink(victim)
        except OSError:
            pass
    # Steps 5-7 run ONLY when the rescan completes (w_04:149-153); a budget-cut
    # rescan leaves the record for Job 2's resume-first scan next cycle.
    done = _collapse_rescan(conn, record, record_path, db_path)
    out["rebuild"] = "rescan_completed" if done else "rescan_incomplete_record_kept"
    if done:
        out.update(_collapse_reconcile(conn, record, record_path))
    return out


def run_purge_job(args) -> int:
    """Job 3 entry point (--job purge): own lease, own fenced writer connection
    (purge_conn), qnight wait-then-skip gate, own budget, the chunked 5-step
    purge, and purge_remaining + escalation into bin\\last_run.json.

    Worst-case wall clock (coordinator decision D2, w_06:125-127): the qnight
    wait is a PRE-purge gate, so _PURGE_T0 starts AFTER it and the run can cost
    PURGE_QNIGHT_WAIT_MAX_SEC + CLM_PURGE_MAX_SEC (2100s at the defaults). The
    step-2 gate (§8) is measured on the purge phase only, after the wait.
    """
    global _JOB_TAG, _ACTIVE_LEASE, _PURGE_T0, purge_deadline
    _JOB_TAG = "purge"
    from clm_lib.runlock import acquire_singleton_lock_with_lease, qnight_phase_running
    from clm_lib.writer_admission import connect_writer
    db_path = Path(args.db)
    try:
        lease = acquire_singleton_lock_with_lease("folder_watcher_purge")
    except OSError as exc:
        # acquire_singleton_lock() fail-opens on OSError; the lease variant raises
        # instead (runlock.py:661-663). Refuse to start.
        print(json.dumps({"ok": False, "error_name": "WATCHER_LOCK_ACQUIRE_FAILED",
                          "job": _JOB_TAG, "error": err_type_and_tail(exc, 160)}, ensure_ascii=False))
        return 1
    if lease is None:
        # KEEP (w_06:175): skipped_overlap + return 75 -> runner reports DEFERRED.
        print(json.dumps({"ok": True, "skipped_overlap": True, "job": _JOB_TAG,
                          "error_name": "WATCHER_OVERLAP_DEFERRED",
                          "info": "another live purge holds folder_watcher_purge; retry next cycle"},
                         ensure_ascii=False))
        return 75
    if not lease.check_lease() or not _verify_own_singleton_lock(lease.lock_path):
        # KEEP (w_06:176): the 2026-08-21 two-concurrent-watchers fail-open guard.
        lease.stop()
        print(json.dumps({"ok": False, "error_name": "WATCHER_LOCK_UNVERIFIED", "job": _JOB_TAG,
                          "error": "purge singleton lock not verifiably held by this process"},
                         ensure_ascii=False))
        return 1
    _ACTIVE_LEASE = lease
    state = _read_purge_state()
    # §7 qnight gate (w_06:118-131): wait at most 1800s, then SKIP the purge for
    # this cycle - never "purge anyway" (the fall-through is removed). A
    # deferral is not a failure: dead rows wait one more hour.
    wait_t0 = time.monotonic()
    phase = qnight_phase_running()
    while phase is not None and (time.monotonic() - wait_t0) < PURGE_QNIGHT_WAIT_MAX_SEC:
        time.sleep(PURGE_QNIGHT_POLL_SEC)
        phase = qnight_phase_running()
    if phase is not None:
        yielded = round(time.monotonic() - wait_t0, 3)
        state["qnight_defer_streak"] = int(state.get("qnight_defer_streak", 0)) + 1
        summary = {"ok": True, "status": "deferred", "job": _JOB_TAG,
                   "purge_deferred_qnight_blocked": True, "blocked_by": phase,
                   "yielded_for_sec": yielded,
                   "qnight_defer_streak": state["qnight_defer_streak"]}
        if state["qnight_defer_streak"] >= PURGE_ESCALATION_DEFER_CYCLES:
            # FW-M6: 3 consecutive deferrals escalate, but with the SAME compression
            # + 24h refire block the backlog evaluator uses. A qnight defer is a
            # CONTINUING condition (not a fresh per-cycle trigger), so the episode
            # is minted once and then only refires after the 24h deadline; a recorded
            # decision suppresses refire within that window. Pre-fix this logged
            # every cycle ignoring the decision (11 events on 01/12, one episode).
            now = time.time()
            reason = "qnight_defer_3_cycles"
            esc = state.get("escalation")
            first_fire = esc is None or esc.get("reason") != reason
            if first_fire:
                esc = {"episode": "purge-qnight-%d" % int(now), "first_fired_at": now,
                       "decision": None, "reason": reason}
                state["escalation"] = esc
            assert esc is not None  # minted above when first_fire; else it already existed
            # W2-R1 (M6 multi-cycle chain probe): the 24h window re-arms from the
            # LAST fire, not from first_fired_at. With a fixed first-fire deadline
            # every cycle after the first expiry refired forever (chain probe:
            # fires [1,1,1,2,3,4]); the claim's "hết hạn -> bắn lại 1 lần" means
            # ONE refire per 24h window. first_fired_at stays as the episode
            # birth record; last_fired_at drives the deadline.
            deadline = float(esc.get("last_fired_at") or esc.get("first_fired_at") or now) \
                + PURGE_ESCALATION_WINDOW_HOURS * 3600
            esc["deadline_at"] = deadline
            refire = now >= deadline
            if esc.get("decision") and not refire:
                # A recorded decision compresses refire until the deadline expires.
                summary["escalation"] = {"episode": esc["episode"], "suppressed_by_decision": True}
            elif first_fire or refire:
                esc["active"] = True
                esc["last_fired_at"] = now
                summary["escalation"] = {"episode": esc["episode"], "reason": reason,
                                         "refire": refire, "deadline_at": deadline}
                _append_watcher_log("PURGE-BACKLOG-ESCALATION episode=%s reason=%s streak=%d refire=%s"
                                    % (esc["episode"], reason, state["qnight_defer_streak"], refire),
                                    event="info")
            # else: continuing condition inside the 24h window, no decision -> no refire log.
        _write_purge_state(state)
        print(json.dumps(summary, ensure_ascii=False))
        _finish_run(summary, db_path)
        lease.stop()
        _ACTIVE_LEASE = None
        return 0
    # FW-M8: the streak reset moved to AFTER the history append at the cycle tail
    # (and the fatal tail), so a crash mid-purge cannot persist a reset with no
    # history. The qnight-defer branch above increments instead of resetting.
    _PURGE_T0 = time.monotonic()  # AFTER the wait (coordinator decision D2)
    purge_deadline = _PURGE_T0 + min(120.0, 0.4 * CLM_PURGE_MAX_SEC)
    _load_purge_cursor()  # corrupt cursor file -> log + treat-as-absent (cursor ONLY)
    _resume_purge_cursor_from_collapses()
    try:
        purge_conn = connect_writer(db_path.resolve().as_uri() + "?mode=rw", uri=True,
                                    timeout=60, writer="folder_watcher.purge",
                                    lock_name="folder_watcher_purge",
                                    lease_identity=lease.identity)
    except (sqlite3.Error, ValueError, OSError) as exc:
        _write_purge_state(state)
        lease.stop()
        _ACTIVE_LEASE = None
        _PURGE_T0 = None
        purge_deadline = None
        print(json.dumps({"ok": False, "error_name": "WATCHER_DB_OPEN_FAILED",
                          "job": _JOB_TAG, "error": err_type_and_tail(exc, 160)}, ensure_ascii=False))
        return 1
    purge_conn.execute("PRAGMA foreign_keys=ON")  # F026: leaf -> root delete order
    purge_conn.execute("PRAGMA busy_timeout=60000")
    purge_conn.execute("PRAGMA synchronous=NORMAL")
    alerts: list[dict] = []
    rebuilds: list[dict] = []
    purge_stats: dict = {}
    # R2-F4: dedicated defer flag, independent of stopped_early (which a prior
    # step may already have set to purge_deadline / chunk_failed).
    writer_busy_deferred = False
    fatal = None
    remaining: dict = {"total": None, "by_step": {}, "count_errors": []}
    # FW-M3: per-phase timing so a long purge can be attributed (S1) - the count
    # step alone measured 167s live with no instrumentation.
    phase_timings: dict = {}
    try:
        _t = time.monotonic()
        alerts.extend(_quarantine_unreadable_collapses(str(int(time.time()))))
        phase_timings["quarantine"] = round(time.monotonic() - _t, 3)
        _t = time.monotonic()
        for pid, qpath, ts in _list_quarantined_collapses():
            rebuilds.append(_rebuild_quarantined_collapse(purge_conn, pid, qpath, ts, db_path))
        phase_timings["rebuild"] = round(time.monotonic() - _t, 3)
        # FW v15 §7 (audit D.2 fix): the rescan above ran on the SAME _PURGE_T0 as
        # the chunk loop, so a rebuild that used up its 120s left purge_deadline in
        # the PAST - chunk 1 then stopped on "purge_deadline" having drained zero
        # rows. The plan bounds the CHUNK LOOP with the sub-budget (§7 :138), not
        # the rebuild, so re-arm the window here. The outer CLM_PURGE_MAX_SEC net
        # still caps the whole Job 3 run, and it clamps this re-arm too, so the
        # purge can never buy time the total budget did not allow.
        _sub_budget = min(120.0, 0.4 * CLM_PURGE_MAX_SEC)
        purge_deadline = min(time.monotonic() + _sub_budget, _PURGE_T0 + CLM_PURGE_MAX_SEC)
        if alerts:
            # §7: an unparseable collapse record FAILS the purge cycle (alert +
            # quarantine). Prior quarantines were still rebuilt above.
            purge_stats = {"errors": ["collapse_record_corrupt: cycle failed per §7"]}
        else:
            _t = time.monotonic()
            purge_stats = run_maintenance_purges(purge_conn)
            phase_timings["purge_loop"] = round(time.monotonic() - _t, 3)
            _t = time.monotonic()
            _mirror_purge_cursor_into_collapses()
            phase_timings["mirror"] = round(time.monotonic() - _t, 3)
        _t = time.monotonic()
        remaining = _purge_remaining_counts(purge_conn)
        phase_timings["remaining_counts"] = round(time.monotonic() - _t, 3)
        _t = time.monotonic()
        purge_conn.commit()
        phase_timings["commit"] = round(time.monotonic() - _t, 3)
    except (FencingError, _LeaseLostError) as exc:
        fatal = exc
    except (WriterBusy, WriterDeadline) as exc:
        # FW-H3 / R2-F4: a transient admission busy on a purge write step is a
        # DEFER, not a failure. The per-step cursors were saved commit-then-save
        # by every chunk that landed, so the unfinished step resumes next cycle.
        # A DEDICATED flag records the defer: setdefault("stopped_early", ...)
        # could not overwrite a prior purge_deadline / chunk_failed, and the
        # summary then fell through to "complete" (R2-F4 failed->complete
        # regression). The summary reports deferred when EITHER this flag is set
        # (a busy at the final commit / remaining-counts, which never reaches a
        # step) OR a step already recorded stopped_early=writer_busy (the step
        # returns normally, so this except never runs for it). stopped_early keeps
        # the first reason for the log; real errors still fail via the errors key.
        try:
            purge_conn.rollback()
        except Exception:
            pass
        writer_busy_deferred = True
        purge_stats.setdefault("stopped_early", "writer_busy")
        _append_watcher_log("purge deferred (writer busy): " + err_type_and_tail(exc, 120), event="defer")
    except Exception as exc:
        purge_stats.setdefault("errors", []).append("purge_job: " + err_type_and_tail(exc, 160))
    finally:
        try:
            purge_conn.close()
        except Exception:
            pass
    if fatal is not None:
        # §3.7: identity lost mid-run. Stop the lease BEFORE exit so the next
        # contender sees a clean release; fail loudly, never silently.
        # FW-M8: record history (remaining unavailable -> None) BEFORE the streak
        # reset so a fatal mid-purge cycle still leaves the trend in the state.
        _append_remaining_history(state, remaining.get("total"), time.time())
        state["qnight_defer_streak"] = 0
        _write_purge_state(state)
        lease.stop()
        _ACTIVE_LEASE = None
        _PURGE_T0 = None
        purge_deadline = None
        summary = {"ok": False, "status": "failed", "job": _JOB_TAG,
                   "error_name": type(fatal).__name__, "error": str(fatal)}
        print(json.dumps(summary, ensure_ascii=False))
        _finish_run(summary, db_path)
        return 1
    now = time.time()
    # FW-M8: record the remaining history BEFORE resetting the qnight streak, and
    # record it even when the count is unavailable (fatal / skipped / partial), so
    # a crash mid-cycle does not lose the trend. The evaluator no longer appends.
    _append_remaining_history(state, remaining.get("total"), now)
    state["qnight_defer_streak"] = 0
    esc_out: dict = {}
    if remaining.get("total") is not None:
        esc_out = _evaluate_purge_escalation(state, int(remaining["total"]), now)
    _write_purge_state(state)
    elapsed = time.monotonic() - _PURGE_T0
    # FW-M3 (W2-R1): a count cut over the outer budget is a PARTIAL cycle, not a
    # complete one -- the cycle did not finish its measured work inside the cap.
    # ok flips with it (§6: no false complete); the exit stays 0 on the wave-1
    # purge_deadline partial semantics (expected budget stop, work resumes next
    # cycle). A writer-busy defer still wins over partial; real errors still fail.
    _count_cut = bool(remaining.get("count_stopped_early"))
    # FW-L1: a real count error (not a missing-table/column schema variant, which
    # _count carves out) means the backlog number is UNKNOWN -> the cycle did not
    # complete its measurement. partial (ok=False), same contract as count_cut;
    # exit stays 0 (wave-1 purge partial semantics). W2-M3 count_cut is unchanged.
    _count_err = bool(remaining.get("count_errors"))
    _deferred = (writer_busy_deferred or
                 purge_stats.get("stopped_early") == "writer_busy")
    _failed = bool(purge_stats.get("errors"))
    summary = {"ok": not (_failed or _count_cut or _count_err),
               "status": ("failed" if _failed else
                          "deferred" if _deferred else
                          "partial" if (_count_cut or _count_err) else
                          "complete"),
               "job": _JOB_TAG,
               "purge_remaining": remaining.get("total"),
               "purge_remaining_by_step": remaining.get("by_step", {}),
               "purge_remaining_count_errors": remaining.get("count_errors", []),
               "purge_remaining_count_stopped_early": remaining.get("count_stopped_early"),
               "purge_budget_sec": CLM_PURGE_MAX_SEC,
               "purge_deadline_sec": round(purge_deadline - _PURGE_T0, 3),
               "purge_elapsed_sec": round(elapsed, 3),
               "purge_phase_timings": phase_timings,
               "stopped_early": purge_stats.get("stopped_early"),
               "purge_stats": purge_stats,
               "collapse_alerts": alerts,
               "collapse_rebuilds": rebuilds,
               "qnight_defer_streak": 0,
               "sidecar_write_failed": _SIDECAR_WRITE_FAILED,
               "sidecar_write_failed_by_site": dict(_SIDECAR_WRITE_FAILED_BY_SITE)}
    summary.update(esc_out)
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    _finish_run(summary, db_path)
    lease.stop()
    _ACTIVE_LEASE = None
    _PURGE_T0 = None
    purge_deadline = None
    # W2-R1: a count-cut partial keeps exit 0 (wave-1 purge_deadline partial
    # semantics: an expected budget stop, not a failure); real errors still exit 1.
    return 1 if summary["status"] == "failed" else 0


def _cleanup_pass_markers() -> dict:
    """§5 (w_04:92-99): Job 1 end-of-pass marker retention, called AFTER the new
    pass marker is written and BEFORE the pass ends. Delete markers whose
    completed_at is more than 7 days old, EXCEPT a marker whose pass_id has an
    in-progress collapse record OR a quarantined collapse (.corrupt-*) - that
    marker is the collapse's step-(7) deletion target and holds the only
    completed_at the §7 rebuild bound needs. Logs the count."""
    protected: set[int] = set()
    for path in _HERE.glob("collapse_*.json"):
        try:
            protected.add(int(path.stem.split("_", 1)[1]))
        except (IndexError, ValueError):
            continue
    for pid, _qpath, _ts in _list_quarantined_collapses():
        protected.add(pid)
    cutoff = time.time() - MARKER_RETENTION_SEC
    removed = 0
    kept = 0
    for path in _HERE.glob("pass_*.json"):
        try:
            pid = int(path.stem.split("_", 1)[1])
        except (IndexError, ValueError):
            continue
        if pid in protected:
            kept += 1
            continue
        obj = _read_sidecar_json(path)
        completed_at = None
        if isinstance(obj, dict):
            try:
                completed_at = float(obj["completed_at"])
            except (KeyError, TypeError, ValueError):
                completed_at = None
        if completed_at is None or completed_at >= cutoff:
            kept += 1
            continue
        try:
            os.unlink(path)
            removed += 1
        except OSError:
            kept += 1
    _append_watcher_log("pass marker retention: removed=%d kept=%d (7-day window)" % (removed, kept), event="info")
    return {"markers_removed": removed, "markers_kept": kept}


def _resubmit_admin(args) -> int:
    """§5 manual retry path (--resubmit-job <job_id>, w_04:30-36): a
    dead-lettered job is NOT lost forever. Read its row and submit a NEW job
    from the SAME body_json minus pass_id (a cancelled job has no
    cancelled->queued transition, so re-queueing means a new submission for the
    same stream_key; submit's dedup makes a second call a no-op).
    INPUT_JOB_NOT_FOUND -> return 1. No lease: this is an operator-invoked
    one-shot admin path, fenced only by writer admission."""
    from clm_lib.writer_admission import connect_writer
    from clm_lib import input_pipeline
    db_path = Path(args.db)
    try:
        conn = connect_writer(db_path.resolve().as_uri() + "?mode=rw", uri=True,
                              timeout=60, writer="folder_watcher.resubmit")
    except (sqlite3.Error, ValueError, OSError) as exc:
        print(json.dumps({"ok": False, "error_name": "WATCHER_DB_OPEN_FAILED",
                          "error": err_type_and_tail(exc, 160)}, ensure_ascii=False))
        return 1
    try:
        row = conn.execute("SELECT body_json FROM input_requests WHERE job_id=?",
                           (args.resubmit_job,)).fetchone()
        if row is None:
            print(json.dumps({"ok": False, "error_name": "INPUT_JOB_NOT_FOUND",
                              "job_id": args.resubmit_job}, ensure_ascii=False))
            return 1
        body = json.loads(row[0]) if row[0] else {}
        body.pop("pass_id", None)  # a fresh submission carries no inventory stamp
        result = input_pipeline.submit(conn, body)
        conn.commit()
        print(json.dumps({"ok": True, "resubmitted_from": args.resubmit_job,
                          "result": result}, ensure_ascii=False))
        return 0
    except (FencingError, _LeaseLostError) as exc:
        print(json.dumps({"ok": False, "error_name": type(exc).__name__,
                          "error": str(exc)}, ensure_ascii=False))
        return 1
    except Exception as exc:
        print(json.dumps({"ok": False, "error_name": type(exc).__name__,
                          "error": err_type_and_tail(exc, 160)}, ensure_ascii=False))
        return 1
    finally:
        try:
            conn.close()
        except Exception:
            pass

def _maybe_test_wedge() -> None:
    """§8/w_07:42-48: the ONLY reader of CLM_TEST_WEDGE_SLEEP_SEC.

    Inert unless --test-wedge was passed on this process's command line: without
    the flag the env var is never read and never acted on, so a stray variable
    left in the machine environment cannot wedge a scheduled run. Task Scheduler
    definitions never pass the flag.
    """
    if not _TEST_WEDGE_ARMED or _TEST_WEDGE_SEC <= 0:
        return
    _append_watcher_log("test-wedge: sleeping %.1fs (lease-takeover drill)" % _TEST_WEDGE_SEC, event="info")
    time.sleep(_TEST_WEDGE_SEC)


def _queue_depth(db_path: Path) -> int | None:
    """§6/§10 queue depth = rows still owed work: state IN ACTIVE_STATES
    (queued + claimed + running). Read-only connection - measuring the queue
    must never take writer admission. None = not measurable (caller treats it
    as 'no backpressure evidence', never as 'full')."""
    from clm_lib.input_contract import ACTIVE_STATES
    try:
        ro = sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
    except (sqlite3.Error, OSError):
        return None
    try:
        marks = ",".join("?" for _ in ACTIVE_STATES)
        row = ro.execute("SELECT COUNT(*) FROM input_requests WHERE state IN (%s)" % marks,
                         tuple(ACTIVE_STATES)).fetchone()
        return int(row[0]) if row else 0
    except sqlite3.Error:
        return None
    finally:
        try:
            ro.close()
        except Exception:
            pass


def _write_pass_marker(marker: dict) -> bool:
    """§5 (w_04:80-83): bin/pass_<pass_id>.json, temp+rename (host idiom
    _write_collapse_record). False = not durable; counted, never fatal."""
    global _SIDECAR_WRITE_FAILED, _SIDECAR_WRITE_FAILED_BY_SITE
    path = _pass_marker_path(marker["pass_id"])
    try:
        tmp = str(path) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(marker, fh, ensure_ascii=False)
        os.replace(tmp, path)
        return True
    except OSError:
        _SIDECAR_WRITE_FAILED += 1
        _SIDECAR_WRITE_FAILED_BY_SITE["pass_marker"] = _SIDECAR_WRITE_FAILED_BY_SITE.get("pass_marker", 0) + 1
        _append_watcher_log("pass marker write failed: " + str(path))
        return False


def _wait_for_queue_space(conn, db_path: Path, lease):
    """§6 (sec_05:128) backpressure wait. Returns (conn, lease, waited, released).

    The producer BLOCKS - it never drops and never sheds. Because Job 2 (the
    only job that can free space) needs the SAME folder_watcher lock, waiting
    while holding it would deadlock: so the lock is RELEASED first, depth is
    polled every QUEUE_POLL_SEC with a _budget_exhausted() check on each poll,
    and the lock is re-acquired through acquire_singleton_lock_with_lease (never
    force-taken-over merely to get space). The re-acquire mints a new epoch, so a
    NEW fenced WriterConnection is opened with the new (pid, epoch) and the old
    one is closed - the old connection's stored identity would fail the §3.7
    commit check. conn/lease are None when the wait ended without a usable
    position (budget gone, or the lock stayed busy); the caller then stops.
    """
    global _ACTIVE_LEASE
    from clm_lib.runlock import acquire_singleton_lock_with_lease
    from clm_lib.writer_admission import connect_writer
    depth = _queue_depth(db_path)
    if depth is None or depth < QUEUE_MAX_ITEMS * QUEUE_HIGH_WATER:
        return conn, lease, 0.0, False
    t0 = time.monotonic()
    _append_watcher_log(
        "Job 1 backpressure: depth=%d >= high-water %d; releasing folder_watcher"
        % (depth, int(QUEUE_MAX_ITEMS * QUEUE_HIGH_WATER)), db_path=db_path, event="info")
    try:
        if conn is not None and conn.in_transaction:
            conn.commit()
    except Exception:
        pass
    try:
        if conn is not None:
            conn.close()
    except Exception:
        pass
    conn = None
    if lease is not None:
        try:
            lease.stop()  # stops the heartbeat thread BEFORE the guarded unlink
        except Exception:
            pass
    lease = None
    _ACTIVE_LEASE = None
    while True:
        if _budget_exhausted():
            return None, None, time.monotonic() - t0, True
        time.sleep(QUEUE_POLL_SEC)
        depth = _queue_depth(db_path)
        if depth is not None and depth <= QUEUE_MAX_ITEMS * QUEUE_LOW_WATER:
            break
        if _budget_exhausted():
            return None, None, time.monotonic() - t0, True
    try:
        lease = acquire_singleton_lock_with_lease("folder_watcher")
    except OSError:
        lease = None
    if lease is None:
        # Honesty (w_05:23): a wedged Job 2 keeps the lock live; Job 1 keeps
        # waiting for the next cycle instead of taking over.
        _append_watcher_log("Job 1 backpressure: space free but folder_watcher still held; deferring",
                            db_path=db_path, event="defer")
        return None, None, time.monotonic() - t0, True
    if not lease.check_lease() or not _verify_own_singleton_lock(lease.lock_path):
        try:
            lease.stop()
        except Exception:
            pass
        return None, None, time.monotonic() - t0, True
    try:
        conn = connect_writer(Path(db_path).resolve().as_uri() + "?mode=rw", uri=True,
                              timeout=60, writer="folder_watcher",
                              lock_name="folder_watcher", lease_identity=lease.identity)
        conn.execute("PRAGMA busy_timeout=60000")
        conn.execute("PRAGMA synchronous=NORMAL")
    except Exception as exc:
        _append_watcher_log("Job 1 backpressure re-open failed: " + err_type_and_tail(exc, 160),
                            db_path=db_path)
        try:
            lease.stop()
        except Exception:
            pass
        return None, None, time.monotonic() - t0, True
    _ACTIVE_LEASE = lease
    _append_watcher_log("Job 1 backpressure: resumed with new lease epoch=%s depth=%s"
                        % (lease.identity[1], depth), db_path=db_path, event="defer")
    return conn, lease, time.monotonic() - t0, True


def run_inventory_job(args) -> int:
    """FW v15 §4 - Job 1 (Inventory), entry point for --job inventory.

    Diff-only producer: the walk computes mtime + size against the manifest and
    submits ONLY the files the diff lets through; SHA-256 is computed inside
    input_pipeline.normalize for those files alone. No vision call, no raw_turns
    insert - under the input contract _visit_file returns at the submit branch
    (host :3695-3705) and _process_contract_file returns before run_job whenever
    _PASS_ID is set (:3446-3447).

    Budgets: 240s walk deadline (plan 100 - the TRUE hold is 240s PLUS one folder
    slice, <=270s, because the slice gate stops only BETWEEN folders) inside the
    300s RUN_MAX_SEC run budget. Shared folder_watcher lease with Job 2, fenced
    writer connection. Exit codes: 0 ok, 1 fatal/misconfigured, 75 lock busy.

    --full-rescan (plan 112) is a RECONCILER, not an inventory pass: it drives the
    SHARED §5 steps 4-7 code (_collapse_phase -> _collapse_rescan/_collapse_reconcile)
    for every OPEN collapse record. That walker already bypasses the manifest
    diff for cancelled items only and submits nothing for non-cancelled files,
    so no second walk implementation is introduced here.
    """
    global _JOB_TAG, _ACTIVE_LEASE, _RUN_T0, _WALK_DEADLINE, _PASS_ID
    global _PASS_ITEM_COUNT, _PASS_REJECTED_COUNT
    from clm_lib.input_contract import contract_enabled
    from clm_lib.runlock import acquire_singleton_lock_with_lease
    from clm_lib.writer_admission import connect_writer, FencingError
    from clm_lib.watcher_scan import run_folder_slices

    db_path = Path(args.db)
    # Job 1 has no legacy fallback: with the contract off, watch_folder would
    # ingest content directly, which §4 forbids. Fail loud instead (§10 reads
    # this task's LastResult).
    if not contract_enabled():
        print(json.dumps({"ok": False, "job": "inventory",
                          "error_name": "WATCHER_INVENTORY_CONTRACT_OFF",
                          "error": "Job 1 requires CLM_INPUT_CONTRACT=1; it has no queue path otherwise"},
                         ensure_ascii=False))
        return 1

    lease = None
    conn = None
    failed = False
    reason = ""
    results: list[dict] = []
    bp_waited = 0.0
    bp_released = False
    _folders_dropped = 0  # FW-L3: folders the walk dropped before dispatch
    marker = None
    marker_stats = {"markers_removed": 0, "markers_kept": 0}
    reconcile: list[dict] = []
    try:
        try:
            lease = acquire_singleton_lock_with_lease("folder_watcher")
        except OSError as exc:
            print(json.dumps({"ok": False, "job": "inventory",
                              "error_name": "WATCHER_LOCK_ACQUIRE_FAILED",
                              "error": err_type_and_tail(exc, 160)}, ensure_ascii=False))
            return 1
        if lease is None:
            print(json.dumps({"ok": True, "skipped_overlap": True, "job": "inventory",
                              "error_name": "WATCHER_OVERLAP_DEFERRED",
                              "info": "another live watcher holds folder_watcher; retry next cycle"},
                             ensure_ascii=False))
            return 75
        if not lease.check_lease() or not _verify_own_singleton_lock(lease.lock_path):
            lease.stop()
            lease = None
            print(json.dumps({"ok": False, "job": "inventory",
                              "error_name": "WATCHER_LOCK_UNVERIFIED",
                              "error": "folder_watcher lock not verifiably held by this process"},
                             ensure_ascii=False))
            return 1
        _ACTIVE_LEASE = lease
        _JOB_TAG = "inventory"
        _POLICY_SKIPS.clear()
        _RUN_T0 = time.monotonic()
        _WALK_DEADLINE = _RUN_T0 + 240.0
        # §5: pass_id keys the marker AND the collapse record, so it must be
        # unique per pass. int(time.time()) alone collides when two passes land
        # in the same second (measured by test_fw_job_dispatch): the second
        # marker would overwrite the first, and a collapse record could be
        # attributed to the wrong pass. Step forward until the id is free.
        _PASS_ID = int(time.time())
        while _pass_marker_path(_PASS_ID).exists() or _collapse_record_path(_PASS_ID).exists():
            _PASS_ID += 1
        _PASS_ITEM_COUNT = 0
        _PASS_REJECTED_COUNT = 0
        try:
            conn = connect_writer(db_path.resolve().as_uri() + "?mode=rw", uri=True,
                                  timeout=60, writer="folder_watcher",
                                  lock_name="folder_watcher", lease_identity=lease.identity)
            conn.execute("PRAGMA busy_timeout=60000")
            conn.execute("PRAGMA synchronous=NORMAL")
        except (FencingError, sqlite3.Error, ValueError, OSError) as exc:
            failed = True
            reason = "connect_writer: %s" % err_type_and_tail(exc, 160)
            conn = None

        rows: list = []  # bound for the failed-connect path (read at the walk gate)
        if conn is not None and args.full_rescan:
            # Reconciler mode: shared collapse code, one record per iteration,
            # bounded by the run budget and the lease check points.
            while not _budget_exhausted():
                if _ACTIVE_LEASE is not None and not _ACTIVE_LEASE.check_lease():
                    raise _LeaseLostError("folder_watcher lease lost during full-rescan")
                _checkpoint("full_rescan", "")
                if not _list_open_collapse_records():
                    break
                out = _collapse_phase(conn, db_path)
                reconcile.append(out)
                conn.commit()
                outcome = out.get("reconcile")
                if isinstance(outcome, str) and outcome.startswith("deferred"):
                    break  # a deferred step resumes next cycle; never spin on it
                if out.get("collapse_deferred"):
                    break
            if not args.dry_run:
                marker_stats = _cleanup_pass_markers()
        elif conn is not None:
            rows = conn.execute(
                "SELECT path, db_path, zone, subzone, recursive, auto_delete_after_hours, added_at, last_scanned_at FROM watched_folders "
                "ORDER BY last_scanned_at ASC NULLS LAST, path ASC"
            ).fetchall()
            if not args.dry_run:
                try:
                    conn.execute("CREATE TABLE IF NOT EXISTS watcher_folder_attempt(path TEXT PRIMARY KEY, attempted TEXT)")
                    attempts = dict(conn.execute("SELECT path,attempted FROM watcher_folder_attempt"))
                    rows.sort(key=lambda row: attempts.get(row[0], ""))
                except Exception as exc:
                    failed = True
                    reason = "folder_attempt_setup: %s" % err_type_and_tail(exc, 160)
                    rows = []

            def remaining():
                # Walk deadline, not the run budget: Job 1's true hold is 240s
                # plus one slice. Deliberately NOT time.monotonic() - _RUN_T0
                # (the p26 clock-owner pin enumerates that expression's owners).
                if _WALK_DEADLINE is None:
                    return float("inf")
                return max(0.0, _WALK_DEADLINE - time.monotonic())

            def process(row, deadline, pending):
                # Invariant: the walk only ever runs with a live fenced
                # connection - between_folders returns False (stopping the walk)
                # whenever _wait_for_queue_space hands back None. Same idiom as
                # clm_lib/writer_admission.py:181.
                assert conn is not None
                if not args.dry_run:
                    try:
                        conn.execute("INSERT INTO watcher_folder_attempt VALUES(?,?) "
                                     "ON CONFLICT(path) DO UPDATE SET attempted=excluded.attempted",
                                     (row[0], utc_now()))
                        conn.commit()
                    except Exception:
                        conn.rollback()
                        raise
                return watch_folder(conn, row, args.dry_run, main_db_path=db_path,
                                    slice_deadline=deadline, resume_paths=pending,
                                    inventory_only=True)

            def between_folders():
                nonlocal conn, lease, bp_waited, bp_released
                if _ACTIVE_LEASE is not None:
                    if not _ACTIVE_LEASE.check_lease():
                        raise _LeaseLostError("folder_watcher lease lost between folders")
                    _checkpoint("between_folders", "")
                _maybe_test_wedge()
                if _walk_deadline_exceeded():
                    return False
                conn, lease, waited, released = _wait_for_queue_space(conn, db_path, lease)
                bp_waited += waited
                bp_released = bp_released or released
                return conn is not None and lease is not None

            if rows and not failed:
                # FW-M14: accumulating wrapper -- a first-slice folder failure
                # survives the slice-2 merge (watcher_scan.py is out of scope).
                results = _run_folder_slices_accumulating(rows, process, remaining, time.monotonic,
                                                          between_folders=between_folders)
                # FW-L3: surface folders the walk dropped before dispatch.
                _folders_dropped = max(0, len(rows) - len(results))
                if _folders_dropped:
                    _append_watcher_log("Job 1 folders dropped before dispatch: %d of %d"
                                        % (_folders_dropped, len(rows)), db_path=db_path, event="defer")
            if conn is not None and not args.dry_run:
                conn.commit()
                try:
                    conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
                except sqlite3.OperationalError:
                    pass
                # §5 marker contract: written only for a COMPLETED pass, BEFORE
                # the 7-day cleanup, and the cleanup runs while the pass is open.
                complete = bool(results) and all(r.get("inventory_complete") for r in results)
                if complete:
                    marker = {"pass_id": _PASS_ID, "item_count": _PASS_ITEM_COUNT,
                              "rejected_count": _PASS_REJECTED_COUNT,
                              "completed_at": time.time()}
                    _write_pass_marker(marker)
                    marker_stats = _cleanup_pass_markers()
    except (FencingError, _LeaseLostError) as exc:
        failed = True
        reason = "%s: %s" % (type(exc).__name__, err_type_and_tail(exc, 160))
        _append_watcher_log("Job 1 FATAL " + reason, db_path=db_path)
        if lease is not None:
            try:
                lease.stop()
            except Exception:
                pass
            lease = None
        # FW-M12: record the failed run in last_run.json (purge fatal is the
        # control). Honest summary: ok=False, status=failed, same error_name /
        # error stdout carries. Exit stays 1 -> the Wave-2 runner says ERROR.
        _fatal_summary = {"ok": False, "status": "failed", "job": "inventory",
                          "error_name": type(exc).__name__,
                          "error": err_type_and_tail(exc, 160)}
        print(json.dumps(_fatal_summary, ensure_ascii=False))
        _finish_run(_fatal_summary, db_path)
        _JOB_TAG = "monolith"  # FW-M10: reset AFTER the sidecar write
        return 1
    except Exception as exc:
        failed = True
        reason = "%s: %s" % (type(exc).__name__, err_type_and_tail(exc, 160))
        _append_watcher_log("Job 1 FAILED " + reason, db_path=db_path)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        if lease is not None:
            try:
                lease.stop()
            except Exception as exc:
                _append_watcher_log("Job 1 lease.stop failed: " + err_type_and_tail(exc, 160),
                                    db_path=db_path)
        _ACTIVE_LEASE = None
        # FW-M10: _JOB_TAG is reset AFTER _finish_run (below), like the purge
        # job -- resetting it here stamped last_run.json with "monolith".
        _WALK_DEADLINE = None
        # FW-M11: snapshot the pass counters BEFORE the reset; the no-marker
        # summary reads the snapshot, not the zeroed globals.
        _pass_items = _PASS_ITEM_COUNT
        _pass_rejected = _PASS_REJECTED_COUNT
        _PASS_ID = None
        _PASS_ITEM_COUNT = 0
        _PASS_REJECTED_COUNT = 0

    walked = sum(int(r.get("inventory_seen") or 0) for r in results)
    errors = sum(len(r.get("errors") or []) for r in results)
    file_errors = sum(int(r.get("file_errors") or 0) for r in results)
    # FW-M14: the SAME condition core the monolith uses (_folder_verdict_truth).
    # File errors flip ok on both paths now, but stay status=partial (the M7
    # abort pin); inventory OR processing incomplete is partial. Job 1 keeps
    # its exit-1-on-not-ok contract.
    folder_failed, _file_errors, partial = _folder_verdict_truth(results)
    _failed = failed or folder_failed
    # FW-L3: a pass that scanned NOTHING is not "complete"; a drop leaves
    # configured folders unaccounted -> partial. Job 1 exits 1 on not-ok (M7 pin).
    if not results and not _failed:
        partial = True
    partial = partial or _folders_dropped > 0
    summary = {
        "ok": not (_failed or partial or _file_errors),
        "status": "failed" if _failed else "partial" if (partial or _file_errors) else "complete",
        "job": "inventory",
        "reason": reason,
        "dry_run": args.dry_run,
        "full_rescan": bool(args.full_rescan),
        "watched_folders": len(results),
        "folders_dropped": _folders_dropped,
        "inventory_seen": walked,
        # FW-M11: read the pass counters BEFORE the finally zeroes them. A
        # no-marker pass (incomplete inventory) still really submitted these.
        "submitted": _pass_items if marker is None else marker["item_count"],
        "rejected": _pass_rejected if marker is None else marker["rejected_count"],
        "pass_id": marker["pass_id"] if marker else None,
        "marker_written": marker is not None,
        "file_errors": file_errors,
        "folder_errors": errors,
        "inventory_sec": round(sum(float(r.get("inventory_sec") or 0) for r in results), 3),
        "queue_depth": _queue_depth(db_path),
        "backpressure_released": bp_released,
        "backpressure_waited_sec": round(bp_waited, 3),
        "reconcile": reconcile,
        "pass_markers_removed": marker_stats.get("markers_removed"),
        "pass_markers_kept": marker_stats.get("markers_kept"),
        "walk_deadline_exceeded": _walk_deadline_exceeded(),
        "budget_exhausted": _budget_exhausted(),
        "sidecar_write_failed": _SIDECAR_WRITE_FAILED,
        "sidecar_write_failed_by_site": dict(_SIDECAR_WRITE_FAILED_BY_SITE),
        "policy_skips": dict(_POLICY_SKIPS),
        "details": results,
    }
    if marker is not None:
        summary["marker"] = marker
    _finish_run(summary, db_path)
    print(json.dumps(summary, ensure_ascii=False))
    _JOB_TAG = "monolith"  # FW-M10: reset AFTER the sidecar write (purge order)
    return 0 if summary["ok"] else 1


def run_processor_job(args) -> int:
    """FW v15 §5 - Job 2 (Processor), entry point for --job processor.

    The 300s RUN_MAX_SEC run budget IS the true hold (plan 102): no slice is
    added, because the batch-pop loop stops between items and the reaper runs
    between batches. Shared folder_watcher lease with Job 1, fenced writer
    connection. run_processor owns the batch/collapse/reaper order and writes
    its own summary; this wrapper owns lease + connection + exit code.
    """
    global _JOB_TAG, _ACTIVE_LEASE, _RUN_T0, _BATCH_CLAIM_DEADLINE
    from clm_lib.runlock import acquire_singleton_lock_with_lease
    from clm_lib.writer_admission import connect_writer, FencingError

    db_path = Path(args.db)
    if args.dry_run:
        # run_processor has no dry-run mode (it claims and runs jobs). Refuse
        # loudly rather than silently writing under a --dry-run flag.
        print(json.dumps({"ok": False, "job": "processor",
                          "error_name": "WATCHER_PROCESSOR_DRY_RUN_UNSUPPORTED",
                          "error": "--job processor does not support --dry-run"}, ensure_ascii=False))
        return 1
    lease = None
    conn = None
    failed = False
    reason = ""
    proc: dict = {}
    try:
        try:
            lease = acquire_singleton_lock_with_lease("folder_watcher")
        except OSError as exc:
            print(json.dumps({"ok": False, "job": "processor",
                              "error_name": "WATCHER_LOCK_ACQUIRE_FAILED",
                              "error": err_type_and_tail(exc, 160)}, ensure_ascii=False))
            return 1
        if lease is None:
            print(json.dumps({"ok": True, "skipped_overlap": True, "job": "processor",
                              "error_name": "WATCHER_OVERLAP_DEFERRED",
                              "info": "another live watcher holds folder_watcher; retry next cycle"},
                             ensure_ascii=False))
            return 75
        if not lease.check_lease() or not _verify_own_singleton_lock(lease.lock_path):
            lease.stop()
            lease = None
            print(json.dumps({"ok": False, "job": "processor",
                              "error_name": "WATCHER_LOCK_UNVERIFIED",
                              "error": "folder_watcher lock not verifiably held by this process"},
                             ensure_ascii=False))
            return 1
        _ACTIVE_LEASE = lease
        _JOB_TAG = "processor"
        _POLICY_SKIPS.clear()
        _RUN_T0 = time.monotonic()
        _BATCH_CLAIM_DEADLINE = None  # set per batch by _processor_batch
        try:
            conn = connect_writer(db_path.resolve().as_uri() + "?mode=rw", uri=True,
                                  timeout=60, writer="folder_watcher",
                                  lock_name="folder_watcher", lease_identity=lease.identity)
            conn.execute("PRAGMA busy_timeout=60000")
            conn.execute("PRAGMA synchronous=NORMAL")
        except (FencingError, sqlite3.Error, ValueError, OSError) as exc:
            failed = True
            reason = "connect_writer: %s" % err_type_and_tail(exc, 160)
            conn = None
        if conn is not None:
            proc = run_processor(conn, db_path)
            if conn.in_transaction:
                conn.commit()
            try:
                conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
            except sqlite3.OperationalError:
                pass
    except (FencingError, _LeaseLostError) as exc:
        failed = True
        reason = "%s: %s" % (type(exc).__name__, err_type_and_tail(exc, 160))
        _append_watcher_log("Job 2 FATAL " + reason, db_path=db_path)
        if lease is not None:
            try:
                lease.stop()
            except Exception:
                pass
            lease = None
        # FW-M12: record the failed run in last_run.json (purge fatal is the
        # control). Honest summary: ok=False, status=failed, same error_name /
        # error stdout carries. Exit stays 1 -> the Wave-2 runner says ERROR.
        _fatal_summary = {"ok": False, "status": "failed", "job": "processor",
                          "error_name": type(exc).__name__,
                          "error": err_type_and_tail(exc, 160)}
        print(json.dumps(_fatal_summary, ensure_ascii=False))
        _finish_run(_fatal_summary, db_path)
        _JOB_TAG = "monolith"  # FW-M10: reset AFTER the sidecar write
        return 1
    except Exception as exc:
        failed = True
        reason = "%s: %s" % (type(exc).__name__, err_type_and_tail(exc, 160))
        _append_watcher_log("Job 2 FAILED " + reason, db_path=db_path)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        if lease is not None:
            try:
                lease.stop()
            except Exception as exc:
                _append_watcher_log("Job 2 lease.stop failed: " + err_type_and_tail(exc, 160),
                                    db_path=db_path)
        _ACTIVE_LEASE = None
        # FW-M10: _JOB_TAG is reset AFTER _finish_run (below), like the purge
        # job -- resetting it here stamped last_run.json with "monolith".
        _BATCH_CLAIM_DEADLINE = None

    # FW-M13: failed_items ARE failures of this run. ok/exit must count them;
    # status gives the runner a classifiable string (Wave-2 taxonomy). A
    # budget/claim cut with work still owed is PARTIAL: ok=False and exit 1,
    # the same not-ok contract Job 1 uses (an unfinished cycle is not a
    # success; the queue resumes next cycle).
    _failed_items = int(proc.get("failed") or 0)
    _cut = bool(_budget_exhausted() or _batch_claim_deadline_exceeded())
    _failed = failed or _failed_items > 0
    _status = ("failed" if _failed else
               "partial" if _cut else
               "complete")
    summary = {
        "ok": not (_failed or _cut),
        "status": _status,
        "job": "processor",
        "reason": reason,
        "batches": proc.get("batches"),
        "claimed": proc.get("claimed"),
        "processed": proc.get("done"),
        "failed_items": proc.get("failed"),
        "other": proc.get("other"),
        "collapse": proc.get("collapse"),
        "reaper": proc.get("reaper"),
        "queue_depth": _queue_depth(db_path),
        "budget_exhausted": _budget_exhausted(),
        "batch_claim_deadline_exceeded": _batch_claim_deadline_exceeded(),
        "sidecar_write_failed": _SIDECAR_WRITE_FAILED,
        "sidecar_write_failed_by_site": dict(_SIDECAR_WRITE_FAILED_BY_SITE),
        "vision_failures": _VISION_FAILURES,
        "policy_skips": dict(_POLICY_SKIPS),
    }
    _finish_run(summary, db_path)
    print(json.dumps(summary, ensure_ascii=False))
    _JOB_TAG = "monolith"  # FW-M10: reset AFTER the sidecar write (purge order)
    return 0 if summary["ok"] else 1


def _ingest_truth(results: list, failed: bool, overrun: float) -> tuple[bool, str, int]:
    """C2 (2026-11-28): ingest truth, tach khoi cleanup-defer.

    cleanup_deferred_dirs la bao ve an toan chong xoa nham (changed-directory
    hold), KHONG phai ingest failure: no khong duoc keo ingest_ok/ingest_status
    xuong. ingest that bai khi: failed (file_errors/folder_failed/commit_failed),
    processing chua xong (processing_complete is False, hoac FW-L9:
    files_deferred_busy > 0 -- file hoan busy giu processing_complete=True theo
    pin C2, nhung van la viec chua xong), hoac overrun.
    Step 2 flip (muse confirmed B2): ok/status top-level = ingest truth nay;
    cleanup-defer chi con la stats (cleanup_deferred_total + details[]).
    """
    incomplete = any(r.get("processing_complete") is False
                     or int(r.get("files_deferred_busy") or 0) > 0 for r in results)
    ingest_ok = not (failed or incomplete or overrun)
    ingest_status = ("failed" if failed else
                     "partial" if (incomplete or overrun) else
                     "complete")
    cleanup_total = sum(int(r.get("cleanup_deferred_dirs") or 0) for r in results)
    return ingest_ok, ingest_status, cleanup_total


def main() -> int:
    parser = argparse.ArgumentParser(description="Folder watcher for Q librarian")
    parser.add_argument("--db", default=str(MAIN_DB))
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--repair-missing-sources", action="store_true",
                        help="audit/repair exact source_type=file rows whose source_path no longer exists")
    parser.add_argument("--repair-limit", type=int, default=1000)
    parser.add_argument("--zone", default="")
    # FW v15 §2 (sec_01:56): --job selects exactly ONE job entry point in the SAME
    # process. Whitelist via choices: an unknown value is a USAGE error (argparse
    # prints usage to stderr and exits 2 = non-zero), so a typo can never fall
    # through to the monolith. Empty (the default) keeps the legacy monolith.
    # Env-var dispatch is FORBIDDEN by the plan - the flag is the only selector.
    parser.add_argument("--job", default="",
                        choices=("", "inventory", "processor", "purge"),
                        help="run one watcher job: inventory | processor | purge "
                             "(empty = legacy monolith)")
    # §4/plan 112: weekly reconciliation mode. Only meaningful with --job
    # inventory; it is a RECONCILER, not an inventory pass.
    parser.add_argument("--full-rescan", action="store_true",
                        help="with --job inventory: reconcile every OPEN collapse record "
                             "(shared §5 steps 4-7 code), bypassing the manifest diff "
                             "for cancelled items only")
    # §5 (w_04:30-36): manual dead-letter retry, operator one-shot, no lease.
    parser.add_argument("--resubmit-job", default="", metavar="JOB_ID",
                        help="re-submit a dead-lettered input_requests job by job_id")
    # §8/w_07:42-48: WITHOUT this flag CLM_TEST_WEDGE_SLEEP_SEC is never read.
    parser.add_argument("--test-wedge", action="store_true",
                        help="allow CLM_TEST_WEDGE_SLEEP_SEC to wedge this run for "
                             "lease-takeover drills; Task Scheduler must never pass this")
    args = parser.parse_args()
    if args.full_rescan and args.job != "inventory":
        parser.error("--full-rescan requires --job inventory")

    # Arm the wedge ONLY because the CLI flag is present (plan 142-148).
    global _TEST_WEDGE_ARMED, _TEST_WEDGE_SEC
    if args.test_wedge:
        _TEST_WEDGE_ARMED = True
        try:
            _TEST_WEDGE_SEC = max(0.0, float(os.environ.get("CLM_TEST_WEDGE_SLEEP_SEC", "0") or 0))
        except (TypeError, ValueError):
            _TEST_WEDGE_SEC = 0.0

    # The manual retry dispatches BEFORE the interactive-hold gate: an explicit
    # operator retry must never be swallowed by a hold.
    if args.resubmit_job:
        return _resubmit_admin(args)

    job = (args.job or "").strip().lower()
    if job == "purge":
        return run_purge_job(args)
    if job == "inventory":
        return run_inventory_job(args)
    if job == "processor":
        return run_processor_job(args)

    global _RUN_T0, _ACTIVE_LEASE
    preamble_start = time.monotonic()
    purge_seconds = 0.0  # §7: the purge left main(); kept at 0 for the summary row
    _folders_dropped = 0  # FW-L3: folders the walk dropped before dispatch
    _POLICY_SKIPS.clear()

    # Fix-7 (2026-08-20) + Fix-7c (2026-08-21) lived on this line: the purge ran
    # inside main(), behind its own "folder_watcher_purge" lock, released early so
    # a long ingest could not starve it (pid 107516 / the Z6 93h ingest; the 23:48
    # and 23:58 runs that printed skipped_overlap after the purge had finished).
    # FW v15 §7 moves the purge out of main() altogether: it is Job 3
    # (--job purge: own hourly schedule, own lock, own budget CLM_PURGE_MAX_SEC),
    # so BOTH Fix-7 purge call sites in main() are removed and the early-release
    # dance goes with them. run_maintenance_purges() WAS restructured here: its
    # dispatcher loop now takes the §7 chunk sub-budget (_purge_stop_reason() vs
    # the legacy _budget_exhausted(), :2726-2734) and steps 1-4 commit per chunk.
    # What did NOT change is its contract (DB-only, five ordered steps, per-step
    # exception isolation) and its independence from the folder scan. It is now
    # driven by Job 3 with the §7 chunk sub-budget + persistent cursor, not main().

    if not args.dry_run:
        # I1: nhuong Ask/query/pre_search. Watcher cycle 10 phut -- thoat sach
        # khi gate active, khong ghi librarian.db trong luc interactive.
        try:
            from clm_lib.interactive_hold import active as _hold_active
            if _hold_active():
                print(json.dumps({"ok": True, "yielded": True,
                                  "blocked_by": "interactive_hold",
                                  "runner": "folder_watcher",
                                  "info": "ask/query/pre_search dang giu gate - nhuong cycle sau"},
                                 ensure_ascii=False))
                return 0
        except Exception as exc:
            print(json.dumps({"ok": False, "yielded": True, "stage": "interactive_gate",
                              "error_name": type(exc).__name__, "error": str(exc)}))
            return 0
    if not args.dry_run:
        # F022 + FW v15 §3: the overlap guard is a heartbeat lease, not a PID
        # file with a 2-hour escape hatch. The lock file format stays
        # "<pid>|<epoch>" (§3.1) - the lease adds NO field to it. What the
        # lease adds is the heartbeat sidecar (§3.6), the daemon-thread
        # renewal (§3.2) that keeps beating while a vision call blocks the
        # main thread, the stale-heartbeat takeover (§3.3) and the
        # (pid, epoch) fencing token checked at every commit (§3.7).
        # §3.5 deletes BOTH yield mechanisms that sat here: the 7200s
        # _yield_expiry_state streak and the qnight-phase yield. The bounded
        # yield was not politeness, it was a coin flip on concurrent writers - with
        # a purge that has run 65+ min the 2h window is reachable in normal
        # operation, so one stuck writer became TWO (incident 2026-08-21: two
        # clm_folder_watcher.py, two :8088 connections). A contender now yields
        # while the heartbeat is fresh, takes over once it is stale > 30s, and never
        # falls through and runs anyway.
        from clm_lib.runlock import acquire_singleton_lock_with_lease
        try:
            _lease = acquire_singleton_lock_with_lease("folder_watcher")
        except OSError as _le:
            # acquire_singleton_lock() fail-opens on OSError: it returns a path
            # WITHOUT creating the lockfile or registering an atexit release. The
            # lease variant raises instead (runlock.py:661-663). Refuse to start.
            print(json.dumps({"ok": False, "error_name": "WATCHER_LOCK_ACQUIRE_FAILED",
                              "runner": "folder_watcher", "job": _JOB_TAG,
                              "error": err_type_and_tail(_le, 160)}, ensure_ascii=False))
            return 1
        if _lease is None:
            # A live holder with a fresh - or unvalidatable - heartbeat: yield.
            # Exit 75 so the runner reports DEFERRED, not failure.
            print(json.dumps({"ok": True, "skipped_overlap": True, "runner": "folder_watcher",
                              "error_name": "WATCHER_OVERLAP_DEFERRED", "job": _JOB_TAG,
                              "info": "another live watcher holds the singleton lock; "
                                      "retry next cycle"}, ensure_ascii=False))
            return 75
        if not _lease.check_lease() or not _verify_own_singleton_lock(_lease.lock_path):
            # check_lease() = our (pid, epoch) still names the lock AND no heartbeat
            # write was recorded as failed. A lease already lost at acquisition must
            # not start work: stop it (guarded unlink) so the next contender sees a
            # clean release, then fail loudly.
            _lease.stop()
            print(json.dumps({"ok": False, "error_name": "WATCHER_LOCK_UNVERIFIED",
                              "runner": "folder_watcher", "job": _JOB_TAG,
                              "error": "singleton lock not verifiably held by this "
                                       "process; refusing to run concurrently"},
                             ensure_ascii=False))
            return 1
        _ACTIVE_LEASE = _lease

    mode = "ro" if args.dry_run else "rw"
    try:
        from clm_lib.writer_admission import connect_writer
        uri = Path(args.db).resolve().as_uri() + "?mode=" + mode
        conn = (sqlite3.connect(uri, uri=True, timeout=30) if args.dry_run else
                connect_writer(uri, uri=True, timeout=60, writer="folder_watcher",
                               lock_name=("folder_watcher" if _ACTIVE_LEASE is not None else None),
                               lease_identity=(_ACTIVE_LEASE.identity
                                               if _ACTIVE_LEASE is not None else None)))
    except sqlite3.Error as exc:
        print(json.dumps({"ok": False, "error_name": "WATCHER_DB_OPEN_FAILED", "error": str(exc)}))
        return 1
    if args.dry_run:
        conn.execute("PRAGMA query_only=ON")
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=%d" % (30000 if args.dry_run else 60000))
    # Fix-S 2026-08-21: default la FULL -> fsync moi commit xuong HDD D:, giu
    # write-lock lau hon busy_timeout. Xem clm_lib/store.py._SYNC_MODE.
    conn.execute("PRAGMA synchronous=NORMAL")

    if args.repair_missing_sources:
        try:
            result = repair_missing_source_files(
                conn,
                limit=args.repair_limit,
                dry_run=args.dry_run,
                zone=args.zone.strip().upper() or None,
            )
            if not args.dry_run:
                conn.commit()
        finally:
            conn.close()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("ok") else 1

    # Fix-7b (2026-08-20): ensure_schema() phai chiu duoc mot writer khac dang giu
    # WAL lock, khong duoc nem OperationalError ra ngoai main().
    #
    # Do that 23:38: purge (Fix-7) mo transaction dai ~640s CPU / WAL 305MB de don
    # 191568 chunk backlog. WAL chi cho MOT writer, nen run tiep theo chet ngay tai
    # ensure_schema() -> INSERT schema_versions -> "database is locked", va vi khong
    # ai bat nen ca run do CRASH: khong scan, khong purge, log chi con Traceback.
    # Truoc Fix-7 loi nay khong xay ra vi purge nam SAU ensure_schema; day la
    # regression cua chinh Fix-7 nen Fix-7 phai chiu trach nhiem.
    #
    # Bat OperationalError va di tiep la DUNG, khong phai che loi: schema da ton tai
    # tu lau (ensure_schema la idempotent), va ke dang giu lock chinh la purge cua
    # ta - no khong doi schema. Neu that su chua co schema thi cac truy van sau se
    # bao loi ro rang o dung cho, chu khong phai o day.
    try:
        if not args.dry_run:
            from clm_lib.input_contract import contract_enabled
            if contract_enabled():
                from clm_lib.input_pipeline import require_schema
                require_schema(conn)
            else:
                ensure_schema(conn)
        # FixQ-2607b: ensure_schema() ends on an uncommitted INSERT (schema_versions),
        # so the main conn held the WAL single-writer lock across the whole folder loop,
        # blocking every per-folder folder_db write for 30s -> "database is locked".
        # Commit now to release the schema-owner write lock before the loop.
        conn.commit()
    except sqlite3.OperationalError as _es:
        try:
            conn.rollback()
        except sqlite3.OperationalError:
            pass
        print(json.dumps({"ensure_schema": "skip", "error": err_type_and_tail(_es, 120)}))

    # 2026-08-18 (Anh): regenerate ToolA's canonical tool-surface doc BEFORE the
    # scan so the watcher picks up the current runtime tool count in the same
    # cycle. The number is runtime-computed (no static text to distill), so this
    # doc is the only place ToolQ can learn the current total. Best-effort: a
    # failure (script missing, A down) must never block the folder scan.
    try:
        if not args.dry_run:
            _refresh_tool_surface_doc()
    except Exception as _tsd_exc:
        print(json.dumps({"tool_surface_doc": "skip", "error": err_type_and_tail(_tsd_exc, 120)}))

    rows = conn.execute(
        "SELECT path, db_path, zone, subzone, recursive, auto_delete_after_hours, added_at, last_scanned_at FROM watched_folders "
        "ORDER BY last_scanned_at ASC NULLS LAST, path ASC"
    ).fetchall()

    from clm_lib.writer_admission import WriterBusy, WriterDeadline
    from clm_lib.watcher_scan import run_folder_slices
    main_db_path = Path(args.db)
    if not args.dry_run:
        try:
            conn.execute("CREATE TABLE IF NOT EXISTS watcher_folder_attempt(path TEXT PRIMARY KEY, attempted TEXT)")
            attempts = dict(conn.execute("SELECT path,attempted FROM watcher_folder_attempt"))
            rows.sort(key=lambda row: attempts.get(row[0], ""))
        except Exception as exc:
            conn.close()  # rolls back a failed setup before returning to the scheduler
            deferred = isinstance(exc, (WriterBusy, WriterDeadline))
            print(json.dumps({"ok": False, "yielded": deferred, "stage": "folder_attempt_setup",
                              "error_name": type(exc).__name__, "error": str(exc)}))
            return 0 if deferred else 1

    def remaining():
        return max(0.0, RUN_MAX_SEC - (time.monotonic() - _RUN_T0)) if RUN_MAX_SEC > 0 else float("inf")

    def process(row, deadline, pending):
        if not args.dry_run:
            try:
                conn.execute("INSERT INTO watcher_folder_attempt VALUES(?,?) "
                             "ON CONFLICT(path) DO UPDATE SET attempted=excluded.attempted", (row[0], utc_now()))
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        return watch_folder(conn, row, args.dry_run, main_db_path=main_db_path,
                            slice_deadline=deadline, resume_paths=pending)

    _RUN_T0 = time.monotonic()  # Schema, purge and surface refresh have their own timing.
    _reset_vision_strikes()  # FW v15 §9.2: strikes are per processing cycle

    def _between_folders():
        # FW v15 §3.6/§3.7: between folders, verify the lease is still ours,
        # publish progress, and honour the walk deadline. False stops the loop.
        if _ACTIVE_LEASE is not None:
            if not _ACTIVE_LEASE.check_lease():
                raise _LeaseLostError("folder_watcher lease lost between folders")
            _checkpoint("between_folders", "")
        _maybe_test_wedge()  # §8/w_07:44: inert unless --test-wedge was passed
        return not _walk_deadline_exceeded()

    try:
        # FW-M14: the accumulating wrapper keeps a first-slice folder failure
        # durable across the slice-2 merge (watcher_scan.py is out of scope).
        results = _run_folder_slices_accumulating(rows, process, remaining, time.monotonic,
                                                  between_folders=_between_folders)
        # FW-L3: surface folders the walk dropped (between_folders returned False
        # before dispatch). They are absent from results; the verdict reads this.
        _folders_dropped = max(0, len(rows) - len(results))
        if _folders_dropped:
            _append_watcher_log("folders dropped before dispatch: %d of %d"
                                % (_folders_dropped, len(rows)), main_db_path, event="defer")
        for result in results:
            if result.get("budget_exhausted") or result.get("slice_exhausted"):
                _append_watcher_log(json.dumps({k: result.get(k) for k in
                    ("path", "zone", "inventory_complete", "inventory_seen", "processing_complete",
                     "budget_exhausted", "slice_exhausted", "inventory_sec", "processing_sec", "errors")
                }), main_db_path, event="defer")
        total_inserted = sum(r["inserted"] for r in results)
        total_deleted = sum(r["deleted"] for r in results)
        total_ttl = sum(r["ttl_purged"] for r in results)
        total_filtered_kept = sum(int(r.get("filtered_kept") or 0) for r in results)

        scan_seconds = time.monotonic() - _RUN_T0
        auto_zone_start = time.monotonic()
        if not _budget_exhausted():
            auto_zone_stats = _scan_auto_zones(conn, main_db_path, dry_run=args.dry_run)
        else:
            auto_zone_stats = {"enabled": None, "zones": 0, "paths": 0, "details": [],
                               "warning": "bo qua auto-zone: run budget da het"}
        for r in auto_zone_stats.get("details", []):
            if isinstance(r, dict):
                total_inserted += int(r.get("inserted") or 0)
                total_deleted += int(r.get("deleted") or 0)
                total_ttl += int(r.get("ttl_purged") or 0)

        conn.commit()
        # F021 (Cozo verify 11-07): passive auto-checkpoint loses to concurrent
        # readers -> WAL regrew to 150MB. TRUNCATE once per scheduled run.
        try:
            if not args.dry_run:
                conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        except sqlite3.OperationalError:
            pass
        conn.close()
    except (FencingError, _LeaseLostError) as _fatal:
        # FW v15 §3.7: lease identity lost mid-run. Best-effort commit (the
        # fence may reject it), then stop the lease BEFORE exit so the next
        # contender sees a clean release; exit non-zero, never silently.
        try:
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass
        if _ACTIVE_LEASE is not None:
            _ACTIVE_LEASE.stop()
        # FW-M12: a fatal run must still stamp last_run.json (the purge fatal
        # path is the control). The summary is HONEST: ok=False, status=failed,
        # the same error_name/error stdout carries -- never a false "complete".
        # Exit stays 1, so the Wave-2 runner classifies ERROR (never DEFERRED).
        _fatal_summary = {"ok": False, "status": "failed", "job": _JOB_TAG,
                          "error_name": type(_fatal).__name__, "error": str(_fatal)}
        print(json.dumps(_fatal_summary, ensure_ascii=False))
        _finish_run(_fatal_summary, main_db_path)
        return 1

    elapsed = time.monotonic() - preamble_start
    overrun = max(0., elapsed - RUN_MAX_SEC) if RUN_MAX_SEC > 0 else 0.
    # FW-M14: ONE shared condition core feeds both verdict paths (monolith and
    # Job 1): folder/commit failure, file errors, inventory OR processing
    # incomplete. The monolith keeps the muse-confirmed C2 flip EXACTLY on top:
    # ok/status = ingest truth (failed = file_errors/folder_failed/commit_failed,
    # incomplete processing or overrun = partial), cleanup-defer is stats
    # (never a downgrade), exit keyed on failed only. The shared core ADDS the
    # inventory_complete ask Job 1 already had: an incomplete inventory is
    # partial on both paths now (ok=False, status=partial, exit stays 0).
    _folder_failed, _file_errors, _partial = _folder_verdict_truth(results)
    failed = _folder_failed or _file_errors
    _ingest_ok, _ingest_status, _cleanup_deferred_total = _ingest_truth(results, failed, overrun)
    # FW-L3: a run that scanned NOTHING is not "complete" (no watched folders, or
    # every folder dropped before dispatch). A drop (between_folders False stopped
    # the walk early) leaves configured folders unaccounted -> partial. The exit
    # stays keyed on failed only (monolith C2 pin); ok flips with partial.
    if not results and not failed:
        _partial = True
    _partial = _partial or _folders_dropped > 0
    _ok = _ingest_ok and not _partial
    _status = ("failed" if failed else
               "partial" if (_partial or _ingest_status == "partial") else
               "complete")
    summary = {
        # C2 step 2 flip (2026-11-28, muse confirmed B2): ok/status = ingest truth.
        # cleanup-defer la stats rieng (cleanup_deferred_total +
        # details[].cleanup_deferred_dirs), KHONG ha status. Runner chi gan nhan
        # log tu stdout; monitor doc ingest_ok/ingest_status trong last_run head.
        # FW-M14: the shared core adds the inventory_complete ask Job 1 already
        # had; ingest_ok/ingest_status keep their C2 meaning (processing truth).
        "ok": _ok,
        "status": _status,
        "ingest_ok": _ingest_ok,
        "ingest_status": _ingest_status,
        "cleanup_deferred_total": _cleanup_deferred_total,
        "job": _JOB_TAG,
        "watched_folders": len(rows),
        "folders_dropped": _folders_dropped,
        "dry_run": args.dry_run,
        "total_inserted": total_inserted,
        "total_deleted": total_deleted,
        "total_ttl_purged": total_ttl,
        "total_filtered_kept": total_filtered_kept,
        "run_budget_sec": int(RUN_MAX_SEC),
        "run_elapsed_sec": int(elapsed),
        "run_overrun_sec": round(overrun, 3),
        "preamble_sec": round(_RUN_T0 - preamble_start, 3),
        "purge_sec": round(purge_seconds, 3),
        "scan_sec": round(scan_seconds, 3),
        "auto_zone_sec": round(time.monotonic() - auto_zone_start, 3),
        "budget_exhausted": bool(_budget_exhausted()),
        "sidecar_write_failed": _SIDECAR_WRITE_FAILED,
        "sidecar_write_failed_by_site": dict(_SIDECAR_WRITE_FAILED_BY_SITE),
        "policy_skips": dict(_POLICY_SKIPS),
        "auto_zones": auto_zone_stats,
        "details": results,
    }
    print(json.dumps(summary, indent=2))
    # FW v15 §3.6: run-summary JSON file (temp+rename) so the monitor sees the
    # run without parsing stdout; a sidecar failure never fails the run.
    _finish_run(summary, main_db_path)
    if _ACTIVE_LEASE is not None:
        _ACTIVE_LEASE.stop()
    return 1 if failed else 0


# Diagnostics are separate from subprocess stderr: policy deferral and pypdf
# recovery warnings must not terminate a scheduled scan in PowerShell 5.1.
_WATCHER_LOG: Path | None = None
_POLICY_SKIPS: dict[str, int] = {}
_KNOWN_POLICY_SKIPS = frozenset({
    "operational_source", "operational_event_stream", "operational_heartbeat",
    "text_integrity_refused",
})


class _WatcherCommitError(RuntimeError):
    """The current batch could not commit; continuing would hide storage failure."""


def _commit_file_batch(conn):
    try:
        conn.commit()
    except FencingError:
        # FW v15 §3.7: identity lost — a retry could commit under a NEW owner.
        raise
    except _LeaseLostError:
        raise
    except (WriterBusy, WriterDeadline):
        # FW-H1: a transient admission busy at a flush point is a DEFER signal,
        # not a storage failure. Re-raise it unchanged so the folder/file defer
        # handlers can route it; wrapping it in _WatcherCommitError destroyed the
        # defer identity and turned a busy into folder_failed=True (exit 1).
        raise
    except Exception:
        try:
            conn.commit()
        except (FencingError, _LeaseLostError):
            raise
        except (WriterBusy, WriterDeadline):
            raise
        except Exception as exc:
            raise _WatcherCommitError(f"commit failed after one retry: {exc}") from exc


def _append_watcher_log(detail: str, db_path: Path | None = None, *, event: str = "error") -> None:
    # FW-M9: every line used to carry event="file_error", lumping real failures
    # together with routine defers (writer busy, processing deferred, backpressure)
    # and instrumentation (vision_sec, retention, escalation alerts). The monitor
    # could not recount real errors (S3). Lines are now categorised:
    #   error - a real failure (read/chunk/state/commit/job failure)
    #   defer - a routine, expected deferral (not a failure)
    #   info  - instrumentation / alert signal (not a failure, not a defer)
    # The default is "error" so an untagged site stays a real-error line; defer /
    # info sites pass event= explicitly. A consumer survey found NO in-repo reader
    # of the old "file_error" event name, so the rename breaks no known consumer.
    # _WATCHER_EVENT_COUNTS is surfaced per run via _finish_run (watcher_events).
    _WATCHER_EVENT_COUNTS[event] = _WATCHER_EVENT_COUNTS.get(event, 0) + 1
    log_path = _WATCHER_LOG or (Path(db_path or MAIN_DB).parent / "bin" / "clm_folder_watcher.log")
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with log_path.open("a", encoding="utf-8") as stream:
            # §10: every FW log line carries the job tag at log time, so the
            # monitor can attribute a line to inventory | processor | purge.
            stream.write(json.dumps({"at": utc_now(), "event": event,
                                     "job": _JOB_TAG,
                                     "detail": "[%s] %s" % (_JOB_TAG, detail)}, ensure_ascii=False) + "\n")
    except OSError as exc:
        # A broken log must not kill the scan; keep the failure visible in stdout.
        print(json.dumps({"event": "watcher_log_error", "error": str(exc), "detail": detail}))


def _report_policy_skip(reason: str, path: str) -> None:
    if reason not in _KNOWN_POLICY_SKIPS:
        raise ValueError(f"unknown watcher skip reason: {reason}")
    _POLICY_SKIPS[reason] = _POLICY_SKIPS.get(reason, 0) + 1
    print(json.dumps({"event": "folder_watcher_skip", "reason": reason, "path": path}))


def _configure_pdf_logging() -> None:
    import logging
    logger = logging.getLogger("pypdf")
    for handler in list(logger.handlers):
        if getattr(handler, "_watcher_pdf_log", False):
            logger.removeHandler(handler)
            handler.close()
    handler = logging.FileHandler(_WATCHER_LOG or (_HERE / "clm_folder_watcher.log"),
                                  encoding="utf-8", delay=True)
    setattr(handler, "_watcher_pdf_log", True)
    handler.setFormatter(logging.Formatter("%(asctime)s pypdf %(levelname)s: %(message)s"))
    logger.addHandler(handler)
    logger.setLevel(logging.WARNING)
    logger.propagate = False


if __name__ == "__main__":
    _configure_pdf_logging()
    sys.exit(main())
