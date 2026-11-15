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
    _blocked = SKIP_DIRS | DEAD_RUN_DIRS if _skip_dead else SKIP_DIRS
    from clm_lib.ingest_paths import walk_contained
    source = (cursor.directories(walk_contained, recursive, _on_walk_error) if cursor else
              walk_contained(root, recursive=recursive, onerror=_on_walk_error))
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


def _vision_describe(image_bytes: bytes, prompt: str, mime: str = "image/png") -> str | None:
    """Describe an image via the local Qwen-VL server (mmproj on :8088).

    OpenAI typed-content + base64 data URI (verified format). enable_thinking is
    forced off or the thinking block eats the token budget and content is empty.
    Best-effort: any failure (vision off, server down, no mmproj) returns None so
    the caller skips the file — never blocks the folder scan.
    """
    global _VISION_FAILURES
    if not VISION_INGEST_ENABLED or _budget_exhausted() or _VISION_FAILURES >= 3:
        return None
    try:
        import base64 as _b64
        import urllib.request as _ur
        from urllib.error import HTTPError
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
        timeout = min(300.0, max(0.001, RUN_MAX_SEC - (time.monotonic() - _RUN_T0))) if RUN_MAX_SEC > 0 else 300.0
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
    except Exception:
        _VISION_FAILURES += 1
        return None


def _read_pdf_text(path: str) -> str | None:
    """Extract a PDF's text, one block per page with a '[trang N]' marker.

    Text-layer pages use pypdf. Pages with no text layer (scanned/image) are
    rendered to PNG (pymupdf) and described by the Qwen-VL vision model when
    CLM_VISION_INGEST=1; otherwise they are skipped. A decode failure or budget
    exhaustion returns None for the whole file, preserving its last complete copy.
    """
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
                        desc = _vision_describe(
                            png,
                            "Đây là một trang trong tài liệu thiết kế/cẩm nang. Phần chữ "
                            "đã được trích riêng, hãy TẬP TRUNG mô tả phần đồ họa: hình "
                            "ảnh, logo, biểu đồ, bố cục, màu sắc — bằng tiếng Việt, ngắn gọn.",
                        )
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
            desc = _vision_describe(
                png,
                "Đây là một trang tài liệu dạng ảnh/scan. Trích xuất toàn bộ chữ đọc được "
                "và mô tả ngắn gọn hình ảnh/bố cục bằng tiếng Việt.",
            )
            if not desc or _budget_exhausted():
                return None
            parts.append("[trang %d]\n%s" % (i, desc))
        if not parts:
            return None
        return "\n\n".join(parts)
    except Exception:
        return None
    finally:
        for resource in (_doc, reader):
            close = getattr(resource, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:
                    pass


def _read_image_file(path: str) -> str | None:
    """Describe a standalone image file via vision; None when disabled/failed."""
    if not VISION_INGEST_ENABLED:
        return None
    try:
        from clm_lib.ingest_paths import read_contained
        data = read_contained(path, int(MAX_IMAGE_MB * 1024 * 1024))
    except Exception:
        return None
    ext = os.path.splitext(path)[1].lower().lstrip(".")
    mime = "image/jpeg" if ext in ("jpg", "jpeg") else "image/%s" % (ext or "png")
    desc = _vision_describe(
        data,
        "Mô tả nội dung ảnh này bằng tiếng Việt: trích mọi chữ đọc được và mô tả "
        "ngắn gọn hình ảnh/biểu đồ/bố cục.",
        mime=mime,
    )
    if not desc:
        return None
    return "[ảnh] %s\n%s" % (os.path.basename(path), desc)


def _read_file(path: str, on_skip=None) -> str | None:
    """Read a file for ingest. Returns None when the file must be skipped.

    on_skip, when given, is called with a short reason string for skips that
    are NOT read errors (currently: "undecodable"), so callers can count
    them separately from I/O failures.
    """
    ext = os.path.splitext(path)[1].lower()
    if ext in PDF_EXT:
        return _read_pdf_text(path)
    if ext in IMAGE_EXT:
        return _read_image_file(path)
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


_TEXT_DECODE_CANDIDATES = ("utf-8-sig", "cp1252")


def _decode_text_bytes(raw: bytes) -> str | None:
    """Decode text bytes with an explicit short codec list. None = undecodable.

    Strict decoding only: errors="replace" silently ingests mojibake (the old
    behavior that produced garbage points). Anything outside utf-8-sig/cp1252
    is skipped for this cycle so an operator can convert the file, instead of
    landing as garbage in distilled_points.

    Newlines are normalized to \n, replicating the universal-newline mode of
    the old text-mode read: without this, Windows files (\r\n on disk)
    would get a different chunk text and content_hash than before, breaking
    dedup against rows ingested by the old code.
    """
    for enc in _TEXT_DECODE_CANDIDATES:
        try:
            text = raw.decode(enc)
        except (UnicodeDecodeError, ValueError):
            continue
        return text.replace("\r\n", "\n").replace("\r", "\n")
    return None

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


def _yield_expiry_state(lock_dir: str) -> tuple[bool, dict]:
    """Bounded-yield decision for a busy foreign writer.

    Returns (keep_yielding, log_fields). keep_yielding stays True while the
    continuous yield streak is under CLM_WATCHER_YIELD_MAX_SEC (default 7200s);
    once expired it returns False and the caller falls through to run anyway.
    A stamp file records when the current streak started; _clear_yield_stamp()
    resets it when no writer is busy.

    Note: CLM_WATCHER_YIELD_MAX_SEC=0 means "expire immediately" (never yield),
    not infinite yield - "0" is truthy as a string so `or 7200` keeps it.
    Same semantics as the original Fix-O.
    """
    try:
        _ymax = float(os.environ.get("CLM_WATCHER_YIELD_MAX_SEC") or 7200)
    except (TypeError, ValueError):
        _ymax = 7200.0
    _stamp = os.path.join(lock_dir, "folder_watcher_yield_since")
    _since = None
    try:
        with open(_stamp, encoding="utf-8") as _fh:
            _since = float(_fh.read().strip())
    except (OSError, ValueError):
        _since = None
    _now = time.time()
    if _since is None or _now - _since > 24 * 3600:
        _since = _now
        try:
            with open(_stamp, "w", encoding="utf-8") as _fh:
                _fh.write("%d" % int(_since))
        except OSError:
            pass
    _yielded_for = _now - _since
    _fields = {"yielded_for_sec": int(_yielded_for),
               "yield_max_sec": int(_ymax)}
    if _yielded_for < _ymax:
        _fields["yielded"] = True
        return True, _fields
    _fields["yield_expired"] = True
    return False, _fields


def _clear_yield_stamp(lock_dir: str) -> None:
    """Drop the yield-streak stamp; the next busy period starts fresh."""
    try:
        os.unlink(os.path.join(lock_dir, "folder_watcher_yield_since"))
    except OSError:
        pass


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
        result = submit(conn, {"source_type": "file", "path": path, "zone": zone,
                               "subzone": subzone, "project": project, "writer": writer},
                        snapshot=content.encode("utf-8") if content is not None else None)
        if not result["ok"]:
            raise ValueError(result["error"])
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
    try:
        # REPLACE/stale: purge ngay (bat ky deleted_at nao).
        dead = [int(r[0]) for r in conn.execute(
            "SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL "
            "AND deleted_reason LIKE '%chunk changed%'").fetchall()]
        # MISSING/khac: chi purge khi da qua grace ngay.
        dead += [int(r[0]) for r in conn.execute(
            "SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL "
            "AND (deleted_reason IS NULL OR deleted_reason NOT LIKE '%chunk changed%') "
            "AND datetime(deleted_at) < datetime('now', ?)", (missing_cutoff,)).fetchall()]
    except sqlite3.OperationalError:
        return {"total": 0}
    dead = sorted(set(dead))
    if not dead:
        return {"total": 0}

    def _bump(key: str, n: int) -> None:
        if n and n > 0:
            stats[key] = stats.get(key, 0) + n

    def _batches(ids: list[int], size: int = 400):
        for i in range(0, len(ids), size):
            yield ids[i:i + size]

    def _del(tbl: str, col: str, ids: list[int], key: str | None = None) -> None:
        """DELETE tbl WHERE col IN ids, theo batch; bo qua bang/cot khong ton tai."""
        for part in _batches(ids):
            qm = ",".join("?" * len(part))
            try:
                cur = conn.execute(f"DELETE FROM {tbl} WHERE {col} IN ({qm})", part)
                _bump(key or tbl, cur.rowcount)
            except sqlite3.OperationalError:
                return

    conn.execute("SAVEPOINT folder_watcher_hard_purge")
    try:
        # 0) Thu id derived se bi xoa, de don grandchild truoc.
        point_ids: list[int] = []
        chunk_ids: list[int] = []
        for part in _batches(dead):
            qm = ",".join("?" * len(part))
            try:
                point_ids += [int(r[0]) for r in conn.execute(
                    f"SELECT id FROM distilled_points WHERE raw_turn_id IN ({qm})", part)]
            except sqlite3.OperationalError:
                pass
            try:
                chunk_ids += [int(r[0]) for r in conn.execute(
                    f"SELECT id FROM rag_chunks WHERE raw_turn_id IN ({qm})", part)]
            except sqlite3.OperationalError:
                pass
        if point_ids:
            for part in _batches(sorted(set(point_ids))):
                qm = ",".join("?" * len(part))
                try:
                    chunk_ids += [int(r[0]) for r in conn.execute(
                        f"SELECT id FROM rag_chunks WHERE point_id IN ({qm})", part)]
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
        conn.execute("RELEASE SAVEPOINT folder_watcher_hard_purge")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_hard_purge")
        conn.execute("RELEASE SAVEPOINT folder_watcher_hard_purge")
        raise
    stats["total"] = stats.get("raw_turns", 0)
    return stats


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
    try:
        skipped = [int(r[0]) for r in conn.execute(
            "SELECT id FROM raw_turns WHERE status='skipped' AND deleted_at IS NULL"
        ).fetchall()]
    except sqlite3.OperationalError:
        return {"total": 0}
    if not skipped:
        return {"total": 0}

    def _bump(key: str, n: int) -> None:
        if n and n > 0:
            stats[key] = stats.get(key, 0) + n

    def _batches(ids: list[int], size: int = 400):
        for i in range(0, len(ids), size):
            yield ids[i:i + size]

    def _del(tbl: str, col: str, ids: list[int], key: str | None = None) -> None:
        for part in _batches(ids):
            qm = ",".join("?" * len(part))
            try:
                cur = conn.execute(f"DELETE FROM {tbl} WHERE {col} IN ({qm})", part)
                _bump(key or tbl, cur.rowcount)
            except sqlite3.OperationalError:
                return

    conn.execute("SAVEPOINT folder_watcher_purge_skipped")
    try:
        point_ids: list[int] = []
        chunk_ids: list[int] = []
        for part in _batches(skipped):
            qm = ",".join("?" * len(part))
            try:
                point_ids += [int(r[0]) for r in conn.execute(
                    f"SELECT id FROM distilled_points WHERE raw_turn_id IN ({qm})", part)]
            except sqlite3.OperationalError:
                pass
            try:
                chunk_ids += [int(r[0]) for r in conn.execute(
                    f"SELECT id FROM rag_chunks WHERE raw_turn_id IN ({qm})", part)]
            except sqlite3.OperationalError:
                pass
        if point_ids:
            for part in _batches(sorted(set(point_ids))):
                qm = ",".join("?" * len(part))
                try:
                    chunk_ids += [int(r[0]) for r in conn.execute(
                        f"SELECT id FROM rag_chunks WHERE point_id IN ({qm})", part)]
                except sqlite3.OperationalError:
                    pass
        point_ids = sorted(set(point_ids))
        chunk_ids = sorted(set(chunk_ids))
        if not point_ids and not chunk_ids:
            conn.execute("RELEASE SAVEPOINT folder_watcher_purge_skipped")
            return {"total": 0}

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
        conn.execute("RELEASE SAVEPOINT folder_watcher_purge_skipped")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_purge_skipped")
        conn.execute("RELEASE SAVEPOINT folder_watcher_purge_skipped")
        raise
    stats["total"] = stats.get("rag_chunks", 0) + stats.get("distilled_points", 0)
    return stats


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

    def _bump(key: str, n: int) -> None:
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
            except sqlite3.OperationalError:
                return

    _orphan = (" AND {t}.deleted_at IS NOT NULL"
               " AND ({t}.deleted_by IS NULL OR {t}.deleted_by <> 'folder_watcher')"
               " AND datetime({t}.deleted_at) < datetime('now', ?)")
    try:
        chunk_ids = [int(r[0]) for r in conn.execute(
            "SELECT ch.id FROM rag_chunks ch JOIN raw_turns rt ON rt.id=ch.raw_turn_id "
            "WHERE rt.deleted_at IS NULL" + _orphan.format(t="ch"), (cutoff,)).fetchall()]
        point_ids = [int(r[0]) for r in conn.execute(
            "SELECT dp.id FROM distilled_points dp JOIN raw_turns rt ON rt.id=dp.raw_turn_id "
            "WHERE rt.deleted_at IS NULL" + _orphan.format(t="dp"), (cutoff,)).fetchall()]
    except sqlite3.OperationalError:
        return {"total": 0}
    if not chunk_ids and not point_ids:
        return {"total": 0}

    # FK guard: giu lai point nao con mot rag_chunks khac (khong nam trong
    # chunk_ids) tro vao - xoa no se lam FK constraint failed va rollback ca lo.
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
            stats["points_kept_referenced"] = len(keep)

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
        conn.execute("RELEASE SAVEPOINT folder_watcher_purge_orphan")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT folder_watcher_purge_orphan")
        conn.execute("RELEASE SAVEPOINT folder_watcher_purge_orphan")
        raise
    stats["total"] = stats.get("rag_chunks", 0) + stats.get("distilled_points", 0)
    return stats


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

    try:
        rt_ids = [int(r[0]) for r in conn.execute(
            "SELECT rt.id FROM raw_turns rt WHERE " + _where, _pats).fetchall()]
    except sqlite3.OperationalError:
        return {"total": 0}
    if not rt_ids:
        return {"total": 0}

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
    for rt_part in _batches(rt_ids, RT_BATCH):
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
    # Count with a SELECT rather than trusting cur.rowcount: on the first live run the
    # UPDATEs retired 6762 + 6761 + 190 rows while rowcount reported 0, which would have
    # made every sweep look like a no-op in the scan stats.
    for tbl in ("distilled_points", "rag_chunks", "vector_chunks", "vector_chunks_v2"):
        try:
            n = conn.execute(
                f"SELECT COUNT(*) FROM {tbl} WHERE deleted_at IS NULL AND raw_turn_id IN "
                f"(SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL)").fetchone()[0]
            if n:
                conn.execute(
                    f"UPDATE {tbl} SET deleted_at=?, deleted_by='folder_watcher', deleted_reason=? "
                    f"WHERE deleted_at IS NULL AND raw_turn_id IN "
                    f"(SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL)",
                    (now, reason),
                )
            stats[tbl] = int(n or 0)
        except sqlite3.OperationalError:
            stats[tbl] = 0  # table or column absent on this schema version
    # rag_indexed drift guard: orphan tombstone above marks the distilled_point but
    # leaves rag_indexed=1 in place. If this dp is later revived without its chunk
    # (partial revive_derived run, manual SQL UPDATE, or a chunk deleted by a
    # non-folder_watcher actor), the coverage gate flags it as
    # `rag_indexed=1 + live dp + no live chunk` drift. Reset the flag here, in the
    # same transaction, so revive must always go through the index path to flip it
    # back to 1 (which requires a fresh chunk write).
    try:
        conn.execute(
            "UPDATE distilled_points SET rag_indexed=0 "
            "WHERE rag_indexed != 0 AND deleted_at IS NOT NULL AND raw_turn_id IN "
            "(SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL)"
        )
    except sqlite3.OperationalError:
        pass  # rag_indexed column absent on older schema
    try:
        n = conn.execute(
            "SELECT COUNT(*) FROM vector_chunks_semantic WHERE deleted_at IS NULL AND chunk_id IN "
            "(SELECT id FROM rag_chunks WHERE deleted_at IS NOT NULL)").fetchone()[0]
        if n:
            conn.execute(
                "UPDATE vector_chunks_semantic SET deleted_at=?, deleted_by='folder_watcher', deleted_reason=? "
                "WHERE deleted_at IS NULL AND chunk_id IN "
                "(SELECT id FROM rag_chunks WHERE deleted_at IS NOT NULL)",
                (now, reason),
            )
        stats["vector_chunks_semantic"] = int(n or 0)
    except sqlite3.OperationalError:
        stats["vector_chunks_semantic"] = 0
    try:
        conn.execute(
            "DELETE FROM zone_index WHERE raw_turn_id IN "
            "(SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL)")
    except sqlite3.OperationalError:
        pass
    try:
        conn.execute(
            "DELETE FROM rag_chunks_fts WHERE rowid IN "
            "(SELECT id FROM rag_chunks WHERE deleted_at IS NOT NULL)")
    except sqlite3.OperationalError:
        pass
    stats["total"] = sum(v for k, v in stats.items() if k != "total")
    if int(stats.get("total") or 0) > 0:
        try:
            from clm_semantic_embed import invalidate_live_rows_cache
            invalidate_live_rows_cache()
        except Exception:
            pass
    return stats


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
    Buoc 5 dat status='skipped' nen tu lan sau buoc 3 tu dong nhan tiep - khong
    ton tai duong nao de mot row vua bi buoc 5 danh dau lai roi ra ngoai.

    Moi buoc tu bat exception rieng: mot purge loi khong duoc keo 4 cai kia xuong
    theo, va loi phai noi ro ten purge nao de operator khong phai doan.
    """
    stats: dict = {"errors": []}
    steps = (
        ("orphans_cleaned", reconcile_orphans, "reconcile_orphans"),
        ("hard_purged", hard_purge_dead, "hard_purge"),
        ("skipped_derived_purged", hard_purge_skipped_derived, "hard_purge_skipped"),
        ("orphan_derived_purged", hard_purge_orphan_soft_deleted, "hard_purge_orphan"),
        ("dead_run_derived_purged", hard_purge_dead_run_derived, "hard_purge_dead_run"),
    )
    for key, fn, label in steps:
        try:
            stats[key] = fn(conn).get("total", 0)
        except Exception as exc:
            stats[key] = 0
            stats["errors"].append(label + ": " + err_type_and_tail(exc, 120))
    return stats
def _process_contract_file(conn: sqlite3.Connection, db_path: Path, path: str,
                           zone: str, subzone, project: str) -> dict:
    """Capture first, commit a durable job, then atomically write its receipt."""
    from clm_lib import input_pipeline
    from clm_lib.routes_write import _handle_ingest_path_legacy
    if conn.in_transaction:
        raise RuntimeError("INPUT_COMMIT_QUEUED_BEFORE_RUN")
    job = input_pipeline.submit(conn, {"source_type": "file", "path": path,
                                       "zone": zone, "subzone": subzone,
                                       "project": project, "writer": "A"})
    conn.commit()
    if job["state"] != "queued":
        return job
    def consume(payload):
        snapshot = {"ok": True, "content": payload["content"],
                    "source_path": payload["source_path"],
                    "symbol_chunks": payload.get("symbol_chunks")}
        return _handle_ingest_path_legacy(payload, _validated_file=snapshot,
                                         _job_conn=conn, _db_target=db_path)
    return input_pipeline.run_job(conn, job["job_id"], consume)


def watch_folder(main_conn: sqlite3.Connection, row: tuple, dry_run: bool, main_db_path: Path | None = None,
                 *, slice_deadline: float | None = None, resume_paths: set[str] | None = None) -> dict:
    """Process one watched_folders row. Returns stats."""
    path, db_path_str, zone, subzone, recursive, ttl, added_at, last_scanned = row
    stats = {"path": path, "zone": zone, "inserted": 0, "deleted": 0, "ttl_purged": 0,
             "code_dump_rejected": 0,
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
                     connect_writer(uri, uri=True, timeout=60, writer="folder_watcher.scan"))
        folder_db.execute("PRAGMA busy_timeout=%d" % (30000 if dry_run else 60000))  # F021 standardized
        folder_db.execute("PRAGMA foreign_keys=ON")  # F026
    except Exception as e:
        stats["errors"].append(f"connect error: {e}")
        return stats

    try:
        from clm_lib.input_contract import contract_enabled
        contract_on = contract_enabled()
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
                _append_watcher_log(f"root stopped; scan skipped: {path}", db_path)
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
                _append_watcher_log(f"{message}: root={path} cursor={cursor.state['after']} seen={len(current_files)}", db_path)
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
                _batch = 0

        def _flush():
            nonlocal _batch
            if _batch and not dry_run:
                _commit_file_batch(folder_db)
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
        _text_on = text_signature_enabled() and not contract_on and not dry_run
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
            _ext = os.path.splitext(fp)[1].lower()
            if contract_on and not dry_run:
                _flush()
                result = _process_contract_file(folder_db, db_path, fp, zone, subzone, project)
                if result["state"] == "done":
                    if not result.get("duplicate"):
                        stats["inserted"] += int((result.get("receipt") or {}).get("inserted") or 0)
                elif result["state"] == "running":
                    stats["errors"].append(f"input job owned by another worker: {result['job_id']}")
                else:
                    stats["errors"].append(f"input {result['state']}: {fp}: {result.get('error')}")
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
            content = _read_file(fp, on_skip=_undecodable.append)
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
                stats["text_verify_attempted"] += 1
            try:
                _visit_file(fp, fp_mtime, fp_size)
            except _WatcherCommitError:
                stats["commit_failed"] = True
                stats["processing_complete"] = False
                raise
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
            completed.add(fp)
            if failures >= 3:
                stats["errors"].append("stopped folder after 3 consecutive file errors")
                break
        _flush()
        if rotation:
            rotation.finish(completed)
            _commit_file_batch(folder_db)
            stats["text_rotation_offset"] = rotation.state["offset"]
            stats["text_rotation_bytes"] = rotation.written_bytes
        if stats.get("_remaining_paths"):
            _append_watcher_log(f"processing deferred: root={path} pending={len(stats['_remaining_paths'])}", db_path)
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
                stats["deleted"] += soft_delete_source(folder_db, fp, zone, subzone=subzone)
                _tick()

        # TTL cleanup is also absence-driven and must not run on partial scans.
        if ttl and not dry_run and not scan_errors:
            stats["ttl_purged"] = apply_ttl(
                folder_db, zone, path, int(ttl),
                set(current_files) | filtered_files | outside_scan_scope | held_sources,
                subzone=subzone,
            )

        # FixQ-2607: sweep derived rows that outlived their raw turn. The per-source
        # cascades only cover the ids they delete themselves, so anything retired by
        # another actor kept feeding retrieval stale knowledge. Runs on every scan and
        # is idempotent, so "watcher saw new data" now also means "stale data is gone".
        if not dry_run:
            # Fix-7 (2026-08-20): 4 ham purge tung nam INLINE ngay day. Hau qua do
            # duoc 2026-08-20 22:xx: pid 107516 giu lock singleton tu 21:28 de ingest
            # Z6 (8242 file, ~93h theo toc do do duoc 87 file/h). Moi run 10 phut sau
            # do chi in {"skipped_overlap": true} -> KHONG mot purge nao chay trong 93
            # gio, trong khi distill van nhai backlog rac va sinh ~65000 chunk/gio.
            # Purge khong he phu thuoc vao ket qua scan cua folder nay, nen giu no o
            # day la tu buoc "don rac" phai xep hang sau "quet xong thu muc". Da doi
            # ra run_maintenance_purges(), goi trong main() TRUOC vong scan va khong
            # dung chung lock voi scan. Giu goi o day nua de purge van chay ngay sau
            # khi vua ingest, khong cho den lan sau.
            #
            # MERGE, khong dung stats.update(): purge tra ve "errors" rieng cua no,
            # update() se de list rong cua purge de len loi scan da ghi truoc do va
            # xoa mat chung. test_incomplete_inventory_never_deletes_existing_rows
            # bat dung cai nay - loi "inventory incomplete" bien mat khoi ket qua,
            # tuc la operator mat canh bao ma chinh test ay ton tai de bao ve.
            _purge = run_maintenance_purges(folder_db)
            stats["errors"].extend(_purge.pop("errors", []))
            stats.update(_purge)

        if not dry_run:
            # Keep the scan and its timestamp on one connection. Updating through
            # main_conn can leave a second write transaction open when this is the
            # single-DB deployment, locking the next watched folder or scan.
            if stats["inventory_complete"]:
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
    except Exception as e:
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


def main() -> int:
    parser = argparse.ArgumentParser(description="Folder watcher for Q librarian")
    parser.add_argument("--db", default=str(MAIN_DB))
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--repair-missing-sources", action="store_true",
                        help="audit/repair exact source_type=file rows whose source_path no longer exists")
    parser.add_argument("--repair-limit", type=int, default=1000)
    parser.add_argument("--zone", default="")
    args = parser.parse_args()
    global _RUN_T0
    preamble_start = time.monotonic()
    purge_seconds = 0.0
    _POLICY_SKIPS.clear()

    # Fix-7 (2026-08-20): purge phai chay duoc KHI scan dang bi chiem.
    # Lock "folder_watcher" bao ve viec quet filesystem + ingest. Purge chi doc DB
    # nen no co lock RIENG "folder_watcher_purge": mot ingest dai (Z6: ~93h) khong
    # con chan duong don rac, va hai purge cung luc thi van khong the chong nhau.
    # Do 2026-08-20: dung 0 purge trong 93h vi hai viec dung chung mot lock.
    #
    # Fix-7c (2026-08-21): PHAI NHA purge lock ngay sau khi purge xong.
    # acquire_singleton_lock() chi unlink o atexit, tuc la lock song bang ca doi
    # process. Nen run 23:28 lay purge lock, purge xong trong ~10 phut, roi ngoi
    # scan tiep - va suot thoi gian scan do no VAN giu purge lock. Do that: 23:48
    # va 23:58 deu in {"maintenance_purges": {"skipped_overlap": true}} du purge
    # da xong tu lau. Voi mot ingest dai (Z6: ~93h) thi purge lai bi chan 93h -
    # dung lai chinh cai bug Fix-7 sinh ra de diet, chi khac ten lock. Tach lock
    # ma khong tach thoi diem nha thi khong tach duoc gi.
    from clm_lib.runlock import _lock_path, acquire_singleton_lock, foreign_writer_running
    _yield_lock_dir = os.path.dirname(_lock_path("folder_watcher"))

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

    if not args.dry_run and not args.repair_missing_sources:
        purge_start = time.monotonic()
        purge_stats = None
        _plock = acquire_singleton_lock("folder_watcher_purge")
        if _plock is not None:
            # Check after claiming the purge slot, before opening a DB writer.
            # Singleton cleanup releases this process's lock on CLI exit.
            _purge_busy = foreign_writer_running("folder_watcher_purge")
            if _purge_busy is not None:
                _keep_yielding, _yfields = _yield_expiry_state(_yield_lock_dir)
                print(json.dumps({"ok": True, "runner": "folder_watcher",
                                  "blocked_by": _purge_busy,
                                  "stage": "maintenance_purges", **_yfields}))
                if _keep_yielding:
                    return 0
                # yield_expired: fall through and purge anyway.
            from clm_lib.writer_admission import connect_writer
            purge_conn = connect_writer(args.db, timeout=60, writer="folder_watcher_purge")
            purge_conn.row_factory = sqlite3.Row
            purge_conn.execute("PRAGMA busy_timeout=60000")
            purge_conn.execute("PRAGMA foreign_keys=ON")
            try:
                purge_stats = run_maintenance_purges(purge_conn)
                purge_conn.commit()
            except Exception as _pm:
                purge_stats = {"errors": ["maintenance_purges: " + err_type_and_tail(_pm, 160)]}
            finally:
                purge_conn.close()
                # Nha ngay. atexit van con dang ky nhung unlink lan hai la no-op
                # (OSError bi bo qua), nen nha som o day hoan toan an toan.
                try:
                    os.unlink(_plock)
                except OSError:
                    pass
        else:
            purge_stats = {"skipped_overlap": True}
        purge_seconds = time.monotonic() - purge_start
        print(json.dumps({"maintenance_purges": purge_stats, "elapsed_sec": purge_seconds}, ensure_ascii=False))

    if not args.dry_run:
        # F022: overlap guard - one folder-watch run at a time.
        _singleton_lock = acquire_singleton_lock("folder_watcher")
        if _singleton_lock is None:
            print(json.dumps({"ok": True, "skipped_overlap": True, "runner": "folder_watcher",
                              "error_name": "WATCHER_OVERLAP_DEFERRED",
                              "info": "another live watcher holds the singleton lock; "
                                      "retry next cycle"},
                             ensure_ascii=False))
            return 75
        if not _verify_own_singleton_lock(_singleton_lock):
            # acquire_singleton_lock() fail-opens on OSError: it returns a path
            # WITHOUT creating the lockfile or registering atexit release. Two
            # processes that both fail open run the watcher concurrently
            # (incident 2026-08-21: two clm_folder_watcher.py, two :8088
            # connections). Refuse instead of repeating it.
            print(json.dumps({"ok": False, "error_name": "WATCHER_LOCK_UNVERIFIED",
                              "runner": "folder_watcher",
                              "error": "singleton lock not verifiably held by this "
                                       "process; refusing to run concurrently"},
                             ensure_ascii=False))
            return 1
        # Bounded yield (Fix-O): defer to a live foreign writer, but not
        # forever. After CLM_WATCHER_YIELD_MAX_SEC (default 2h) of continuous
        # yielding, log yield_expired and run anyway - a late ingest beats a
        # silently stalled one. Bounded watcher passes leave room for later
        # cycles; the expiry bounds the silence, not the politeness.
        _busy = foreign_writer_running("folder_watcher")
        if _busy is not None:
            _keep_yielding, _yfields = _yield_expiry_state(_yield_lock_dir)
            print(json.dumps({"ok": True, "runner": "folder_watcher",
                              "blocked_by": _busy, **_yfields},
                             ensure_ascii=False))
            if _keep_yielding:
                return 0
            # yield_expired: fall through and run despite the busy writer.
        else:
            _clear_yield_stamp(_yield_lock_dir)

    mode = "ro" if args.dry_run else "rw"
    try:
        from clm_lib.writer_admission import connect_writer
        uri = Path(args.db).resolve().as_uri() + "?mode=" + mode
        conn = (sqlite3.connect(uri, uri=True, timeout=30) if args.dry_run else
                connect_writer(uri, uri=True, timeout=60, writer="folder_watcher"))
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
    results = run_folder_slices(rows, process, remaining, time.monotonic)
    for result in results:
        if result.get("budget_exhausted") or result.get("slice_exhausted"):
            _append_watcher_log(json.dumps({k: result.get(k) for k in
                ("path", "zone", "inventory_complete", "inventory_seen", "processing_complete",
                 "budget_exhausted", "slice_exhausted", "inventory_sec", "processing_sec", "errors")
            }), main_db_path)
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

    elapsed = time.monotonic() - preamble_start
    overrun = max(0., elapsed - RUN_MAX_SEC) if RUN_MAX_SEC > 0 else 0.
    failed = any(r.get("file_errors") or r.get("folder_failed") or r.get("commit_failed") for r in results)
    partial = any(r.get("processing_complete") is False or r.get("cleanup_deferred_dirs") for r in results)
    print(json.dumps({
        "ok": not (failed or partial or overrun),
        "status": "failed" if failed else "partial" if partial or overrun else "complete",
        "watched_folders": len(rows),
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
        "policy_skips": dict(_POLICY_SKIPS),
        "auto_zones": auto_zone_stats,
        "details": results,
    }, indent=2))
    return 1 if failed else 0


# Diagnostics are separate from subprocess stderr: policy deferral and pypdf
# recovery warnings must not terminate a scheduled scan in PowerShell 5.1.
_WATCHER_LOG: Path | None = None
_POLICY_SKIPS: dict[str, int] = {}
_KNOWN_POLICY_SKIPS = frozenset({
    "operational_source", "operational_event_stream", "operational_heartbeat",
})


class _WatcherCommitError(RuntimeError):
    """The current batch could not commit; continuing would hide storage failure."""


def _commit_file_batch(conn):
    try:
        conn.commit()
    except Exception:
        try:
            conn.commit()
        except Exception as exc:
            raise _WatcherCommitError(f"commit failed after one retry: {exc}") from exc


def _append_watcher_log(detail: str, db_path: Path | None = None) -> None:
    log_path = _WATCHER_LOG or (Path(db_path or MAIN_DB).parent / "bin" / "clm_folder_watcher.log")
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with log_path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"at": utc_now(), "event": "file_error",
                                     "detail": detail}, ensure_ascii=False) + "\n")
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
