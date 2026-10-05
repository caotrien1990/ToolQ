"""2.9 Multimodal OCR/CLIP under triage 2.8.5 — NO bulk image corpus.

Local-only stubs. CLIP/OCR run only when should_triage() is True.
Additive rag_chunks image columns are declared; apply_columns() isolated-only.
Flag CLM_MULTIMODAL_TRIAGE=0 default.
"""
from __future__ import annotations

import hashlib
import os
import sqlite3
from dataclasses import asdict, dataclass
from typing import Any

PROVIDER_ID = "local-triage-v1"
IMAGE_COLUMNS = {
    "page": "INTEGER",
    "bbox": "TEXT",
    "image_id": "TEXT",
    "ocr_text": "TEXT",
    "phash": "TEXT",
}


@dataclass(frozen=True)
class TriageDecision:
    accept: bool
    reason: str
    priority_score: float
    structured: bool
    provider_id: str = PROVIDER_ID

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


def multimodal_enabled() -> bool:
    return os.environ.get("CLM_MULTIMODAL_TRIAGE", "0").strip() == "1"


def apply_columns(conn: sqlite3.Connection) -> None:
    from clm_lib.sql_identifiers import quote_ident
    existing = {str(row[1]) for row in conn.execute('PRAGMA table_info("rag_chunks")')}
    for column, definition in IMAGE_COLUMNS.items():
        if column not in existing:
            conn.execute(f'ALTER TABLE "rag_chunks" ADD COLUMN {quote_ident(column)} {definition}')


def should_triage(
    *,
    priority_score: float = 0.0,
    retrieval_count: int = 0,
    provenance_weak: bool = False,
    structured: bool = False,
    is_image: bool = False,
    bulk: bool = False,
) -> TriageDecision:
    if bulk:
        return TriageDecision(False, "bulk_forbidden_2_8_5", priority_score, structured)
    if not is_image and not structured:
        return TriageDecision(False, "not_image_or_structured", priority_score, structured)
    high = priority_score >= 0.35 or retrieval_count >= 3 or provenance_weak or structured
    if not high:
        return TriageDecision(False, "below_triage_threshold", priority_score, structured)
    return TriageDecision(True, "triage_ok", priority_score, structured)


def local_phash(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()[:16]


def local_ocr_stub(raw: bytes, *, page: int = 1) -> dict[str, Any]:
    """Deterministic local stub — no cloud, no bulk decode."""
    digest = hashlib.sha256(raw).hexdigest()
    return {
        "ok": False,
        "reason": "OCR_BACKEND_UNAVAILABLE",
        "page": page,
        "bbox": None,
        "source_sha256": digest,
        "image_id": digest[:16],
        "ocr_text": "",
        "phash": digest[:16],
        "backend_provenance": {"provider_id": PROVIDER_ID},
    }


def local_clip_stub(raw: bytes) -> dict[str, Any]:
    digest = hashlib.sha256(b"clip:" + raw).hexdigest()
    return {
        "ok": True,
        "dim": 0,
        "vector": None,
        "skipped": True,
        "reason": "clip_not_loaded_use_bge_local",
        "image_id": digest[:16],
        "backend_provenance": {"provider_id": PROVIDER_ID},
    }


def process_image(
    raw: bytes,
    *,
    priority_score: float,
    retrieval_count: int = 0,
    provenance_weak: bool = False,
    bulk: bool = False,
    page: int = 1,
) -> dict[str, Any]:
    decision = should_triage(
        priority_score=priority_score,
        retrieval_count=retrieval_count,
        provenance_weak=provenance_weak,
        is_image=True,
        bulk=bulk,
    )
    if not decision.accept:
        return {"ok": False, "skipped": True, **decision.as_dict()}
    ocr = local_ocr_stub(raw, page=page)
    clip = local_clip_stub(raw)
    return {"ok": bool(ocr.get("ok")), "skipped": False, "partial": not bool(ocr.get("ok")),
            "reason": ocr.get("reason"), "triage": decision.as_dict(), "ocr": ocr, "clip": clip}
