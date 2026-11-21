"""Isolated tests for Phase 1 Unified Input Contract. No live librarian.db."""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

from clm_lib import input_contract as ic  # noqa: E402


@pytest.fixture()
def conn():
    c = sqlite3.connect(":memory:")
    ic.apply_schema(c)
    yield c
    c.close()


def test_flag_default_off(monkeypatch):
    monkeypatch.delenv("CLM_INPUT_CONTRACT", raising=False)
    assert ic.contract_enabled() is False


def test_pdf_and_png_accepted_by_both_ingresses():
    assert ic.api_accepts("doc.pdf") is True
    assert ic.watcher_accepts("shot.png") is True
    assert ic.ingress_aligned("doc.pdf") is True
    assert ic.resolve_capability("x.pdf").mime == "application/pdf"


def test_unknown_ext_rejected():
    assert ic.api_accepts("virus.exe") is False


def test_utf16_and_vietnamese_language():
    raw = "Xin chào đồng nghệ".encode("utf-16")
    det = ic.detect_encoding_and_language(raw)
    assert det.encoding == "utf-16"
    assert det.language == "vi"
    assert det.replaced is False
    assert det.bom is True


def test_latin1_flagged_replaced():
    # S22 pinned-behavior change #4 (full design): the latin-1 last
    # resort is DROPPED -- b"\x80\x81\x82" is refused, not returned
    # flagged. The test NAME is kept (it names the removed behavior's
    # pin site); the assertions pin the refused payload.
    det = ic.detect_encoding_and_language(b"\x80\x81\x82")
    assert det.refused is True
    assert det.reason == "undecodable"
    assert det.encoding is None
    assert det.language is None
    assert det.text == ""
    assert det.bom is False
    assert det.replaced is False


def test_enqueue_dedup(conn):
    first = ic.enqueue_job(conn, payload=b"hello", source_path="a.md")
    assert first["duplicate"] is False
    # still queued = active → 409, not silent dup
    with pytest.raises(ic.IngestConflict) as ei:
        ic.enqueue_job(conn, payload=b"hello", source_path="a.md")
    assert ei.value.http_status == 409
    with pytest.raises(ic.IngestConflict):
        ic.enqueue_job(conn, payload=b"hello", source_path="a.md", force=True)
    # mark done then second submit is duplicate; force inserts a new job
    conn.execute("UPDATE ingest_jobs SET state='done' WHERE job_id=?", (first["job_id"],))
    dup = ic.enqueue_job(conn, payload=b"hello", source_path="a.md")
    assert dup["duplicate"] is True
    forced = ic.enqueue_job(conn, payload=b"hello", source_path="a.md", force=True)
    assert forced["duplicate"] is False
    assert forced["forced"] is True
def test_manual_empty_path_not_null(conn):
    r = ic.enqueue_job(conn, payload=b"manual-only", source_path="")
    row = conn.execute("SELECT source_path FROM ingest_jobs WHERE job_id=?", (r["job_id"],)).fetchone()
    assert row[0] == ""


def test_claim_next(conn):
    ic.enqueue_job(conn, payload=b"one", source_path="a.txt")
    claimed = ic.claim_next(conn)
    assert claimed is not None
    assert claimed["state"] == "claimed"
    assert ic.claim_next(conn) is None

def test_enqueue_integrity_maps_to_conflict(conn):
    first = ic.enqueue_job(conn, payload=b"race", source_path="r.md")
    active_selects = {"n": 0}

    class _Wrap:
        def __init__(self, real: sqlite3.Connection) -> None:
            self._real = real

        def execute(self, sql, params=()):
            text = sql if isinstance(sql, str) else ""
            if text.startswith("INSERT INTO ingest_jobs"):
                raise sqlite3.IntegrityError("UNIQUE constraint failed")
            if "payload_hash=?" in text and "state IN" in text:
                active_selects["n"] += 1
                if active_selects["n"] == 1:
                    class _Empty:
                        def fetchone(self):
                            return None
                    return _Empty()
            return self._real.execute(sql, params)

        def __getattr__(self, name):
            return getattr(self._real, name)

    with pytest.raises(ic.IngestConflict) as ei:
        ic.enqueue_job(_Wrap(conn), payload=b"race", source_path="r.md")
    assert ei.value.http_status == 409
    assert ei.value.job_id == first["job_id"]
