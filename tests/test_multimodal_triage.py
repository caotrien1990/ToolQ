"""Isolated tests for 2.9 triage — bulk is forbidden."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

from clm_lib import multimodal_triage as mt  # noqa: E402


def test_flag_default_off(monkeypatch):
    monkeypatch.delenv("CLM_MULTIMODAL_TRIAGE", raising=False)
    assert mt.multimodal_enabled() is False


def test_bulk_forbidden():
    d = mt.should_triage(priority_score=1.0, is_image=True, bulk=True)
    assert d.accept is False
    assert d.reason == "bulk_forbidden_2_8_5"
    out = mt.process_image(b"img", priority_score=1.0, bulk=True)
    assert out["ok"] is False
    assert out["skipped"] is True


def test_high_priority_local_only():
    out = mt.process_image(b"img", priority_score=0.5, page=2)
    assert out["ok"] is False
    assert out["reason"] == "OCR_BACKEND_UNAVAILABLE"
    assert out["ocr"]["bbox"] is None
    assert out["ocr"]["page"] == 2
    assert out["ocr"]["backend_provenance"]["provider_id"].startswith("local-")
    assert out["clip"]["backend_provenance"]["provider_id"].startswith("local-")


def test_below_threshold_skipped():
    d = mt.should_triage(priority_score=0.1, retrieval_count=0, is_image=True)
    assert d.accept is False
