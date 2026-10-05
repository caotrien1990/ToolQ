# -*- coding: utf-8 -*-
"""Isolated: typed citation coerce + self-log source_path filter."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT / "qsleep" / "controller", ROOT / "qsleep" / "ledger", ROOT / "qsleep" / "schema"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import qsleep_core as qc  # noqa: E402


def test_coerce_bare_int_in_catalog_becomes_raw():
    cand = {"findings": [{"source_ids": [2653594], "subject": "x"}]}
    report = {"raw_ids": [2653594], "objects": {"raw_turns": [{"id": 2653594}]}}
    qc.coerce_untyped_source_ids(cand, report)
    assert cand["findings"][0]["source_ids"] == ["raw:2653594"]


def test_coerce_string_digit_in_catalog():
    cand = {"findings": [{"source_ids": ["2653594"]}]}
    report = {"raw_ids": [2653594]}
    qc.coerce_untyped_source_ids(cand, report)
    assert cand["findings"][0]["source_ids"] == ["raw:2653594"]


def test_coerce_already_typed_untouched():
    cand = {"findings": [{"source_ids": ["raw:2653594", "point:9"]}]}
    report = {"raw_ids": [2653594]}
    qc.coerce_untyped_source_ids(cand, report)
    assert cand["findings"][0]["source_ids"] == ["raw:2653594", "point:9"]


def test_coerce_out_of_catalog_stays_untyped():
    cand = {"findings": [{"source_ids": [999]}]}
    report = {"raw_ids": [2653594]}
    qc.coerce_untyped_source_ids(cand, report)
    assert cand["findings"][0]["source_ids"] == [999]


def test_self_log_path_ledger_and_tmp():
    assert qc.is_self_log_source_path(
        r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\ledger\qsleep.log"
    )
    assert qc.is_self_log_source_path(
        r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\logs\librarian-api-service.stderr.tmp.log"
    )
    assert qc.is_self_log_source_path("runlock_audit.log")
    assert not qc.is_self_log_source_path(
        r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\8. ToolA\project-orchestrator\orchestrator\session\store.py"
    )
    assert not qc.is_self_log_source_path("")


def test_self_log_raw_ids_from_report():
    report = {
        "raw_ids": [1, 2],
        "objects": {
            "raw_turns": [
                {"id": 1, "source_ref": r"D:\proj\21. ToolQ\logs\x.tmp.log"},
                {"id": 2, "source_ref": r"D:\proj\8. ToolA\store.py:10"},
            ]
        },
    }
    assert qc.self_log_raw_ids_from_report(report) == ["1"]
