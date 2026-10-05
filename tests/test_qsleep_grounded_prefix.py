# -*- coding: utf-8 -*-
"""Isolated: typed raw:/point:/chunk: refs match bare grounded ids."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT / "qsleep" / "schema", ROOT / "qsleep" / "controller", ROOT / "qsleep" / "ledger"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import artifact_schemas as sc  # noqa: E402


def _cand(source_ids):
    return {
        "findings": [{
            "source_ids": source_ids,
            "subject": "subj",
            "point": "point",
            "point_type": "extractive",
            "confidence": 0.9,
            "evidence_snippet": "ev",
        }],
        "version": "v001",
        "cluster_id": "raw-1-abc123def0",
        "generated_at": "2026-09-01T00:00:00Z",
    }


def test_typed_raw_matches_bare_grounded():
    ok, errs = sc.validate_candidate(_cand(["raw:2338188"]), {"2338188"})
    assert ok, errs


def test_typed_point_and_chunk_match_bare():
    ok, errs = sc.validate_candidate(
        _cand(["point:9", "chunk:12"]),
        {"9", "12"},
    )
    assert ok, errs


def test_bare_int_still_matches():
    ok, errs = sc.validate_candidate(_cand([2338188]), {2338188})
    assert ok, errs


def test_out_of_catalog_typed_still_fails():
    ok, errs = sc.validate_candidate(_cand(["raw:999"]), {"2338188"})
    assert not ok
    assert any("not in grounded set" in e for e in errs)


def test_unknown_prefix_does_not_match_bare():
    ok, errs = sc.validate_candidate(_cand(["session:2338188"]), {"2338188"})
    assert not ok


def test_live_fail_shape_now_passes():
    # qs-20260901-163755-df06 last_error shape
    ok, errs = sc.validate_candidate(
        _cand(["raw:2338188", "raw:2338190"]),
        {"2338185", "2338187", "2338188", "2338190", "2338192"},
    )
    assert ok, errs
