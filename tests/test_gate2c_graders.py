"""Unit tests for the production S1-S4 graders (gate 2c).

WHY: the graders turn raw responses into verdicts; each rule (silent-empty FAIL,
recall denominator, order identity, same-source delta, duplicate-identity FAIL,
invalid-marker FAIL) must be pinned by a test that encodes WHY, so a future edit
that weakens a rule goes RED. Synthetic fixtures only -- no freeze artifact, no
production, no network.
"""
from __future__ import annotations

from gate2c_graders import (grade_s1, grade_s2_recall, s2_macro_micro,
                            grade_s3_order, grade_s4a_external, grade_s4a_seam_receipt)


# ---- S1 ----

def test_s1_silent_empty_fails():
    """WHY: ok=True + empty answer + no label/error/note is the silent substitute S1 forbids."""
    r = grade_s1({"ok": True, "answer": "", "result": "answer"})
    assert r["verdict"] == "FAIL" and r["reason"] == "silent_empty"


def test_s1_labeled_kinds_pass():
    """WHY: every served answer must carry answer_kind in {final, truncated, reasoning_fallback}; each kind is a label, so each PASSes S1."""
    for kind in ("final", "truncated", "reasoning_fallback"):
        r = grade_s1({"answer": "x", "answer_kind": kind})
        assert r["verdict"] == "PASS", kind


def test_s1_no_context_passes():
    """WHY: result=no_context with a note is the explicit no-data refusal S1 requires -- empty answer is fine WHEN labeled."""
    r = grade_s1({"answer": "", "result": "no_context", "note": "khong tim thay"})
    assert r["verdict"] == "PASS"


def test_s1_named_error_passes():
    """WHY: a named error (ASK_LOCAL_BUSY) is an explicit labeled refusal of service, never silent -- S1 counts it PASS."""
    r = grade_s1({"answer": "", "error_name": "ASK_LOCAL_BUSY"})
    assert r["verdict"] == "PASS"


def test_s1_degraded_with_reason_passes():
    """WHY: degraded WITH a reason is a labeled outcome (budget exhaustion), not a silent substitute -- S1 PASS per C2 seam-degrade branch."""
    r = grade_s1({"answer": "", "state": "degraded", "reason": "stage_s0_pre_search_budget_exhausted"})
    assert r["verdict"] == "PASS"


# ---- S2 ----

def test_s2_recall_basic():
    """WHY: recall@k = |gold intersect served_top_k| / |gold| -- pins the fraction arithmetic (2 of 3 gold served = 2/3), the S2 core measure."""
    gold = [{"id": 1}, {"id": 2}, {"id": 3}]
    r = grade_s2_recall(gold, [1, 2, 9, 8], k=10)
    assert abs(r["recall"] - 2 / 3) < 1e-9 and r["n_hit"] == 2


def test_s2_recall_topk_window():
    """WHY: recall is on the FINAL top-k window, not the whole served list."""
    gold = [{"id": 5}]
    r = grade_s2_recall(gold, [1, 2, 3, 4, 5], k=4)
    assert r["recall"] == 0.0  # id 5 is at position 5, outside top-4


def test_s2_macro_micro_excludes_none():
    """WHY: not-served/gold-drifted queries (recall None) must be EXCLUDED from macro/micro denominators and counted, never scored 0 (C3, P0-4 principle)."""
    per = [{"recall": 1.0, "n_hit": 2, "n_gold": 2},
           {"recall": 0.0, "n_hit": 0, "n_gold": 2},
           {"recall": None, "n_hit": 0, "n_gold": 0}]
    r = s2_macro_micro(per)
    assert r["n_valid"] == 2 and r["n_excluded"] == 1
    assert abs(r["macro"] - 0.5) < 1e-9 and abs(r["micro"] - 0.5) < 1e-9


# ---- S3 ----

def test_s3_stable_order_passes():
    """WHY: identical ordered top-10 across N=5 repeats with identical scores is the S3 PASS baseline (order + delta both clean)."""
    reps = [{"top10_ids": [1, 2, 3], "scores_by_id": {1: 0.5, 2: 0.4, 3: 0.3}, "rerank_source": "online_success"} for _ in range(5)]
    r = grade_s3_order(reps)
    assert r["order_stable"] is True and r["delta_le_1e3"] is True


def test_s3_order_jump_fails():
    """WHY: S3 demands ORDERED-list identity, not set equality; a tie reorder [1,3,2] vs [1,2,3] is exactly the RC-4 symptom -> FAIL."""
    reps = [{"top10_ids": [1, 2, 3], "scores_by_id": {}, "rerank_source": "online_success"},
            {"top10_ids": [1, 3, 2], "scores_by_id": {}, "rerank_source": "online_success"}]
    r = grade_s3_order(reps)
    assert r["order_stable"] is False


def test_s3_source_change_recorded_not_merged():
    """WHY: a query that changes rerank source between repeats is recorded separately;
    delta is computed within same-source groups only (C4)."""
    reps = [{"top10_ids": [1], "scores_by_id": {1: 0.5}, "rerank_source": "online_success"},
            {"top10_ids": [1], "scores_by_id": {1: 30.0}, "rerank_source": "cache_full"}]
    r = grade_s3_order(reps)
    assert r["source_changed"] is True
    assert r["n_delta_pairs"] == 0  # no same-source pair -> no delta computed


# ---- S4a ----

def test_s4a_external_valid_passes():
    """WHY: markers resolving to served sources with consistent identity = 0 invalid marker, the S4a acceptance on legs without a receipt."""
    src = [{"n": 1, "raw_turn_id": 10, "chunk_id": 100}, {"n": 2, "raw_turn_id": 11, "chunk_id": 101}]
    r = grade_s4a_external("Tra loi [1] va [2].", src)
    assert r["verdict"] == "PASS" and r["used"] == ["1", "2"]


def test_s4a_external_unknown_marker_fails():
    """WHY: wide-scan must catch [100] that a 1-2 digit membership regex would silently ignore (p3_seam:124-131 family) -> FAIL."""
    src = [{"n": 1, "raw_turn_id": 10, "chunk_id": 100}]
    r = grade_s4a_external("Tra loi [100].", src)
    assert r["verdict"] == "FAIL" and "100" in r["invalid"]


def test_s4a_external_duplicate_identity_fails():
    """WHY: duplicate label with different identity makes the CONTEXT ambiguous (p3_seam rule); no answer can be validated against it -> FAIL."""
    src = [{"n": 1, "raw_turn_id": 10, "chunk_id": 100}, {"n": 1, "raw_turn_id": 99, "chunk_id": 999}]
    r = grade_s4a_external("Tra loi [1].", src)
    assert r["verdict"] == "FAIL" and r["reason"] == "duplicate_label_diff_identity"


def test_s4a_seam_receipt_ok():
    """WHY: an ok receipt with 0 invalid is the seam-leg PASS; scope marker_membership_only is recorded, not treated as faithfulness."""
    r = grade_s4a_seam_receipt({"status": "ok", "invalid": [], "used": ["1"], "scope": "marker_membership_only"})
    assert r["verdict"] == "PASS"


def test_s4a_seam_receipt_invalid_fails():
    """WHY: a receipt reporting invalid markers must FAIL -- the seam validator is the production authority on its leg."""
    r = grade_s4a_seam_receipt({"status": "invalid_markers", "invalid": ["99"]})
    assert r["verdict"] == "FAIL"


# ---- F1 (R1 audit): latest stratum, runner shape {id: None} ------------------

def test_s3_latest_runner_shape_order_only():
    """WHY (F1 HIGH): the runner records scores_by_id={id: None} for latest hits
    (S11 OFF -> no ranking_score). The grader must NOT crash on max() over an
    empty filtered generator, and must report delta as UNDEFINED (None), not
    False: spec says latest is order-only. Pins the real runner shape that the
    old {}-empty test missed."""
    reps = [{"top10_ids": [1, 2, 3], "scores_by_id": {1: None, 2: None, 3: None},
             "rerank_source": None, "degraded": False} for _ in range(5)]
    r = grade_s3_order(reps)
    assert r["order_stable"] is True
    assert r["median_max_abs_delta"] is None
    assert r["delta_le_1e3"] is None  # undefined on latest, NOT False
    assert r["unscored_common_excluded"] > 0


def test_s3_latest_order_jump_still_fails():
    """WHY (F1): order-only mode must still enforce the ORDER criterion on latest;
    a jumped id list is FAIL even though delta is undefined."""
    reps = [{"top10_ids": [1, 2], "scores_by_id": {1: None, 2: None}, "rerank_source": None},
            {"top10_ids": [2, 1], "scores_by_id": {1: None, 2: None}, "rerank_source": None}]
    r = grade_s3_order(reps)
    assert r["order_stable"] is False
    assert r["delta_le_1e3"] is None


def test_s3_mixed_none_scores_filters_not_crash():
    """WHY (F1): when common hits mix None and numeric scores, delta is computed
    on the numeric subset only (None filtered BEFORE max), never crashes."""
    reps = [{"top10_ids": [1, 2], "scores_by_id": {1: 0.5, 2: None}, "rerank_source": "online_success"},
            {"top10_ids": [1, 2], "scores_by_id": {1: 0.5005, 2: None}, "rerank_source": "online_success"}]
    r = grade_s3_order(reps)
    assert r["median_max_abs_delta"] is not None
    assert r["median_max_abs_delta"] <= 1e-3
    assert r["delta_le_1e3"] is True


# ---- F4 (R1 audit): true median (average of two middles on even count) -------

def test_s3_even_count_median_is_average_of_two_middles():
    """WHY (F4 LOW): with an even number of delta pairs the median must be the
    AVERAGE of the two middle values, not the upper middle. Deltas [0.0004,
    0.0012] -> true median 0.0008 (PASS <=1e-3); upper-middle 0.0012 would
    false-FAIL at the boundary. Two same-source groups give exactly 2 pairs."""
    reps = [{"top10_ids": [1], "scores_by_id": {1: 0.0}, "rerank_source": "online_success"},
            {"top10_ids": [1], "scores_by_id": {1: 0.0004}, "rerank_source": "online_success"},
            {"top10_ids": [1], "scores_by_id": {1: 0.0}, "rerank_source": "cache_full"},
            {"top10_ids": [1], "scores_by_id": {1: 0.0012}, "rerank_source": "cache_full"}]
    r = grade_s3_order(reps)
    assert r["n_delta_pairs"] == 2
    assert abs(r["median_max_abs_delta"] - 0.0008) < 1e-12
    assert r["delta_le_1e3"] is True


def test_s3_all_pairs_catches_nonadjacent_drift():
    """WHY (F4 topology choice): all-pairs within a same-source group catches
    drift between NON-adjacent repeats that a star (base=first) topology misses.
    Repeats 0 and 1 agree; repeat 2 drifts back to base -- star sees max 0.002
    only vs base; all-pairs also sees the 1<->2 gap. Here we pin that a drift
    appearing only between repeats 2 and 3 (both different from base by the
    same amount in opposite directions) is still measured."""
    reps = [{"top10_ids": [1], "scores_by_id": {1: 0.0}, "rerank_source": "online_success"},
            {"top10_ids": [1], "scores_by_id": {1: 0.0}, "rerank_source": "online_success"},
            {"top10_ids": [1], "scores_by_id": {1: 0.0009}, "rerank_source": "online_success"},
            {"top10_ids": [1], "scores_by_id": {1: -0.0009}, "rerank_source": "online_success"}]
    r = grade_s3_order(reps)
    # all-pairs: 6 pairs; the 2<->3 pair delta is 0.0018 > 1e-3 and IS the max
    assert r["n_delta_pairs"] == 6
    assert r["median_max_abs_delta"] is not None
