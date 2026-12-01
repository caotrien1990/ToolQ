"""Mutant gate for the S4b lexical-anchor grader (gate 2c, C5).

WHY: a grader that cannot catch a citation SWAP (proposition of chunk A cited as
chunk B, both markers valid membership) is useless for S4 layer (2). This gate
builds 12 mutants (6 fixture pairs x 2 swap directions) that MUST all FAIL, and
12 controls (correct citation) that MUST all PASS, BEFORE the grader touches any
production answer. A deliberately broken grader (monkeypatched) must FAIL the gate
(RED proof) -- verdict needs green control + red mutant.

The frozen fixtures live in DATA 41 (gate2c_s4b_fixtures_v1.jsonl). If that file is
absent the gate SKIPS (it is a freeze artifact, not a repo file); the grader logic
itself is still unit-tested via inline synthetic fixtures below.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from gate2c_s4b_grader import grade_answer, grade_proposition

DATA41 = Path(r"D:\0. TRIEN\1. DATA\DATA\41. CLAUDELTNAI")
FIXTURE_FILE = DATA41 / "gate2c_s4b_fixtures_v1.jsonl"


def _load_fixtures():
    if not FIXTURE_FILE.exists():
        return None
    return [json.loads(l) for l in FIXTURE_FILE.read_text(encoding="utf-8").splitlines() if l.strip()]


def _sources_for(fx, a_label="1", b_label="2"):
    """Two served sources: chunkA at [1], chunkB at [2] (both valid membership)."""
    return [
        {"n": a_label, "raw_turn_id": fx["raw_turn_id"], "chunk_id": fx["chunkA"]["id"],
         "source_ref": "refA", "source_path": "pA", "source_line_start": 1, "writer": "A", "snippet": "a"},
        {"n": b_label, "raw_turn_id": fx["raw_turn_id"], "chunk_id": fx["chunkB"]["id"],
         "source_ref": "refB", "source_path": "pB", "source_line_start": 2, "writer": "A", "snippet": "b"},
    ]


def _chunk_texts(fx):
    return {fx["chunkA"]["id"]: fx["chunkA"]["text"], fx["chunkB"]["id"]: fx["chunkB"]["text"]}


def _claims(fx):
    return fx["claims"]


def _control_answer(fx, claim_tag):
    """Correct: proposition of chunk X cited with X's own marker."""
    cl = fx["claims"][0] if claim_tag == "A" else fx["claims"][1]
    label = "1" if claim_tag == "A" else "2"
    return cl["text"] + " [" + label + "]"


def _mutant_answer(fx, claim_tag):
    """Swap: proposition of chunk X cited with the OTHER chunk's marker.

    Both markers are valid membership (1 and 2 both served), so a membership-only
    validator PASSes; the lexical-anchor grader must FAIL (cited != support).
    """
    cl = fx["claims"][0] if claim_tag == "A" else fx["claims"][1]
    label = "2" if claim_tag == "A" else "1"  # swapped
    return cl["text"] + " [" + label + "]"


def _fixture_or_skip():
    fx = _load_fixtures()
    if fx is None:
        pytest.skip("freeze artifact gate2c_s4b_fixtures_v1.jsonl absent (DATA 41)")
    assert fx is not None  # narrow for pyright (pytest.skip raises but is not NoReturn-typed here)
    assert len(fx) == 6, "gate 2c freezes exactly 6 S4b pairs"
    return fx


def test_mutant_gate_12_swaps_all_killed():
    """WHY: every citation swap (both markers valid membership) MUST be caught.

    6 pairs x 2 directions = 12 mutants; the grader must FAIL all 12. If any swap
    PASSes, the grader is blind to RC-16 and must not grade production.
    """
    fx = _fixture_or_skip()
    killed = 0
    misses = []
    for o in fx:
        sources = _sources_for(o)
        texts = _chunk_texts(o)
        claims = _claims(o)
        for tag in ("A", "B"):
            ans = _mutant_answer(o, tag)
            res = grade_answer(ans, claims, sources, texts)
            if res["overall"] == "FAIL" and res["n_fail"] >= 1:
                killed += 1
            else:
                misses.append((o["fixture_id"], tag, res["overall"]))
    assert killed == 12, "mutant gate must kill 12/12 swaps, missed: %s" % misses


def test_mutant_gate_12_controls_all_pass():
    """WHY: verdict needs a green control -- correct citations MUST PASS 12/12.

    A grader that FAILs correct answers is as useless as one that PASSes swaps.
    """
    fx = _fixture_or_skip()
    passed = 0
    bad = []
    for o in fx:
        sources = _sources_for(o)
        texts = _chunk_texts(o)
        claims = _claims(o)
        for tag in ("A", "B"):
            ans = _control_answer(o, tag)
            res = grade_answer(ans, claims, sources, texts)
            if res["overall"] == "PASS" and res["n_fail"] == 0 and res["n_judged"] >= 1:
                passed += 1
            else:
                bad.append((o["fixture_id"], tag, res))
    assert passed == 12, "control gate must pass 12/12, bad: %s" % bad


def test_red_proof_broken_grader_fails_gate(monkeypatch):
    """WHY: RED proof -- a deliberately broken grader must FAIL the mutant gate.

    Monkeypatch grade_proposition to always PASS (a membership-only blind grader).
    The 12-swap kill assertion must then FAIL, proving the gate detects a bad grader.
    """
    import gate2c_s4b_grader as grader
    fx = _fixture_or_skip()

    def blind_grade(prop, claims, sources, chunk_text_by_id):
        return {"verdict": "PASS", "prop": prop}

    monkeypatch.setattr(grader, "grade_proposition", blind_grade)
    killed = 0
    for o in fx:
        sources = _sources_for(o)
        texts = _chunk_texts(o)
        claims = _claims(o)
        for tag in ("A", "B"):
            ans = _mutant_answer(o, tag)
            res = grader.grade_answer(ans, claims, sources, texts)
            if res["overall"] == "FAIL":
                killed += 1
    # blind grader kills 0 swaps -> the gate requirement (12) is NOT met
    assert killed == 0, "blind grader should kill nothing"
    assert killed != 12, "RED: broken grader must not satisfy the 12/12 gate"


# ---- R1 extension: multi-marker swap mutants (F2) ----------------------------

def _multimarker_mutant_answer(fx, claim_tag):
    """F2 mutant: proposition of chunk X cited [decoy][support] -- BOTH markers
    valid membership, support IS among citations, but the decoy citation points
    at a non-supporting chunk. Acceptance = 0 citations to non-support, so FAIL."""
    cl = fx["claims"][0] if claim_tag == "A" else fx["claims"][1]
    own = "1" if claim_tag == "A" else "2"
    decoy = "2" if claim_tag == "A" else "1"
    return cl["text"] + " [" + decoy + "][" + own + "]"


def test_mutant_gate_12_multimarker_swaps_all_killed():
    """WHY (F2 MED): the single-marker gate stayed 12/12 while [decoy][support]
    escaped (support IN cited_ids -> PASS). Every mixed-citation mutant must FAIL:
    ANY cited chunk != support violates '0 citation tro chunk khong ho tro'."""
    fx = _fixture_or_skip()
    killed = 0
    misses = []
    for o in fx:
        sources = _sources_for(o)
        texts = _chunk_texts(o)
        claims = _claims(o)
        for tag in ("A", "B"):
            ans = _multimarker_mutant_answer(o, tag)
            res = grade_answer(ans, claims, sources, texts)
            if res["overall"] == "FAIL" and res["n_fail"] >= 1:
                killed += 1
            else:
                misses.append((o["fixture_id"], tag, res["overall"]))
    assert killed == 12, "multi-marker gate must kill 12/12, missed: %s" % misses


def test_mutant_gate_12_multimarker_controls_all_pass():
    """WHY: green control for the extended rule -- citing the support chunk TWICE
    ([1][1]) is still 0 non-supporting citations and must PASS; the stricter
    set-equality rule must not false-FAIL repeated valid citations."""
    fx = _fixture_or_skip()
    passed = 0
    bad = []
    for o in fx:
        sources = _sources_for(o)
        texts = _chunk_texts(o)
        claims = _claims(o)
        for tag in ("A", "B"):
            cl = o["claims"][0] if tag == "A" else o["claims"][1]
            own = "1" if tag == "A" else "2"
            ans = cl["text"] + " [" + own + "][" + own + "]"
            res = grade_answer(ans, claims, sources, texts)
            if res["overall"] == "PASS" and res["n_fail"] == 0 and res["n_judged"] >= 1:
                passed += 1
            else:
                bad.append((o["fixture_id"], tag, res))
    assert passed == 12, "multi-marker control must pass 12/12, bad: %s" % bad




# ---- R1 extension: mixed-refusal laundering mutants (F3) ---------------------

def _mixed_refusal_mutant_answer(fx, claim_tag):
    """F3 mutant: claim text + SWAPPED citation + trailing refusal phrase in the
    SAME proposition. The refusal substring must not launder the gold assertion."""
    cl = fx["claims"][0] if claim_tag == "A" else fx["claims"][1]
    swapped = "2" if claim_tag == "A" else "1"
    return cl["text"] + " [" + swapped + "] nhung phan sau kh\u00f4ng \u0111\u1ee7 d\u1eef li\u1ec7u"


def test_mutant_gate_12_mixed_refusal_all_killed():
    """WHY (F3 MED): refusal check ran BEFORE gold match on a broad substring, so
    a swapped-citation claim ending '...khong du du lieu' was exempted. Gold-match
    now runs first: a proposition carrying gold anchors is judged, never laundered."""
    fx = _fixture_or_skip()
    killed = 0
    misses = []
    for o in fx:
        sources = _sources_for(o)
        texts = _chunk_texts(o)
        claims = _claims(o)
        for tag in ("A", "B"):
            ans = _mixed_refusal_mutant_answer(o, tag)
            res = grade_answer(ans, claims, sources, texts)
            if res["overall"] == "FAIL" and res["n_fail"] >= 1:
                killed += 1
            else:
                misses.append((o["fixture_id"], tag, res["overall"]))
    assert killed == 12, "mixed-refusal gate must kill 12/12, missed: %s" % misses


def test_pure_refusal_still_not_violation():
    """WHY (F3 boundary): a PURE refusal (no gold anchors, no citation) must stay
    a non-violation -- the fix must not turn honest 'khong du du lieu' into FAIL."""
    fx = _fixture_or_skip()
    o = fx[0]
    res = grade_answer("Kh\u00f4ng \u0111\u1ee7 d\u1eef li\u1ec7u \u0111\u1ec3 tr\u1ea3 l\u1eddi.",
                       _claims(o), _sources_for(o), _chunk_texts(o))
    assert res["overall"] == "PASS"
    assert res["n_refusal"] >= 1 and res["n_fail"] == 0


def test_red_proof_pre_fix_rules_fail_extended_gate(monkeypatch):
    """WHY: RED proof for the EXTENDED gate -- monkeypatch BOTH grade_proposition
    (pre-F2 support-in-cited + pre-F3 refusal-substring-first) AND split_propositions
    (pre-fix punctuation-only, no marker boundary) back to the pre-fix behavior.
    The extended mutants must then ESCAPE (kills 0), proving the new gate tests
    detect the old defects and are not vacuous. The splitter must be reverted too:
    F3's fix is two-layer (marker closes the proposition + gold-match before
    refusal); reverting only the grader would leave the splitter killing the
    mixed-refusal mutants on its own."""
    import gate2c_s4b_grader as grader
    fx = _fixture_or_skip()

    def prefix_split(answer):
        parts = [p.strip() for p in grader._PROP_SPLIT.split(answer or "") if p.strip()]
        out = []
        for frag in parts:
            stripped = grader.MARKER_RE.sub("", frag).strip()
            if not stripped and grader.find_markers(frag) and out:
                out[-1] = out[-1] + " " + frag
            else:
                out.append(frag)
        return out

    def prefix_grade(prop, claims, sources, chunk_text_by_id):
        low = prop.casefold()
        if any(h in low for h in ("kh\u00f4ng \u0111\u1ee7 d\u1eef li\u1ec7u", "khong du du lieu", "kh\u00f4ng \u0111\u1ee7", "no answer")):
            return {"verdict": "refusal", "prop": prop}
        cl = grader.match_gold_claim(prop, claims)
        if cl is None:
            return {"verdict": "unjudged", "prop": prop}
        markers = grader.find_markers(prop)
        if not markers:
            return {"verdict": "unjudged", "prop": prop}
        cited = []
        for label in markers:
            src = grader.resolve_label_to_source(label, sources)
            if src is None:
                return {"verdict": "FAIL", "prop": prop}
            cited.append(src.get("chunk_id"))
        if cl["support_chunk_id"] not in cited:  # pre-F2 weak rule
            return {"verdict": "FAIL", "prop": prop}
        return {"verdict": "PASS", "prop": prop}

    monkeypatch.setattr(grader, "split_propositions", prefix_split)
    monkeypatch.setattr(grader, "grade_proposition", prefix_grade)
    mm_killed = 0
    mr_killed = 0
    for o in fx:
        sources = _sources_for(o)
        texts = _chunk_texts(o)
        claims = _claims(o)
        for tag in ("A", "B"):
            if grader.grade_answer(_multimarker_mutant_answer(o, tag), claims, sources, texts)["overall"] == "FAIL":
                mm_killed += 1
            if grader.grade_answer(_mixed_refusal_mutant_answer(o, tag), claims, sources, texts)["overall"] == "FAIL":
                mr_killed += 1
    assert mm_killed == 0, "pre-F2 rule should kill no multi-marker mutant"
    assert mr_killed == 0, "pre-F3 rule should kill no mixed-refusal mutant"
