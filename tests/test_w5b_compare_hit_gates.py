# -*- coding: utf-8 -*-
"""WHY: W5b (DR 9.1:310-312) extends compare_runs.py with hit_gate full-dict
+ hit shape comparison. These tests pin (a) the additive-only contract via a
byte-identical golden regression captured from the CURRENT script BEFORE the
edit, and (b) the new comparison semantics: absent != null != value, float
tolerance 1e-9, verdict vs cosmetic split, and hit key-set shape diffs.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "sandbox" / "harness"
FIX = HARNESS / "w5b_fixtures"
if str(HARNESS) not in sys.path:
    sys.path.insert(0, str(HARNESS))

import compare_runs as cr  # noqa: E402


def _project(new, old):
    """Project new dict onto the old key tree; missing old key = contract break."""
    if isinstance(old, dict):
        assert isinstance(new, dict), "type changed for a pre-existing key"
        out = {}
        for k, v in old.items():
            assert k in new, "pre-existing key removed: %s" % k
            out[k] = _project(new[k], v)
        return out
    if isinstance(old, list):
        assert isinstance(new, list) and len(new) == len(old), "list shape changed"
        return [_project(n, o) for n, o in zip(new, old)]
    return new


def test_golden_old_fields_byte_identical():
    golden = json.loads((FIX / "out_golden.json").read_text(encoding="utf-8"))
    extended = json.loads((FIX / "out_extended.json").read_text(encoding="utf-8"))
    projected = _project(extended, golden)
    a = json.dumps(golden, indent=2, ensure_ascii=False)
    b = json.dumps(projected, indent=2, ensure_ascii=False)
    assert a.encode("utf-8") == b.encode("utf-8"), "old fields drifted"


def test_stdout_format_unchanged():
    so = (FIX / "stdout_golden.txt").read_text(encoding="utf-16")
    se = (FIX / "stdout_extended.txt").read_text(encoding="utf-16")
    assert so.replace("out_golden.json", "out_extended.json") == se


def test_new_sections_present_and_additive():
    extended = json.loads((FIX / "out_extended.json").read_text(encoding="utf-8"))
    assert "hit_gate_schema" in extended and "hit_gate_totals" in extended
    for g in extended["groups"].values():
        assert "hit_gate_compare" in g
    t = extended["hit_gate_totals"]
    assert t["n_groups"] == 2
    assert t["verdict_diff_groups"] == 2
    assert t["hit_gate_diff_groups"] == 1
    assert t["negation_gate_diff_groups"] == 1
    assert t["hit_shape_diff_groups"] == 1


def _pair(group_key, idx):
    extended = json.loads((FIX / "out_extended.json").read_text(encoding="utf-8"))
    hc = extended["groups"][group_key]["hit_gate_compare"]
    return next(p for p in hc["paired"] if p["run_index"] == idx)


def test_float_within_tolerance_is_cosmetic_only():
    p = _pair("('q1', 'e1')", 0)
    assert p["hit_gate"]["equal"] is True
    assert p["verdict_equal"] is True
    assert 0 < p["hit_gate"]["cosmetic_maxdiff"] <= cr.FLOAT_TOL


def test_verdict_diff_detected():
    p = _pair("('q1', 'e1')", 1)
    assert p["verdict_equal"] is False
    fields = {d["field"] for d in p["hit_gate"]["diffs"]}
    assert "hit_gate.accepted" in fields and "hit_gate.reason_code" in fields
    assert "hit_gate.top_score" in fields  # beyond tolerance -> value diff too


def test_absent_vs_dict_is_presence_diff():
    p = _pair("('q1', 'e1')", 2)
    d = next(d for d in p["hit_gate"]["diffs"] if d["field"] == "hit_gate")
    assert d["kind"] == "presence" and d["old"] == "dict" and d["new"] == "absent"
    assert p["verdict_equal"] is False


def test_null_vs_dict_is_presence_diff():
    p = _pair("('q2', 'e1')", 0)
    d = next(d for d in p["negation_gate"]["diffs"] if d["field"] == "negation_gate")
    assert d["kind"] == "presence" and d["old"] == "dict" and d["new"] == "null"


def test_missing_adjudication_key_and_hit_shape_diff():
    p = _pair("('q2', 'e1')", 1)
    d = next(d for d in p["negation_gate"]["diffs"]
             if d["field"] == "negation_gate.adjudication")
    assert d["kind"] == "presence" and d["old"] == "value" and d["new"] == "absent"
    assert p["hit_shape"]["equal"] is False
    shape_diff = next(d for d in p["hit_shape"]["diffs"] if d["field"] == "hit_keysets")
    old_sets = {tuple(k) for k in shape_diff["old"]}
    new_sets = {tuple(k) for k in shape_diff["new"]}
    assert any("rrf_score" in k for k in old_sets - new_sets)


def test_val_equal_bool_never_equals_int():
    assert cr._val_equal(True, 1) is False
    assert cr._val_equal(False, 0) is False
    assert cr._val_equal(True, True) is True


def test_val_equal_float_tolerance_boundary():
    assert cr._val_equal(0.35, 0.35 + 0.5e-9) is True
    assert cr._val_equal(0.35, 0.35 + 2e-9) is False
    assert cr._val_equal(None, None) is True
    assert cr._val_equal(None, 0.0) is False


def test_presence_three_states():
    assert cr._presence({}, "k") == "absent"
    assert cr._presence({"k": None}, "k") == "null"
    assert cr._presence({"k": 1}, "k") == "value"
    assert cr._gate_state({}, "hit_gate")[0] == "absent"
    assert cr._gate_state({"hit_gate": None}, "hit_gate")[0] == "null"
    assert cr._gate_state({"hit_gate": {}}, "hit_gate")[0] == "dict"
    assert cr._gate_state({"hit_gate": "x"}, "hit_gate")[0] == "other"


def test_unpaired_records_counted():
    o = [{"run_index": 0, "hit_gate": {"accepted": True, "reason_code": "accepted", "threshold": 0.35}}]
    n = [{"run_index": 1, "hit_gate": {"accepted": True, "reason_code": "accepted", "threshold": 0.35}}]
    res = cr.compare_hit_gates(o, n)
    assert res["n_pairs"] == 0
    assert res["n_old_unpaired"] == 1 and res["n_new_unpaired"] == 1


def test_load_group_variant_summary_untouched():
    src = (HARNESS / "compare_runs.py").read_text(encoding="utf-8")
    bak = (FIX / "compare_runs.py.pre_w5b.bak").read_text(encoding="utf-8")
    import re
    def grab(text, name):
        m = re.search(r"^def %s\(.*?(?=^def |^# -- W5b|\Z)" % name, text, re.M | re.S)
        return m.group(0) if m else None
    for fn in ("load", "group", "variant_summary"):
        assert grab(src, fn) == grab(bak, fn), fn + " was modified (additive-only violated)"
    # CLI: still exactly 3 positional args, same print statements
    assert "sys.argv[1], sys.argv[2], sys.argv[3]" in src

