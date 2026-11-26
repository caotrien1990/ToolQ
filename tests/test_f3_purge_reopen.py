# pyright: reportAttributeAccessIssue=false, reportOptionalMemberAccess=false
"""F3 fix A: p4_purge must reopen when the warehouse is not drained.

WHY (PURGE_F3_INVESTIGATION_REPORT_OPE_20261125.md, Anh duyệt fix riêng 26/11):
the reopen set used to contain ONLY cap-stopped phases. p4_purge finishes its
~4s window without a cap stop while remaining > 0 (steady-state backlog), so it
stayed in done and _carry_results republished the stale result every pass --
purge idled 13 days (08->21/11) and ~19h on 25/11. These tests pin the widened
reopen rule (_reopen_phases) and its scope: p4_purge ONLY, p2_dedup deliberately
excluded (heavier window, own budget review). Fake data only, no real pass/DB.
"""
import importlib.util
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
for _rel in ("bin", "qsleep/bin", "qsleep/controller", "qsleep/ledger", "tests"):
    if str(REPO / _rel) not in sys.path:
        sys.path.insert(0, str(REPO / _rel))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, REPO / rel)
    assert spec is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


# Same loader pattern as test_b25b_adopted_hunks.py: common first (ledger path),
# runner registered under its bare name.
common = _load("_f3_common", "qsleep/bin/clm_qnight_common.py")
runner = _load("clm_qnight_runner", "qsleep/bin/clm_qnight_runner.py")


def _prev(p4_result, partial=None, done=None):
    return {
        "status": "partial",
        "run_id": "20261125T011043-f3test",
        "updated": 1795600000.0,
        "done": done if done is not None else ["p2_dedup", "p3_rerank", "p4_purge"],
        "partial_phases": partial if partial is not None else [
            {"phase": "p4_purge", "stopped_by_cap": False, "remaining": 60909, "drained": False}
        ],
        "results": {"p4_purge": p4_result},
    }


def test_not_drained_p4_reopens_without_cap_stop():
    # THE bug: ok=True, drained=False, stopped_by_cap=False -> the legacy
    # cap-only reopen set was empty and p4_purge stayed in done forever.
    prev = _prev({"ok": True, "drained": False, "incomplete": True, "remaining": 60909})
    assert "p4_purge" in runner._reopen_phases(prev)


def test_carried_stale_result_still_reopens():
    # The 13-day chain: every pass republished the 01:10 result tagged
    # carried_from_pass; the reopen rule must see through the carry tag.
    prev = _prev({"ok": True, "drained": False, "incomplete": True,
                  "remaining": 60909, "carried_from_pass": "2026-11-24T19:14:54Z"})
    assert "p4_purge" in runner._reopen_phases(prev)


def test_drained_p4_does_not_reopen():
    prev = _prev({"ok": True, "drained": True, "incomplete": False, "remaining": 0},
                 partial=[{"phase": "p4_purge", "stopped_by_cap": False,
                           "remaining": 0, "drained": True}])
    assert "p4_purge" not in runner._reopen_phases(prev)


def test_cap_stopped_legacy_reopen_preserved():
    prev = _prev({"ok": True, "drained": False, "remaining": 100},
                 partial=[{"phase": "p1_metadata", "stopped_by_cap": True,
                           "remaining": 325211}])
    reopen = runner._reopen_phases(prev)
    assert "p1_metadata" in reopen
    assert "p4_purge" in reopen


def test_failed_p4_not_reopened_by_this_rule():
    # ok=False belongs to failed_phases handling, not the not-drained rule.
    prev = _prev({"ok": False, "drained": False, "error_name": "PURGE_SCAN_FAILED"})
    assert "p4_purge" not in runner._reopen_phases(prev)


def test_missing_drained_key_keeps_legacy_behavior():
    # Fail-safe: an old/foreign result shape without drained must not widen.
    prev = _prev({"ok": True, "remaining": 5})
    assert "p4_purge" not in runner._reopen_phases(prev)


def test_p2_dedup_deliberately_not_reopened():
    # Scope discipline (Anh duyệt (d)): fix A is p4_purge only; p2_dedup has
    # the same warehouse shape but a heavier window -- excluded on purpose.
    prev = _prev({"ok": True, "drained": False, "remaining": 60909})
    prev["results"]["p2_dedup"] = {"ok": True, "drained": False, "remaining": 260571}
    prev["partial_phases"].append({"phase": "p2_dedup", "stopped_by_cap": False,
                                   "remaining": 260571, "drained": False})
    assert "p2_dedup" not in runner._reopen_phases(prev)


def test_non_dict_results_fail_safe():
    prev = _prev({"ok": True, "drained": False})
    prev["results"] = "not-a-dict"
    assert runner._reopen_phases(prev) == set()


def test_empty_previous_fail_safe():
    assert runner._reopen_phases({}) == set()


def test_done_subtraction_contract():
    # The pass loop computes done = previous.done - reopen (unchanged line).
    # Pin the consumption contract the fix relies on, without a real pass.
    prev = _prev({"ok": True, "drained": False, "incomplete": True, "remaining": 60909})
    reopen = runner._reopen_phases(prev)
    done = [str(x) for x in prev["done"] if x not in reopen]
    assert "p4_purge" not in done
    assert "p2_dedup" in done
