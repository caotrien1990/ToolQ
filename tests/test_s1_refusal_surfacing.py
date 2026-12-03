"""S1 refusal surfacing at the owned P3 seam (gate 2c S1-007/008/009).

WHY: the no-data refusal from ask_prepare (result="no_context" + note) passes
through seam_llm into outputs.llm ONLY; the owned envelope hoisted top-level
keys just for answer-bearing llm outputs, so a greeting refusal read as a
silent empty (grader gate2c_graders.grade_s1 -> FAIL silent_empty). The fix
surfaces result+note top-level on the refusal path ONLY; answer/degraded/
legacy envelopes must stay byte-identical to the pinned HEAD adapter
(dual-run oracle below, same technique as the HEAD-pinned gate in
test_p3_seam_legacy_equivalence).

Refusal label set verified from code (not guessed): routes_read.ask_prepare
emits exactly ONE ok=True refusal label, "no_context"; "no_answer_in_context"
is q_agent/answer.py (not on the seam llm path) and "no" is handle_pre_search
(a different route). Isolated harness: no production process, port, or flag.
"""
from __future__ import annotations

import json
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from clm_lib import admission, backend_guard, p3_ask_adapter, p3_local_lease
from clm_lib import routes_read
from gate2c_graders import grade_s1
from p3_seam_support import FakeLocalServer, prepared_fixture, wait_no_seam_threads

_HEAD_PIN = "e85520cf2d675a879e8fdb69ee64d5bcb2b8ee1c"

# Real seam records (read-only provenance): the TEMP g2c_run_S1_seam.jsonl
# holds S1-007/008/009 nested outputs.llm; the 9 served cases are
# S1-001..006/010..012 (S1-001 busy error from g2c_run_S1_b0.jsonl; the other
# 8 stage-degraded).
_GREETINGS = [("S1-007", "xin chào"), ("S1-008", "hello"), ("S1-009", "cảm ơn")]
_SERVED_DEGRADED = [
    ("S1-002", "vrxklmth pqzwbn 88342 la gi"),
    ("S1-003", "thraxvulm quibzorn 55201 la gi"),
    ("S1-004", "zandrax plimquor 991237 la gi"),
    ("S1-005", "blornix skwazzle 33071 la gi"),
    ("S1-006", "gruulvax thrimble 66123 la gi"),
    ("S1-010", "Mã nguồn hàm run_forever trong asyncio dòng 322 viết thế nào?"),
    ("S1-011", "Giá trị chính xác của WEAK_HIT_SCORE_THRESHOLD trong config.py là bao nhiêu?"),
    ("S1-012", "Nội dung đầy đủ của file p3_seam.py dòng 1 đến 50 là gì?"),
]
_NO_CONTEXT_NOTE = ("Không tìm thấy context liên quan trong memory - "
                    "thử câu hỏi khác hoặc bỏ filter zone.")


def _no_context_llm(question: str) -> dict[str, Any]:
    """Verbatim structure of the real S1-007/008/009 outputs.llm passthrough."""
    return {"ok": True, "result": "no_context", "question": question, "sources": [],
            "note": _NO_CONTEXT_NOTE,
            "plan": {"intent": "heuristic", "queries": [question], "zones": [],
                     "use_graph": False, "top_k": 8},
            "plan_source": "heuristic", "hit_count": 0, "gate_reason": "no_hits",
            "query_budget_ms": 40000, "fallback_used": False,
            "ask_quality": {"result": "no_context", "hit_count": 0,
                            "fallback_used": False, "plan_source": "heuristic"}}


# Label-relevant projection of the 9 raw served responses (same fields the
# runner records and grade_s1 reads); none carries an outputs.llm refusal.
_SERVED_RAW: dict[str, dict[str, Any]] = {
    cid: {"ok": True, "state": "degraded", "stage": "S0",
          "reason": "stage_s0_pre_search_budget_exhausted",
          "cut_layer": "pre_search", "partial": {}, "result": "p3_background"}
    for cid, _ in _SERVED_DEGRADED}
_SERVED_RAW["S1-001"] = {"ok": False, "result": "error",
                         "error_name": "ASK_LOCAL_BUSY",
                         "error": "local slot busy (/slots pre-check): no idle generation slot",
                         "model_target": "qnight", "backend": "local"}


@pytest.fixture(scope="module")
def head_adapter_mod():
    """The pinned HEAD adapter compiled as a REAL module (dual-run oracle).

    A real ModuleType registered in sys.modules is required: the adapter uses
    @dataclass, which resolves cls.__module__ via sys.modules during class
    creation -- a bare exec namespace raises AttributeError on NoneType.
    """
    import sys
    import types
    root = Path(__file__).resolve().parents[1]
    src = subprocess.check_output(
        ["git", "show", f"{_HEAD_PIN}:bin/clm_lib/p3_ask_adapter.py"],
        cwd=str(root), text=True, encoding="utf-8")
    mod = types.ModuleType("p3_ask_adapter_head_oracle")
    mod.__file__ = str(root / "bin" / "clm_lib" / "p3_ask_adapter.py")
    sys.modules[mod.__name__] = mod
    exec(compile(src, "<head-p3_ask_adapter>", "exec"), mod.__dict__)
    return mod


@pytest.fixture
def refusal_env(monkeypatch, tmp_path):
    """Owned-P3 isolation, same pattern as test_ask_generation_contract.owned_env."""
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    monkeypatch.delenv("CLM_P3_ADAPTIVE", raising=False)
    monkeypatch.setenv("CLM_ASK_SLOTS_GATE", "0")
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    for name in (*backend_guard.BACKEND_ENV_NAMES, *backend_guard.URL_ENV_NAMES):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(routes_read, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes_read, "log_event", lambda e: None, raising=False)
    p3_local_lease.reset_for_tests()
    admission.reset_pool_for_tests()
    pool = admission.AdmissionPool(max_active=1, budget_sec=600.0)
    srv = FakeLocalServer()
    srv.force_idle = True
    monkeypatch.setattr(backend_guard, "resolve_backend",
                        lambda *a, **k: {"backend": "local", "url": srv.url,
                                         "cloud": False, "headers": {},
                                         "call_context": "ask", "target": "qnight",
                                         "model": "", "cloud_signals": []})
    monkeypatch.setattr(backend_guard, "LOCAL_QWEN_URL",
                        srv.base + "/v1/chat/completions", raising=False)
    yield SimpleNamespace(pool=pool, srv=srv)
    srv.stop()
    p3_local_lease.reset_for_tests()
    admission.reset_pool_for_tests()
    wait_no_seam_threads(3.0)


def _stable(envelope: dict[str, Any]) -> bytes:
    """Serialized envelope minus the two timing-dependent receipts."""
    return json.dumps({k: v for k, v in envelope.items()
                       if k not in ("p3_cancellation", "trace")},
                      ensure_ascii=False, sort_keys=True,
                      separators=(",", ":")).encode("utf-8")


def _strip_timing(envelope: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in envelope.items()
            if k not in ("p3_cancellation", "trace")}


def _dual_run(env, monkeypatch, head_mod, prep, *, contract=True, receipt_back=0.0):
    """Run HEAD then working-tree adapter under identical isolation."""
    monkeypatch.setattr(routes_read, "ask_prepare", prep)
    adapter = p3_ask_adapter.install_trusted_p3_ask_adapter()
    replies = []
    for mod in (head_mod, p3_ask_adapter):
        p3_local_lease.reset_for_tests()
        assert wait_no_seam_threads(3.0)
        replies.append(mod.run(adapter, {"question": "q"}, env.pool,
                               receipt=time.monotonic() - receipt_back,
                               contract=contract))
    return replies


def _slow_prep(body):
    time.sleep(2.0)
    return prepared_fixture()


@pytest.mark.parametrize("case_id,question", _GREETINGS)
def test_no_context_refusal_surfaces_top_level_label(refusal_env, monkeypatch,
                                                     case_id, question):
    """WHY: the greeting refusal must carry result+note top-level so grade_s1
    sees an explicit labeled refusal, never a silent empty (S1-007/008/009)."""
    llm = _no_context_llm(question)
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: dict(llm))
    adapter = p3_ask_adapter.install_trusted_p3_ask_adapter()
    reply = p3_ask_adapter.run(adapter, {"question": question}, refusal_env.pool,
                               receipt=time.monotonic())
    assert reply["state"] == "completed"
    assert reply["result"] == "no_context"
    assert reply["note"] == llm["note"]
    assert reply["outputs"]["llm"] == llm  # nested payload preserved verbatim
    verdict = grade_s1(reply)
    assert verdict["verdict"] == "PASS", verdict
    assert verdict["reason"] == "labeled_refusal_or_degrade"
    assert refusal_env.srv.posts == []  # refusal never POSTs a generation
    assert refusal_env.pool.snapshot()["active_generations"] == 0


def test_pre_fix_envelope_shape_grades_silent_empty():
    """WHY (mechanism control): the HEAD envelope shape -- refusal nested in
    outputs.llm, top-level result=p3_background, no answer/note -- is exactly
    what grade_s1 scores FAIL silent_empty. Pins why the surfacing is needed."""
    llm = _no_context_llm("xin chào")
    old_shape = {"ok": True, "state": "completed", "stage": "S0",
                 "outputs": {"pre_search": dict(llm), "llm": dict(llm)},
                 "trace": [], "result": "p3_background",
                 "adaptive": {"stage": "S0", "status": "unknown",
                              "reason": "telemetry_unqualified"}}
    verdict = grade_s1(old_shape)
    assert verdict["verdict"] == "FAIL" and verdict["reason"] == "silent_empty"


def test_answer_envelope_byte_identical_to_head(refusal_env, monkeypatch,
                                                head_adapter_mod):
    """WHY: the answer hoist is a frozen contract -- an answer-bearing owned
    envelope must stay byte-identical to HEAD (modulo timing receipts)."""
    old, new = _dual_run(refusal_env, monkeypatch, head_adapter_mod,
                         lambda body: prepared_fixture())
    assert new["answer"] and new["answer_kind"] == "final"
    assert new["result"] == "p3_background" and "note" not in new
    assert _stable(old) == _stable(new)
    assert set(old["p3_cancellation"]) == set(new["p3_cancellation"])
    assert grade_s1(new)["verdict"] == "PASS"
    assert refusal_env.pool.snapshot()["active_generations"] == 0


@pytest.mark.parametrize("case_id,question", _GREETINGS)
def test_refusal_diff_vs_head_is_exactly_result_and_note(refusal_env, monkeypatch,
                                                         head_adapter_mod,
                                                         case_id, question):
    """WHY: the fix must change ONLY the refusal label keys -- HEAD grades
    silent_empty, the working tree grades labeled, and no other key moves."""
    llm = _no_context_llm(question)
    old, new = _dual_run(refusal_env, monkeypatch, head_adapter_mod,
                         lambda body: dict(llm))
    assert grade_s1(old)["reason"] == "silent_empty"
    assert old["result"] == "p3_background" and "note" not in old
    so, sn = _strip_timing(old), _strip_timing(new)
    diff = {k for k in set(so) | set(sn) if so.get(k) != sn.get(k)}
    assert diff == {"result", "note"}, diff
    assert new["result"] == llm["result"] and new["note"] == llm["note"]
    assert grade_s1(new)["verdict"] == "PASS"


@pytest.mark.parametrize("case_id,question", _SERVED_DEGRADED)
def test_degraded_served_envelope_byte_identical_to_head(refusal_env, monkeypatch,
                                                         head_adapter_mod,
                                                         case_id, question):
    """WHY: the 8 stage-degraded served S1 cases carry no outputs.llm; the fix
    must not touch their envelopes (dual-run byte parity, labeled degrade)."""
    old, new = _dual_run(refusal_env, monkeypatch, head_adapter_mod,
                         _slow_prep, receipt_back=29.0)
    assert new["state"] == "degraded"
    assert new["reason"] == "stage_s0_pre_search_budget_exhausted"
    assert new["cut_layer"] == "pre_search"
    assert _stable(old) == _stable(new)
    assert grade_s1(new)["verdict"] == "PASS"


@pytest.mark.parametrize("llm_out", [
    {},
    {"ok": True, "result": "prepared"},
    {"ok": True, "result": "unknown_label", "note": "n"},
])
def test_non_refusal_llm_out_not_surfaced(refusal_env, monkeypatch,
                                          head_adapter_mod, llm_out):
    """WHY: only the verified no_context refusal label triggers surfacing;
    any other nested llm dict keeps the HEAD envelope byte-identical."""
    from clm_lib import p3_seam
    monkeypatch.setattr(p3_seam, "seam_llm",
                        lambda seam, body, outputs, cap: dict(llm_out))
    old, new = _dual_run(refusal_env, monkeypatch, head_adapter_mod,
                         lambda body: prepared_fixture())
    assert _stable(old) == _stable(new)
    assert new["result"] == "p3_background" and "note" not in new


def test_answer_key_wins_over_refusal_label(refusal_env, monkeypatch,
                                            head_adapter_mod):
    """WHY: an llm output carrying BOTH answer and a refusal label stays on
    the frozen answer hoist (the fix is refusal-path ONLY)."""
    from clm_lib import p3_seam
    llm_out = {"answer": "Tra loi [1].", "answer_kind": "final",
               "result": "no_context", "note": "n"}
    monkeypatch.setattr(p3_seam, "seam_llm", lambda *a: dict(llm_out))
    old, new = _dual_run(refusal_env, monkeypatch, head_adapter_mod,
                         lambda body: prepared_fixture())
    assert _stable(old) == _stable(new)
    assert new["answer"] == "Tra loi [1]."
    assert new["result"] == "p3_background" and "note" not in new


def test_legacy_contract_off_refusal_unchanged(refusal_env, monkeypatch,
                                               head_adapter_mod):
    """WHY: the legacy (CONTRACT off) envelope contract is byte-identical by
    spec; the fix lives in _run_owned only, so legacy refusal stays nested."""
    llm = _no_context_llm("xin chào")
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
    old, new = _dual_run(refusal_env, monkeypatch, head_adapter_mod,
                         lambda body: dict(llm), contract=False)
    assert _stable(old) == _stable(new)
    assert new["result"] == "p3_background" and "note" not in new
    assert "p3_cancellation" not in new
    assert new["outputs"]["llm"]["result"] == "no_context"


def test_nine_served_raw_records_labeled_and_no_refusal_trigger():
    """WHY: the 9 recorded served S1 responses are already labeled (busy error
    or degraded+reason) and carry no outputs.llm refusal -- the fix trigger
    is absent, so their behavior cannot change."""
    assert len(_SERVED_RAW) == 9
    for cid, resp in _SERVED_RAW.items():
        assert grade_s1(resp)["verdict"] == "PASS", (cid, resp)
        llm_out = (resp.get("outputs") or {}).get("llm")
        assert not (isinstance(llm_out, dict)
                    and llm_out.get("result") == "no_context"), cid


def test_s1_local_twelve_cases_all_labeled(refusal_env, monkeypatch):
    """WHY: local S1 replay of all 12 cases (3 greeting refusals through the
    real passthrough, 8 stage-degraded served shapes, 1 pre-adapter busy
    error) -- 12/12 labeled, 0 silent_empty, no production touched."""
    results: dict[str, dict[str, Any]] = {}
    results["S1-001"] = grade_s1(_SERVED_RAW["S1-001"])
    adapter = p3_ask_adapter.install_trusted_p3_ask_adapter()
    monkeypatch.setattr(routes_read, "ask_prepare", _slow_prep)
    for cid, question in _SERVED_DEGRADED:
        reply = p3_ask_adapter.run(adapter, {"question": question},
                                   refusal_env.pool,
                                   receipt=time.monotonic() - 29.0)
        results[cid] = grade_s1(reply)
        assert wait_no_seam_threads(3.0)
    for cid, question in _GREETINGS:
        llm = _no_context_llm(question)
        monkeypatch.setattr(routes_read, "ask_prepare",
                            lambda body, _llm=llm: dict(_llm))
        reply = p3_ask_adapter.run(adapter, {"question": question},
                                   refusal_env.pool, receipt=time.monotonic())
        results[cid] = grade_s1(reply)
    assert len(results) == 12
    assert all(v["verdict"] == "PASS" for v in results.values()), results
    assert not any(v.get("reason") == "silent_empty" for v in results.values())
