"""Pkg3 (K-15/Q-5, K-16, K-17, K-19, K-20, K-22, K-28, K-38, K-39, K-42;
K-14/K-18/K-21 mechanisms kept) repro + regression tests. FE only.

Static contracts live in this file; behaviour is covered by
tests/test_dashboard_fix_pkg3_ui.js (node vm harness, driven from
test_fe_pkg3_ui_harness below), which runs the real refreshServices /
updateTps / svcPollTick slices of the UI file against stub DOM.

T-14p (recorded limit of K-14) lives in
tests/test_dashboard_fix_pkg3_t14p.js and is xfail by design: it asserts
the DESIRED behaviour for a /service_health payload missing one tile.
Current code shrinks the denominator silently and the header still
claims full-ok, so the test is expected to fail; that failure is a NEW
finding outside the claim set, reported by the pkg3 fix report, NOT
fixed in this package.
"""
import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HTML = ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html"


def _html() -> str:
    return HTML.read_text(encoding="utf-8")


def _svc_src() -> str:
    src = _html()
    start = src.index("async function refreshServices")
    end = src.index("\n/* ═", start)
    return src[start:end]


def _poll_src() -> str:
    src = _html()
    start = src.index("async function poll(){")
    end = src.index("modelPoll=setInterval(poll,6000)", start)
    return src[start:end]


# ------------------------------------------------------------------ K-15/Q-5
def test_t15_summary_wording_in_code():
    body = _svc_src()
    assert "đầu kiểm tra sức khỏe" in body, body
    assert "dịch vụ'" not in body.replace("đầu kiểm tra sức khỏe", ""), body


def test_t15_api_tile_suffix_present():
    body = _svc_src()
    assert "api (tự kiểm tra)" in body, body


# ------------------------------------------------------------------ K-20
def test_t20_neutral_initialisation_both_surfaces():
    src = _html()
    assert "5/5 dịch vụ" not in src
    header = next(ln for ln in src.splitlines() if 'id="svcTxt"' in ln)
    assert "— đầu kiểm tra sức khỏe" in header, header
    assert 'class="dot ok"' not in header, header
    chip = next(ln for ln in src.splitlines() if 'id="ovSvcTxt"' in ln)
    assert "— đầu kiểm tra sức khỏe" in chip, chip
    assert 'class="dot ok"' not in chip, chip


# ------------------------------------------------------------------ K-22
def test_t22_panel_title_and_prefetch_body():
    src = _html()
    assert "chỉ hiện khi có bất thường" not in src
    assert '<div id="ovAlerts">đang kiểm tra…</div>' in src


# ------------------------------------------------------------------ K-38
def test_t38_lead_line_has_no_invented_percentage():
    src = _html()
    lead = next(ln for ln in src.splitlines() if "việc hay làm" in ln and "taskcard" not in ln)
    assert "~90%" not in lead, lead
    assert "việc hay làm nhất" in lead, lead


# ------------------------------------------------------------------ K-19
def test_t19_cadence_counter_no_second_timer():
    src = _html()
    assert "let SVC_POLL_N" in src
    assert "svcPollTick()" in _poll_src(), "poll must tick the services counter"
    tick_start = src.index("let SVC_POLL_N")
    tick_end = src.index("async function refreshServices", tick_start)
    tick = src[tick_start:tick_end]
    assert "%5" in tick.replace(" ", ""), tick
    assert "setInterval" not in tick, "no independent second timer allowed"
    assert "refreshServices(true)" in tick, tick


# ------------------------------------------------------------------ K-28 static
def test_t28_unit_elements_exist_and_static_label_neutral():
    src = _html()
    assert 'id="ovTpsUnit"' in src
    assert 'id="ovTpsLbl"' in src
    assert 'id="ovTpsAge"' in src
    assert "live embed/rerank throughput" not in src


# ------------------------------------------------------------------ harness
def _run_node(script: str) -> subprocess.CompletedProcess[str]:
    node = shutil.which("node")
    assert node, "node is required for the pkg3 UI vm harness"
    env = dict(os.environ)
    env["TOOLQ_PKG3_SOURCE"] = str(ROOT)
    return subprocess.run(
        [node, str(ROOT / "tests" / script)],
        capture_output=True, text=True, env=env, timeout=120)


def test_fe_pkg3_ui_harness():
    proc = _run_node("test_dashboard_fix_pkg3_ui.js")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "PASS" in proc.stdout, proc.stdout


@pytest.mark.xfail(
    reason="FINDING pkg3 (T-14p, recorded limit of K-14): a /service_health "
           "payload missing one tile shrinks the denominator silently - "
           "header shows full-ok with a green dot and the alerts panel "
           "claims all-stable. Desired behaviour asserted; current code "
           "violates it. Out of pkg3 scope: coordinator/parent decides.",
    strict=False)
def test_t14p_missing_tile_must_not_claim_full_ok():
    proc = _run_node("test_dashboard_fix_pkg3_t14p.js")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "PASS" in proc.stdout, proc.stdout
