"""Pkg5 (K-41, K-43, NB-6, NB-5) static contracts; behaviour is covered
by tests/test_dashboard_fix_pkg5_ui.js (node vm harness, driven from
test_fe_pkg5_ui_harness below), which runs the real loadBrowse /
renderOverview / renderDistill / renderTicker / loadZones / updateTps
slices of the UI file against stub DOM, including the verbatim 60s
gate snippet extracted from poll().
"""
import os
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HTML = ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html"


def _html() -> str:
    return HTML.read_text(encoding="utf-8")


def _slice(src: str, start_marker: str, end_marker: str) -> str:
    start = src.index(start_marker)
    end = src.index(end_marker, start)
    return src[start:end]


def _loadbrowse_src() -> str:
    return _slice(_html(), "async function loadBrowse(){",
                  "/* Fix-P 2026-08-21: bang")


def _overview_src() -> str:
    return _slice(_html(), "function renderOverview(){",
                  "function ovCountsAgeText")


def _poll_src() -> str:
    return _slice(_html(), "async function poll(){",
                  "modelPoll=setInterval(poll,6000)")


# ------------------------------------------------------------------ K-41 gate
def test_k41_gate_no_longer_requires_browse():
    poll = _poll_src()
    assert "cur==='overview'&&BROWSE" not in poll, poll[poll.index("cur==='overview'") - 200:poll.index("cur==='overview'") + 400]
    gate = poll.index("if(cur==='overview')")
    block = poll[gate:gate + 500]
    assert "60000" in block, block
    assert "loadBrowse()" in block, block
    # pkg4's zones attachment rides the SAME (now fixed) gate point
    assert "loadZones()" in block, block


def test_k41_browse_error_state_is_structured():
    src = _html()
    assert "BROWSE_ERR" in src
    body = _loadbrowse_src()
    assert "BROWSE_ERR=true" in body.replace(" ", ""), body
    assert "BROWSE_ERR=false" in body.replace(" ", ""), body


def test_k41_refresh_overview_fresh_handles_error_state():
    body = _slice(_html(), "function refreshOverviewFresh(){",
                  "/* ═════════════════ NHẬP LIỆU")
    assert "BROWSE_ERR" in body, body


# ------------------------------------------------------------------ NB-6
def test_nb6_cache_paint_inside_try():
    body = _loadbrowse_src()
    try_pos = body.index("try{")
    paint_pos = body.index("_stabCacheGet('toolq.cache.browse.v2')")
    assert paint_pos > try_pos, body[:600]
    assert paint_pos > try_pos, body[:600]
    # the inflight slot is released on settle (wrapper finally, guarded
    # by identity so a synchronous settle cannot race the assignment)
    assert "_browseInflight=null" in body.replace(" ", ""), body
    assert "_browseInflight===p" in body.replace(" ", ""), body


# ------------------------------------------------------------------ NB-5
def test_nb5_counts_null_not_coerced_to_zero():
    body = _overview_src()
    assert "c.distilled_points||0" not in body.replace(" ", ""), body
    assert "c.raw_turns||0" not in body.replace(" ", ""), body


# ------------------------------------------------------------------ K-43
def test_k43_poll_catch_marks_the_overview_tab():
    poll = _poll_src()
    # the model-tab status line stays exactly as it was
    assert "dataStatus.textContent='Không tải được trạng thái model: '" in poll, poll[-800:]
    catch = poll.index("dataStatus.textContent='Không tải được trạng thái model: '")
    tail = poll[catch:catch + 700]
    assert "OPS_ERR=true" in tail.replace(" ", ""), tail
    assert "renderDistill" in tail, tail
    assert "renderTicker" in tail, tail


def test_k43_poll_success_clears_error_state():
    poll = _poll_src()
    assert "OPS_ERR=false" in poll.replace(" ", ""), poll[:1500]
    # the silent early return is kept, per plan
    assert "if(!r.ok)return;" in poll.replace(" ", ""), poll[:600]


def test_k43_missing_phase_detection_present():
    poll = _poll_src()
    assert "OPS_INCOMPLETE" in poll, poll[:2000]
    ticker = _slice(_html(), "function renderTicker(", "/* D3 auto-follow")
    assert "OPS_ERR" in ticker, ticker[:800]
    assert "OPS_INCOMPLETE" in ticker, ticker[:800]


def test_k43_distill_respects_ops_error_state():
    body = _slice(_html(), "function renderDistill(){", "function ovQueueText")
    assert "OPS_ERR" in body, body[:1200]


# ------------------------------------------------------------------ harness
def test_fe_pkg5_ui_harness():
    node = shutil.which("node")
    assert node, "node is required for the pkg5 UI vm harness"
    env = dict(os.environ)
    env["TOOLQ_PKG5_SOURCE"] = str(ROOT)
    proc = subprocess.run(
        [node, str(ROOT / "tests" / "test_dashboard_fix_pkg5_ui.js")],
        capture_output=True, text=True, env=env, timeout=120,
        encoding="utf-8", errors="replace")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "PASS" in proc.stdout, proc.stdout
