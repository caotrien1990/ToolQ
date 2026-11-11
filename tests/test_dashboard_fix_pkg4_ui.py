"""Pkg4 (K-25, K-24, K-12 per Q-4, K-44, K-26 per Q-6=B) static
contracts; behaviour is covered by tests/test_dashboard_fix_pkg4_ui.js
(node vm harness, driven from test_fe_pkg4_ui_harness below), which
runs the real renderTicker / renderOverview / loadZones slices of the
UI file against stub DOM, and by the BE suites
test_dashboard_fix_pkg4_p5.py / test_dashboard_fix_pkg4_zones_be.py.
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


def _ticker_src() -> str:
    return _slice(_html(), "function renderTicker(", "/* D3 auto-follow")


def _overview_src() -> str:
    return _slice(_html(), "function renderOverview(){",
                  "function ovCountsAgeText")


def _loadzones_src() -> str:
    return _slice(_html(), "async function loadZones(){",
                  "function renderZones()")


def _poll_src() -> str:
    return _slice(_html(), "async function poll(){",
                  "modelPoll=setInterval(poll,6000)")


# ------------------------------------------------------------------ K-26
def test_k26_chip_removed_other_0412_untouched():
    src = _html()
    assert "QNight · lịch 04:12" not in src
    # Residual (b) of Q-6, closed by pkgc-b: the five other hard-coded
    # 04:12 sites Q-6 recorded as OUT of scope for this package have
    # since been removed by the follow-up lane, so the count is now 0
    # (full contract: tests/test_dashboard_fix_pkgc_b_no_0412.py). The
    # old == 5 assertion pinned the fabricated time as expected
    # behaviour and is superseded for that reason.
    assert src.count("04:12") == 0, src.count("04:12")


# ------------------------------------------------------------------ K-12
def test_k12_label_is_count_not_activity():
    src = _html()
    label_lines = [ln for ln in src.splitlines() if 'class="lbl lz"' in ln]
    zone_label = [ln for ln in label_lines if "ovZones" not in ln
                  and ("vùng" in ln or "kho" in ln)]
    assert any("số vùng trong kho" in ln for ln in label_lines), label_lines
    assert not any("vùng đang hoạt động" in ln for ln in label_lines), zone_label


def test_k12_no_fraction_and_unknown_initial_value():
    src = _html()
    assert "'/ '+TQ.zones.length" not in src  # the old N/N fraction
    assert '"/ "+' not in _overview_src()
    zones_el = next(ln for ln in src.splitlines() if 'id="ovZones"' in ln)
    assert ">—<" in zones_el, zones_el  # unknown, not a fabricated 0
    assert '<small id="zFoot"></small>' in zones_el, zones_el


def test_k12_overview_gated_on_zones_computed():
    body = _overview_src()
    assert "zonesComputed" in body, body
    assert "chưa có vùng nào" in body, body
    assert "(cached)" in body, body


def test_k12_tq_state_defaults_unknown():
    src = _html()
    tq_line = next(ln for ln in src.splitlines()
                   if ln.strip().startswith("const TQ={"))
    assert "zonesComputed:false" in tq_line.replace(" ", ""), tq_line
    assert "zonesStale:false" in tq_line.replace(" ", ""), tq_line
    assert "zonesCached:false" in tq_line.replace(" ", ""), tq_line


def test_k12_zones_refresh_rides_the_60s_browse_gate():
    """K-12 freshness: loadZones is attached at the SAME 60s point of
    the ops poll where browse is reloaded. NOTE (pkg4 report): the
    gate condition itself (cur==='overview' && BROWSE) is K-41's,
    fixed by package 5 -- this package only attaches at that point."""
    poll = _poll_src()
    gate = poll.index("if(cur==='overview')")
    block = poll[gate:gate + 400]
    assert "60000" in block, block
    assert "loadBrowse()" in block, block
    assert "loadZones()" in block, block


# ------------------------------------------------------------------ K-25/K-24
def test_k25_ticker_trusts_display_running_for_p5():
    body = _ticker_src()
    assert "display_running" in body, body
    assert "p5" in body, body


def test_k24_ticker_suffix_present():
    body = _ticker_src()
    assert "tác vụ nữa" in body, body


# ------------------------------------------------------------------ K-44
def test_k44_loadzones_marks_stale_at_card_state():
    body = _loadzones_src()
    # both the catch branch and the degraded keep-old branch mark the
    # card state (toast remains only as a secondary signal)
    assert body.count("zonesStale=true") >= 2, body
    assert "zones_computed" in body, body
    assert "zonesCached=true" in body.replace(" ", ""), body


# ------------------------------------------------------------------ harness
def test_fe_pkg4_ui_harness():
    node = shutil.which("node")
    assert node, "node is required for the pkg4 UI vm harness"
    env = dict(os.environ)
    env["TOOLQ_PKG4_SOURCE"] = str(ROOT)
    proc = subprocess.run(
        [node, str(ROOT / "tests" / "test_dashboard_fix_pkg4_ui.js")],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        env=env, timeout=120)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "PASS" in proc.stdout, proc.stdout
