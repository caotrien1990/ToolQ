"""Sprint 1 (museR fix ToolQ clusters A+B+C, 2026-10-29): source guards for the
overview / zones / browse / diagnostics UI fixes (findings B9, B12b, B6-UI, B2-UI).

Why these tests exist:
  * B9: the overview foot labelled "chờ chắt lọc" printed the TOTAL raw turns
    (counts.raw_turns) instead of the pending figure the distill bar computes.
    The foot must bind TQ.pend — the single numeric computation — never the total.
  * B12b: loadZones/loadBrowse painted and cached ANY ok envelope, including
    errored/empty publisher snapshots, wiping the last-good lists. The
    snapDecision guard (errors[] + snapshot.stale + anomalous emptiness) is the
    only sanctioned gate, the zones cache stores the full response object, and
    the browse cache key is rotated so pre-fix poisoned entries are abandoned.
  * B6 (UI half): the diagnostics loop used the literal `false` both for a
    thrown error and a measured negative, rendering both "✕ lỗi"; the P5 row
    printed "reason=?" for a field P5 payloads do not carry.
  * B2 (UI half): zone cards rendered no delete control although
    POST /zone/delete exists.
  * C-2 negative invariant: no UI code keys behavior on the publisher
    diagnostics status literal. Scoped per the Sprint-1 G1 finding: the token
    `degraded` legitimately appears elsewhere as DISPLAY of other payloads'
    fields (observability degraded[] reasons, provenance flags) — what must
    not exist is (a) any use inside the diagnostics loop outside its
    warn-regex, and (b) any equality comparison against the literal anywhere.
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HTML = ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html"


def _html() -> str:
    return HTML.read_text(encoding="utf-8")


def _body(text: str, anchor: str) -> str:
    """Slice from `anchor` to the next top-level function declaration."""
    start = text.index(anchor)
    nxt = re.compile(r"\n(?:async )?function ").search(text, start + len(anchor))
    return text[start:nxt.start()] if nxt else text[start:]


# ── B9 ──────────────────────────────────────────────────────────────────────

def test_b9_foot_label_unchanged():
    assert 'chờ chắt lọc: <b id="ovRaw2">' in _html()


def test_b9_ovraw2_binds_tq_pend_not_the_total():
    text = _html()
    for line in text.splitlines():
        if "ovRaw2" in line and "textContent" in line:
            assert "c.raw_turns" not in line, line
            # Goi 2 (Q-2): every direct #ovRaw2 paint goes through the
            # shared ovQueueText() helper -- no site formats TQ.pend alone.
            assert "ovQueueText()" in line, line
    helper = _body(text, "function ovQueueText(){")
    assert "typeof TQ.pend==='number'" in helper
    assert "nf(TQ.pend)" in helper


def test_b9_pend_computed_once_in_render_distill_with_clamp():
    distill = _body(_html(), "function renderDistill(){")
    # Goi 2 (Q-2, supersedes the 20261029 clamp): TQ.pend is the backend
    # queue_count -- the FE must never re-derive it by subtracting again.
    assert "Math.max(d.total_raw-d.distilled,0)" not in distill
    assert "d.queue_count" in distill
    assert "TQ.pend=qNum" in distill
    # OBS-A: the no-data else branch must also reset the figure.
    assert "TQ.pend=null" in distill


# ── B12b ────────────────────────────────────────────────────────────────────

def test_b12b_snapdecision_exists_and_keys_only_on_errors_and_stale():
    text = _html()
    assert "function snapDecision(r,incomingEmpty,currentCount)" in text
    helper = _body(text, "function snapDecision(")
    assert "r.errors" in helper and "r.snapshot" in helper and "stale" in helper
    # contract C-1: never the hard-coded partial/degraded flags
    assert "partial" not in helper and "degraded" not in helper


def test_b12b_both_loaders_consult_snapdecision():
    text = _html()
    zones = _body(text, "async function loadZones(){")
    assert zones.count("snapDecision(") >= 1
    browse = _body(text, "async function loadBrowse(){")
    # two consultations: lists + counts
    assert browse.count("snapDecision(") >= 2


def test_b12b_zones_cache_stores_the_response_object():
    text = _html()
    assert "_stabCacheSet('toolq.cache.zones',r)" in text
    assert "_stabCacheSet('toolq.cache.zones',r.zones||[])" not in text
    # read site tests the object's zones array (legacy bare arrays read as null)
    assert "Array.isArray(c.zones)" in text


def test_b12b_browse_cache_key_rotated_and_paint_gated():
    text = _html()
    assert text.count("'toolq.cache.browse.v2'") >= 2  # get + set
    assert not re.search(r"toolq\.cache\.browse(?!\.v2)", text)
    browse = _body(text, "async function loadBrowse(){")
    paint_at = browse.index("cached")
    gate = browse[paint_at:paint_at + 700]
    # the cached envelope is installed only if it passes the lists test
    assert "cached.errors" in gate and "cached.recent_raw_turns" in gate


def test_b12b_error_toasts_distinguish_kept_vs_unverified():
    text = _html()
    assert "snapshot lỗi pha — giữ danh sách cũ" in text
    assert "snapshot lỗi pha — danh sách chưa xác minh" in text


# ── B6 (UI half) ────────────────────────────────────────────────────────────

def test_b6_throw_sentinel_distinct_from_measured_false():
    text = _html()
    assert "const THREW={}" in text
    assert "catch(e){v=THREW}" in text
    assert "v===THREW" in text and "✕ lỗi" in text
    assert "v===false" in text and "✕ không đạt" in text


def test_b6_reason_placeholder_cannot_be_produced():
    text = _html()
    assert "p.reason||'?'" not in text
    assert "'reason='+(p.reason" not in text
    diag = text[text.index("name:'P5 /ops_progress'") - 200:text.index("name:'P5 /ops_progress'") + 800]
    assert "typeof p.reason==='string'" in diag


def test_b6_maintenance_row_drops_reason_entirely():
    text = _html()
    row = text[text.index("name:'DB bảo trì"):text.index("name:'P5 /ops_progress'")]
    assert "r.reason" not in row


# ── B2 (UI half) ────────────────────────────────────────────────────────────

def test_b2_delete_button_in_card_template_bound_inside_render_zones():
    text = _html()
    zones = _body(text, "function renderZones(){")
    assert 'data-delzone="' in zones and "esc(z.name)" in zones
    # binding sits inside renderZones, after the innerHTML assignment
    assert zones.index("[data-delzone]") > zones.index("innerHTML")
    assert "TQ.api.post('/zone/delete'" in zones
    assert "confirm(" in zones


# ── C-2 negative invariant (scoped per Sprint-1 G1 finding) ────────────────

def test_c2_no_equality_keying_on_the_status_literal():
    assert not re.search(r"={2,3}\s*['\"]degraded['\"]", _html())


def test_c2_diag_loop_mentions_degraded_only_in_its_warn_regex():
    text = _html()
    # the diagnostics loop is the `for(const r of rows)` whose body shows
    # 'đang đo…'; it ends where refreshServices(false) is called after it.
    starts = [m.start() for m in re.finditer(re.escape("for(const r of rows){"), text)]
    at = next(s for s in starts if "đang đo" in text[s:s + 300])
    window = text[at:text.index("refreshServices(false);", at)]
    for line in window.splitlines():
        if "degraded" in line:
            assert "STALL|" in line, line
