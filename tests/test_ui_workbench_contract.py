"""DA GO 2026-08-21 (Fix-ZB) - thay the boi tests/test_ui_v7_contract.py.

11 test duoi day canh bo UI workbench cu: bin/toolq_ui/{tokens.css,workbench.css,
workbench.js} cong _BROWSE_HTML nhung trong bin/clm_librarian_api.py va route
/dashboard. Bo do da duoc go CO CHU DICH ngay 2026-08-19: UI duy nhat cua ToolQ
bay gio la toolQ_UI/Qwen_html_*.html, serve qua Handler._serve_ui_v7() tai /,
/ui, /ui/v7 (xem clm_librarian_api.py, comment tai dong 2232).

Vi vay ca 11 do 100%: chung canh file khong con ton tai (path.is_file(),
CSS.read_text(), 'id="askTarget"' in source...) - canh mot bo da go, khong phai
canh loi thuc. Gan het assert cu la grep chuoi trong source, dung kieu tung pass
25/25 tren code tra 'no such column' (feedback-verify-behavior-not-strings).

Skip ca module thay vi xoa: giu nguyen lich su + doi chieu duoc neu bo workbench
duoc dung lai. Ban thay the kiem HANH VI - goi that vao _serve_ui_v7()/do_GET()
va so voi asset that dang serve.
"""
from pathlib import Path

import pytest

pytestmark = pytest.mark.skip(
    reason="UI workbench cu (bin/toolq_ui + /dashboard) da go 2026-08-19; "
           "contract hien hanh o tests/test_ui_v7_contract.py")

ROOT = Path(__file__).resolve().parents[1]
API = ROOT / "bin" / "clm_librarian_api.py"
UI = ROOT / "bin" / "toolq_ui"
TOKENS = UI / "tokens.css"
CSS = UI / "workbench.css"
JS = UI / "workbench.js"


def test_workbench_assets_exist_and_are_nonempty():
    for path in (TOKENS, CSS, JS):
        assert path.is_file(), path
        assert path.stat().st_size > 1000, path


def test_design_system_rejects_known_slop_patterns():
    css = CSS.read_text(encoding="utf-8").lower()
    tokens = TOKENS.read_text(encoding="utf-8").lower()
    # FixQ-2625 (ISSUE-05): gradients are an intentional part of Anh's workbench
    # design (the oklch accent/backdrop system in workbench.css, in place since
    # 2026-07-26). This lint was written 12 days later and banned them wholesale,
    # so it failed against a UI that is working as designed. The remaining
    # patterns stay banned — they are genuine slop, not design choices.
    for banned in (
        "backdrop-filter",
        "transition: all",
        "transition-all",
        "z-index: 9999",
    ):
        assert banned not in css
    assert "--color-accent-ink" in tokens
    assert "--control-height: 2.75rem" in tokens
    assert "prefers-reduced-motion" in css
    assert "overflow-x:clip" in css.replace(" ", "")
    assert ":focus-visible" in css


def test_workbench_js_keeps_every_backend_panel_contract():
    js = JS.read_text(encoding="utf-8")
    for workspace in ("memory", "explore", "ingest", "operations"):
        assert workspace in js
    for panel in (
        "ask", "recall", "graph3d", "dist", "raws", "filter", "activity",
        "gpu", "qnight", "addmem", "ingest", "igstatus", "zones",
        "createzone", "watched",
    ):
        assert f'{panel}:' in js or f'"{panel}"' in js
    for field in ("askQ", "q", "g3q", "fpQuery", "mbody", "igPath", "zName", "wPath"):
        assert field in js
    assert 'aria-live' in js
    assert 'aria-current' in js
    assert "annotateTables" in js
    assert "—" not in js
    assert "–" not in js


def test_accepted_review_uses_route_and_unlimited_total():
    source = API.read_text(encoding="utf-8")
    assert "post('/review_list',{accepted_only:true,limit:100})" in source
    assert "d.counts.applied" in source
    assert "total=d.counts&&Number.isFinite" in source


def test_embedded_page_wires_assets_and_removes_scroll_hijack():
    source = API.read_text(encoding="utf-8")
    assert "/assets/toolq-ui/tokens.css" in source
    assert "/assets/toolq-ui/workbench.css" in source
    assert "/assets/toolq-ui/workbench.js" in source
    assert "_UI_ASSET_ROOT" in source
    assert "page scroll chaining + smooth inertia" not in source
    assert "document.addEventListener('wheel'" not in source


def test_page_has_task_navigation_and_accessible_status_shell():
    source = API.read_text(encoding="utf-8")
    assert 'class="workspace-nav"' in source
    assert 'id="workspace-main"' in source
    assert 'id="workspaceTitle"' in source
    assert 'aria-live="polite"' in source
    assert 'id="systemMenu"' in source


def test_page_eliminates_legacy_visual_debt():
    source = API.read_text(encoding="utf-8")
    # The rule is "no static styling bypassing the token system", not "no style attribute".
    # A blanket `style="` ban also outlawed the four legitimate runtime bindings (two
    # progress widths, two zone colours), which is why this test sat red. Those are now
    # CSS custom properties whose actual rules live in workbench.css, so tighten the
    # assertion to what the rule means: reject any inline style that is NOT a custom
    # property. `style="width:42%"` still fails; `style="--pct:42%"` is a token binding.
    import re as _re
    _static_inline = _re.findall(r'style="(?!--)[^"]*"', source)
    assert not _static_inline, (
        "static inline styles bypass the design tokens: %r" % (_static_inline[:5],))
    assert "alert(" not in source
    assert "mermaid.min.js" not in source
    assert "<thead><tr>" in source
    assert 'role="application"' in source
    assert "G3REDUCED" in source
    assert "--color-graph-source" in TOKENS.read_text(encoding="utf-8")


def test_mobile_navigation_and_table_labels_are_explicit():
    css = CSS.read_text(encoding="utf-8").lower().replace(" ", "")
    js = JS.read_text(encoding="utf-8")
    assert "grid-template-columns:repeat(2,minmax(0,1fr))" in css
    assert "#modebadge,#rundot,#globalrefresh{display:none!important}" in css
    assert "#modebadge,#rundot,#globalrefresh{display:inline-flex!important}" not in css
    assert 'const headerRow=' in js
    for label in ("Chủ đề", "Nội dung", "Độ tin cậy", "Phiên", "Trạng thái"):
        assert label in js


def test_hallmark_input_and_graph_accessibility_contracts():
    css = CSS.read_text(encoding="utf-8")
    tokens = TOKENS.read_text(encoding="utf-8")
    js = JS.read_text(encoding="utf-8")
    source = API.read_text(encoding="utf-8")
    first_line = css.splitlines()[0]
    assert "Hallmark · macrostructure: Workbench" in first_line
    assert "pre-emit critique:" in first_line
    assert "--space-3xs: 0.25rem" in tokens
    assert "--delay-tooltip: 800ms" in tokens
    assert ".field__feedback" in css and "min-block-size:1lh" in css
    assert "ensureFieldFeedback" in js
    assert 'wrapper=document.createElement("div")' in js
    assert "label.htmlFor=id" in js
    assert "function _g3keyboard" in source
    assert "aria-keyshortcuts=" in source
    assert "aria-roledescription=" in source
    assert "graph-tooltip__content" in source
    assert "graph-tooltip-reveal" in css
    assert "Memory workbench" not in source
    assert "Không gian trí nhớ" in source
    assert "nguồn ghi:" in source
    assert "translateZoneOptions" in js
    assert "MutationObserver" in js
    assert 'id="g3limit" type="number" value="60"' in source
    assert "zoomToFit(G3REDUCED?0:400,48)" in source
    assert "M.validateFields=function" in js
    for fields in (
        "['askQ','askK']", "['g3limit']", "['mbody']",
        "['igPath','igContent','igMaxMb']", "['igJob']",
        "['zName','zRank']", "['wZone','wPath','wTtl']",
    ):
        assert f"validateFields({fields})" in source
    assert 'id="srv-update" aria-hidden="true"' in source
    assert '["counts","srv-update"' not in js
    assert "@1/dist/" not in source
    for pinned in ("force-graph@1.51.4", "3d-force-graph@1.80.0", "https://unpkg.com/"):
        assert pinned in source


def test_ask_ui_exposes_librarian_and_independent_model_slot():
    source = API.read_text(encoding="utf-8")
    assert 'id="askTarget"' in source
    assert 'value="qnight" selected' in source
    assert 'value="qsleep"' in source
    assert 'Th&#7911; th&#432; / pre_search' in source
    assert "model_target:target" in source
    assert "loadAskRoute()" in source
    assert "askCcModel" not in source


def test_backend_switch_renders_structured_api_errors_readably():
    source = API.read_text(encoding="utf-8")
    assert "function errorText(d,fallback)" in source
    assert "e.message||e.code" in source
    assert "esc(errorText(d,'không rõ lỗi'))" in source
