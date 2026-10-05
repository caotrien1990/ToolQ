"""UI cold-start regressions; Chromium intercepts ALL traffic, never reaches ToolQ DB."""
import json
from pathlib import Path

import pytest
playwright_sync_api = pytest.importorskip(
    "playwright.sync_api",
    reason="playwright is required for browser UI tests",
)
Error = playwright_sync_api.Error
expect = playwright_sync_api.expect
sync_playwright = playwright_sync_api.sync_playwright

ROOT = Path(__file__).resolve().parents[1]
UI = ROOT / "toolQ_UI/Qwen_html_20260819_council.html"
TABS = ["overview","ask","graph","ingest","recent","model","night","coverage",
        "distill","trace","provenance","diag","gpu","zones","watch","provider","backend","danger"]

@pytest.fixture(scope="module")
def browser():
    with sync_playwright() as p:
        b = p.chromium.launch(headless=True)
        yield b
        b.close()

@pytest.fixture
def ui(browser):
    context = browser.new_context(reduced_motion="reduce")
    page = context.new_page()
    errors, calls, held = [], [], []
    control = {"fail": set(), "hold": set(), "prefs": None}
    html = UI.read_text(encoding="utf-8")
    data = {
        "/ask_pref": {"ok":True,"last_backend":"api","api_model":"test-model","cli_model":""},
        "/qagent_models": {"ok":True,"models":["test-model"]},
        "/qagent_status": {"ok":True,"readiness":"ready","provider":{"configured":True,"base_url":"https://example.invalid/v1"}},
        "/qnight_backend": {"ok":True,"backend":"local","model_id":"test-model"},
        "/browse": {"ok":True,"counts":{"distilled_points":1,"raw_turns":2},"recent_distilled":[{"id":1,"subject":"fixture point","zone":"TEST"}],"recent_raw_turns":[]},
        "/zone/list": {"ok":True,"zones":[{"name":"TEST","description":"fixture zone","raw_turns_alive":2}]},
        "/ui/watched": {"ok":True,"folders":[{"path":"fixture-folder","zone":"TEST","recursive":True}]},
        "/service_health": {"ok":True,"services":{"qwen":{"ok":True,"model":"test"}}},
        "/ops_mode_status": {"ok":True,"state":{"mode":"low","source":"fixture"},"llama_alive":False},
        "/graph3d": {"ok":True,"nodes":[],"edges":[]},
    }
    def route(r):
        from urllib.parse import urlsplit
        path = urlsplit(r.request.url).path
        if r.request.resource_type == "document":
            r.fulfill(status=200,content_type="text/html",body=html)
            return
        calls.append((path,r.request.method,r.request.post_data))
        if path in control["hold"]:
            held.append((path,r))
        elif path in control["fail"]:
            r.fulfill(status=503,json={"ok":False,"error":"fixture unavailable"})
        else:
            r.fulfill(status=200,json=data.get(path,{"ok":True}))
    context.route("**/*",route)
    page.on("pageerror",lambda e:errors.append(str(e)))
    yield page,control,errors,calls,held,data
    # Finish deliberately held requests before closing the test context.
    for _,request_route in held:
        try:
            request_route.abort()
        except Error:
            pass  # A test may already have fulfilled this request.
    context.unroute_all(behavior="wait")
    context.close()

@pytest.mark.parametrize("tab",TABS)
def test_every_tab_cold_reload_and_navigation(ui,tab):
    page,_,errors,*_ = ui
    page.goto("http://toolq.invalid/#/"+tab)
    page.reload()
    expect(page.locator(".page.on")).to_have_attribute("id","pg-"+tab)
    expect(page.locator("#rail a.act")).to_have_attribute("data-go",tab)
    expect(page.locator("#pg-"+tab)).to_have_css("opacity","1")
    page.locator('#rail a[data-go="ask"]').click()
    page.locator('#askTabs button[data-atab="kw"]').click()
    expect(page.locator("#askPaneKw")).to_be_visible()
    expect(page.locator("#askPaneChat")).to_be_hidden()
    assert not errors, errors

@pytest.mark.parametrize("raw",["null","[]","42",'"text"',"false","{broken"])
def test_invalid_stored_preferences_do_not_abort_boot(ui,raw):
    page,_,errors,*_ = ui
    page.add_init_script("localStorage.setItem('toolq.prefs',"+json.dumps(raw)+")")
    page.goto("http://toolq.invalid/#/backend")
    expect(page.locator(".page.on")).to_have_attribute("id","pg-backend")
    page.locator("#rmTgl").click()
    assert page.evaluate("JSON.parse(localStorage.getItem('toolq.prefs')).rm") is True
    assert not errors,errors

def test_hash_back_to_empty_returns_overview(ui):
    page,_,errors,*_ = ui
    page.goto("http://toolq.invalid/")
    page.locator('#rail a[data-go="ask"]').click()
    page.go_back()
    expect(page.locator(".page.on")).to_have_attribute("id","pg-overview")
    assert not errors,errors

def test_model_pref_visible_without_waiting_for_catalog(ui):
    page,c,errors,_,held,_ = ui
    c["hold"].add("/qagent_models")
    page.goto("http://toolq.invalid/#/ask")
    expect(page.locator("#askBackendSel")).to_have_value("api")
    expect(page.locator("#askModelIn")).to_be_visible(timeout=1500)
    expect(page.locator("#askModelIn")).to_have_value("test-model")
    assert not errors,errors

def test_provider_status_visible_without_waiting_for_catalog(ui):
    page,c,errors,_,held,_ = ui
    c["hold"].add("/qagent_models")
    page.goto("http://toolq.invalid/#/provider")
    expect(page.locator("#ltHost")).to_have_value("https://example.invalid/v1",timeout=1500)
    expect(page.locator("#provSlots")).to_contain_text("test-model")
    assert not errors,errors

@pytest.mark.parametrize("path,tab,selector,expected",[
    ("/browse","recent","#rBody","fixture point"),
    ("/zone/list","zones","#zoneCards","fixture zone"),
    ("/ui/watched","watch","#wRows","fixture-folder"),
    ("/qagent_status","provider","#provState","ready"),
])
def test_failed_initial_load_recovers_on_tab_reentry(ui,path,tab,selector,expected):
    page,c,errors,calls,_,_ = ui
    c["fail"].add(path)
    page.goto("http://toolq.invalid/#/"+tab)
    page.wait_for_function("document.querySelector('#toasts').textContent.includes('fixture unavailable')")
    c["fail"].clear()
    page.locator('#rail a[data-go="backend"]').click()
    page.locator('#rail a[data-go="'+tab+'"]').click()
    expect(page.locator(selector)).to_contain_text(expected,timeout=1500)
    assert not errors,errors

def test_optional_effect_failure_does_not_block_boot(ui):
    page,_,errors,*_ = ui
    page.add_init_script("""{
        const original=Element.prototype.addEventListener;
        let injected=false;
        Element.prototype.addEventListener=function(t,...args){
            if(t==='mousemove'&&!injected){injected=true;throw new Error('fixture effect failure')}
            return original.call(this,t,...args)
        };
    }""")
    page.goto("http://toolq.invalid/#/recent")
    expect(page.locator(".page.on")).to_have_attribute("id","pg-recent")
    expect(page.locator("#rBody")).to_contain_text("fixture point")
    expect(page.locator('[role="alert"]')).to_contain_text("fixture effect failure")
    assert not errors,errors


def test_reduced_motion_still_loads_model_data(ui):
    page,_,errors,*_ = ui
    page.goto("http://toolq.invalid/#/model")
    page.wait_for_function("LAST_OPS!==null",timeout=1500)
    assert not errors,errors

def test_reduced_motion_still_paints_graph(ui):
    page,_,errors,*_ = ui
    page.goto("http://toolq.invalid/#/graph")
    page.wait_for_function("""()=>{
        const c=document.querySelector('#gcv');
        return c.width>0&&c.height>0&&c.getContext('2d').getImageData(0,0,c.width,c.height).data.some((v,i)=>i%4===3&&v>0)
    }""",timeout=1500)
    assert not errors,errors

def test_slow_model_poll_has_one_inflight_request(ui):
    page,c,errors,calls,held,_ = ui
    page.emulate_media(reduced_motion="no-preference")
    c["hold"].add("/ops_progress")
    page.clock.install()
    page.goto("http://toolq.invalid/#/model")
    page.wait_for_function("true")
    page.clock.fast_forward(19000)
    page.wait_for_timeout(50)
    assert sum(path=="/ops_progress" for path,_,_ in calls)==1,calls
    assert not errors,errors

def test_late_saved_preferences_do_not_override_user_choice(ui):
    page,c,errors,_,held,data = ui
    c["hold"].add("/ask_pref")
    page.goto("http://toolq.invalid/#/ask")
    page.locator("#askBackendSel").select_option("cli")
    page.locator("#askModelIn").fill("user-model")
    # Reply to the initial GET only; the explicit save remains pending.
    for path,route in held:
        if path=="/ask_pref" and route.request.method=="GET":
            route.fulfill(status=200,json=data[path])
            break
    page.wait_for_timeout(100)
    expect(page.locator("#askBackendSel")).to_have_value("cli")
    expect(page.locator("#askModelIn")).to_have_value("user-model")
    assert not errors,errors


def test_provider_unsaved_form_survives_tab_reentry(ui):
    page,_,errors,*_ = ui
    page.goto("http://toolq.invalid/#/provider")
    expect(page.locator("#ltHost")).to_have_value("https://example.invalid/v1")
    expect(page.locator("#provModelIn")).to_have_value("test-model")
    page.locator("#ltHost").fill("https://draft.invalid/v1")
    page.locator("#provModelIn").fill("draft-model")
    page.locator('#rail a[data-go="backend"]').click()
    page.locator('#rail a[data-go="provider"]').click()
    page.wait_for_timeout(150)
    expect(page.locator("#ltHost")).to_have_value("https://draft.invalid/v1")
    expect(page.locator("#provModelIn")).to_have_value("draft-model")
    assert not errors,errors
