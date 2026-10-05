"""Populated graph interaction regressions. Every request intercepted by ui fixture."""
import json

import pytest
expect = pytest.importorskip("playwright.sync_api").expect

from test_ui_cold_start_browser import browser, ui  # noqa: F401

GRAPH = {
    "ok": True,
    "nodes": [
        {"id":"a","group":"dp","label":"Alpha","zone":"A"},
        {"id":"b","group":"raw","label":"Beta","zone":"B"},
        {"id":"c","group":"rc","label":"Gamma","zone":"A"},
    ],
    "links": [{"source":"a","target":"b"},{"source":"a","target":"c"}],
    "counts":{"raw":1,"dp":1,"rc":1},
}
# Capture actual canvas node positions; no test-only source branches or private state.
CAPTURE = """{
  const original=CanvasRenderingContext2D.prototype.arc;
  const clear=CanvasRenderingContext2D.prototype.clearRect;
  window.graphFrames=0;window.graphArcs=[];
  CanvasRenderingContext2D.prototype.clearRect=function(...args){
    if(this.canvas.id==='gcv'){window.graphFrames++;window.graphArcs=[]}
    return clear.apply(this,args);
  };
  CanvasRenderingContext2D.prototype.arc=function(...args){
    if(this.canvas.id==='gcv')window.graphArcs.push(args.slice(0,3));
    return original.apply(this,args);
  };
}"""

def open_graph(ui, reduced="no-preference", graph=None):
    page,c,errors,calls,held,data=ui
    data["/graph3d"]=graph or GRAPH
    page.emulate_media(reduced_motion=reduced)
    page.add_init_script(CAPTURE)
    page.goto("http://toolq.invalid/#/graph")
    page.wait_for_function("window.graphArcs.length>=3")
    return page

def positions(page):
    return page.evaluate("window.graphArcs.map(a=>a.slice(0,2))")

def changed(a,b):
    return any(abs(x-y)>0.001 for p,q in zip(a,b) for x,y in zip(p,q))

def test_auto_rotation_continues_after_physics_settles(ui):
    page=open_graph(ui)
    # Pinned zone hubs isolate camera motion from continuing node physics.
    def hubs():
        return page.evaluate("""window.graphArcs.filter((a,i,x)=>
          i>0&&a[0]===x[i-1][0]&&a[1]===x[i-1][1]).map(a=>a.slice(0,2))""")
    page.clock.install()
    a=hubs()
    assert len(a)==2,a
    page.clock.run_for(4000)
    assert changed(a,hubs()),(a,hubs())
    expect(page.locator("#gPhysTgl")).to_have_class("icobtn on")
    expect(page.locator("#gAuto")).to_have_class("icobtn on")
    assert not ui[2],ui[2]

def test_reduced_motion_controls_report_paused_and_explicit_play_works(ui):
    ui[0].clock.install()
    page=open_graph(ui,"reduce")
    expect(page.locator("#gAuto")).to_have_attribute("aria-pressed","true")
    expect(page.locator("#gPhysTgl")).to_have_attribute("aria-pressed","true")
    page.locator("#gAuto").click()
    page.locator("#gPhysTgl").click()
    expect(page.locator("#gPhysTgl")).to_have_attribute("aria-pressed","false")
    a=positions(page)
    page.wait_for_timeout(100)
    assert not changed(a,positions(page))
    page.locator("#gAuto").click()
    # Clock installed before input events so performance timestamps share one origin.
    page.clock.run_for(4000)
    assert changed(a,positions(page))
    expect(page.locator("#gAuto")).to_have_attribute("aria-pressed","true")
    assert not ui[2],ui[2]

def test_graph_pause_drag_zoom_reset_and_tab_reentry(ui):
    page=open_graph(ui,"reduce")
    page.locator("#gAuto").click()
    page.locator("#gPhysTgl").click()
    page.locator("#gReset").click()
    page.wait_for_timeout(60)
    a=positions(page)
    page.locator("#gcv").hover()
    page.mouse.wheel(0,-200)
    page.wait_for_timeout(100)
    assert changed(a,positions(page))
    page.locator("#gReset").click()
    page.wait_for_timeout(100)
    reset=positions(page)
    assert all(abs(x-y)<0.001 for p,q in zip(a,reset) for x,y in zip(p,q))
    box=page.locator("#gcv").bounding_box()
    page.mouse.move(box["x"]+20,box["y"]+box["height"]-20)
    page.mouse.down()
    page.mouse.move(box["x"]+100,box["y"]+box["height"]-50,steps=4)
    page.mouse.up()
    page.wait_for_timeout(100)
    assert changed(reset,positions(page))
    page.locator('#rail a[data-go="recent"]').click()
    stopped=page.evaluate("window.graphFrames")
    page.wait_for_timeout(100)
    assert page.evaluate("window.graphFrames")==stopped
    page.locator('#rail a[data-go="graph"]').click()
    page.wait_for_function("(n)=>window.graphFrames>n",arg=stopped)
    assert not ui[2],ui[2]

def test_numeric_labels_do_not_terminate_render_loop(ui):
    graph=json.loads(json.dumps(GRAPH))
    graph["nodes"][0]["label"]=123
    graph["nodes"][1]["meta"]=456
    page=open_graph(ui,graph=graph)
    page.locator("#gLab").click()
    page.wait_for_timeout(100)
    before=page.evaluate("window.graphFrames")
    page.wait_for_timeout(100)
    assert page.evaluate("window.graphFrames")>before
    assert not ui[2],ui[2]

def test_search_enter_sends_new_query_after_initial_load(ui):
    page=open_graph(ui)
    page.locator("#gSearch").fill("needle")
    page.locator("#gSearch").press("Enter")
    page.wait_for_timeout(150)
    requests=[json.loads(body) for path,_,body in ui[3] if path=="/graph3d"]
    assert requests[-1].get("query")=="needle",requests
    assert not ui[2],ui[2]

def test_explicit_physics_can_start_and_stop_under_reduced_motion(ui):
    page=open_graph(ui,"reduce")
    page.locator("#gAuto").click()
    page.locator("#gPhysTgl").click()
    page.wait_for_timeout(60)
    a=positions(page)
    page.locator("#gPhysTgl").click()
    page.wait_for_timeout(150)
    expect(page.locator("#gPhysTgl")).to_have_attribute("aria-pressed","true")
    assert changed(a,positions(page))
    page.locator("#gPhysTgl").click()
    expect(page.locator("#gPhysTgl")).to_have_attribute("aria-pressed","false")
    a=positions(page)
    page.wait_for_timeout(100)
    assert not changed(a,positions(page))
    assert not ui[2],ui[2]

def test_graph_error_is_visible_and_refresh_recovers(ui):
    page,c,errors,_,_,data=ui
    data["/graph3d"]=GRAPH
    c["fail"].add("/graph3d")
    page.goto("http://toolq.invalid/#/graph")
    expect(page.locator("#gStatus")).to_contain_text("fixture unavailable")
    c["fail"].clear()
    page.locator("#gRefresh").click()
    expect(page.locator("#gN")).to_have_text("3")
    expect(page.locator("#gStatus")).not_to_contain_text("fixture unavailable")
    assert not errors,errors

@pytest.mark.parametrize("gesture",["middle","shift"])
def test_pan_moves_every_node_equally_and_releases_outside(ui,gesture):
    page=open_graph(ui)
    page.locator("#gAuto").click()
    page.locator("#gPhysTgl").click()
    page.wait_for_timeout(60)
    box=page.locator("#gcv").bounding_box()
    x,y=box["x"]+30,box["y"]+box["height"]-40
    a=positions(page)
    page.mouse.move(x,y)
    if gesture=="shift": page.keyboard.down("Shift")
    button="middle" if gesture=="middle" else "left"
    page.mouse.down(button=button)
    page.mouse.move(x+80,y-40,steps=4)
    page.wait_for_timeout(60)
    b=positions(page)
    assert len(a)==len(b)
    assert all(abs(q[0]-p[0]-80)<.01 and abs(q[1]-p[1]+40)<.01 for p,q in zip(a,b)),(a,b)
    # Capture must track outside, then stop after release.
    page.mouse.move(box["x"]-10,y-40)
    page.mouse.up(button=button)
    if gesture=="shift": page.keyboard.up("Shift")
    page.wait_for_timeout(60)
    released=positions(page)
    page.mouse.move(x+120,y-80)
    page.wait_for_timeout(60)
    assert not changed(released,positions(page))
    page.locator("#gcv").press("Escape")
    assert not ui[2],ui[2]


@pytest.mark.parametrize("reduced",["reduce","no-preference"])
@pytest.mark.parametrize("zones",[1,30])
def test_3000_nodes_physics_moves_in_all_zones_and_motion_preferences(ui,reduced,zones):
    graph={"ok":True,"nodes":[],"links":[],"counts":{"raw":1000,"dp":1000,"rc":1000}}
    for i in range(3000):
        graph["nodes"].append({"id":str(i),"group":["raw","dp","rc"][i%3],
                              "label":"Knowledge "+str(i),"zone":"Z"+str((i//3)%zones),
                              "detail":"RAG detail "+str(i)})
        if i%3: graph["links"].append({"source":str(i-1),"target":str(i)})
    page=open_graph(ui,reduced,graph)
    expect(page.locator("#gLimit")).to_have_value("3000")
    expect(page.locator("#gN")).to_have_text("3000")
    expect(page.locator("#gPhysTgl")).to_have_attribute("aria-pressed","true")
    # Disable camera motion: changing coordinates now prove physics, not just orbit.
    page.locator("#gAuto").click()
    a=positions(page)
    before=page.evaluate("window.graphFrames")
    page.wait_for_timeout(1000)
    count=page.evaluate("window.graphFrames")-before
    assert count>=3,count
    assert changed(a,positions(page))
    print(f"3000 nodes zones={zones} reduced={reduced}: frames/1s={count}")
    page.locator("#gPhysTgl").click()
    page.wait_for_timeout(100)
    a=positions(page)
    page.wait_for_timeout(100)
    assert not changed(a,positions(page))
    assert not ui[2],ui[2]


def test_alt_left_drag_follows_pointer_without_rotating_other_nodes(ui):
    page=open_graph(ui)
    page.locator("#gAuto").click()
    page.locator("#gPhysTgl").click()
    page.wait_for_timeout(100)
    a=positions(page)
    # Hub centers have two arcs; choose one isolated real node within canvas.
    box=page.locator("#gcv").bounding_box()
    candidates=[p for p in a if a.count(p)==1 and 20<p[0]<box["width"]-20 and 60<p[1]<box["height"]-60]
    assert candidates
    p=candidates[0]
    page.mouse.move(box["x"]+p[0],box["y"]+p[1])
    page.keyboard.down("Alt")
    page.mouse.down()
    page.mouse.move(box["x"]+p[0]+25,box["y"]+p[1]+35,steps=3)
    page.mouse.up()
    page.keyboard.up("Alt")
    page.wait_for_timeout(100)
    b=positions(page)
    expected=[p[0]+25,p[1]+35]
    assert any(abs(q[0]-expected[0])<.1 and abs(q[1]-expected[1])<.1 for q in b),(a,b,expected)
    for q in a:
        if q!=p: assert any(abs(v[0]-q[0])<.1 and abs(v[1]-q[1])<.1 for v in b)
    assert not ui[2],ui[2]
