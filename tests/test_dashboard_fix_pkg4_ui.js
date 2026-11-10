'use strict';
/* Pkg4 FE harness (K-25 ticker trust, K-24 multi-task suffix, K-12/Q-4
   zone card, K-44 stale-at-card): run the REAL slices of the UI file in
   a vm with stub DOM.
   - renderTicker slice: p5 counts as running ONLY via display_running;
     >1 display-running phase -> first phase + "+N tác vụ nữa".
   - renderOverview slice: the zone block only -- one count N, gated on
     TQ.zonesComputed; unknown -> "—" (never 0, never N/N); computed
     empty -> "0" + "chưa có vùng nào"; stale/cached marks on the card.
   - loadZones slice (+ real snapDecision): error keeps the old list
     WITH the stale mark at the card state; degraded keep-old marks
     stale too; first-load error stays unknown; valid empty paints 0;
     session-cache paint carries the cached mark + the BE flag. */
const assert = require('node:assert/strict'), fs = require('node:fs'),
      path = require('node:path'), vm = require('node:vm');
const root = process.env.TOOLQ_PKG4_SOURCE;
const html = fs.readFileSync(path.join(root, 'toolQ_UI/Qwen_html_20260819_council.html'), 'utf8');

function el() { return { textContent: '', innerHTML: '', title: '', className: '', style: {}, dataset: {} }; }

/* ---------------- ticker slice ---------------- */
const tkStart = html.indexOf('function renderTicker(');
assert(tkStart > 0, 'renderTicker not found');
const tkEnd = html.indexOf('/* D3 auto-follow', tkStart);
assert(tkEnd > tkStart, 'renderTicker end not found');
const tkSrc = html.slice(tkStart, tkEnd);

function tickerContext() {
  const tk = el();
  const sandbox = {
    console, Math, JSON,
    $: id => (id === '#ovTicker' ? tk : null),
    nf: n => String(n),
    fmtAge: () => '',
    go: () => {},
    LAST_OPS: null,
    LOG_PHASE_LAZY: [{ id: 'p5', label: 'P5', logKey: 'p5_log', progKey: 'p5' }],
    LOG_PHASES: [
      { id: 'bm25', label: 'BM25', logKey: 'bm25_log', progKey: 'bm25' },
      { id: 'qnight', label: 'QNight', logKey: 'qnight_log', progKey: 'qnight' },
      { id: 'qsleep', label: 'QSleep', logKey: 'qsleep_log', progKey: 'qsleep' },
      { id: 'p1', label: 'P1', logKey: 'p1_log', progKey: 'metadata' },
      { id: 'p2', label: 'P2', logKey: 'p2_log', progKey: 'dedup' },
      { id: 'p3', label: 'P3 - QNight rerank', logKey: 'p3_log', progKey: 'rerank' },
      { id: 'p4', label: 'P4', logKey: 'p4_log', progKey: 'purge' }],
  };
  vm.createContext(sandbox);
  vm.runInContext(tkSrc, sandbox);
  return { s: sandbox, tk };
}
function tick(c, ops) {
  c.s.LAST_OPS = ops;
  vm.runInContext('renderTicker(null)', c.s);
  return c.tk.textContent;
}

function ticker() {
  // K-25 (1): orphan p5 flag -- running (slot) true, display false ->
  // the ticker must NOT claim embed is running.
  let c = tickerContext();
  assert.equal(tick(c, { p5: { running: true, reason: 'flag_present_no_pid', display_running: false } }),
    '○ Không có tác vụ nền', 'K-25 orphan p5 must stay off the ticker');
  // K-25 (1b): legacy payload without the display field -- strict trust.
  c = tickerContext();
  assert.equal(tick(c, { p5: { running: true, pid: 111 } }),
    '○ Không có tác vụ nền', 'K-25 p5 without display_running must stay off the ticker');
  // K-25 (2) + K-24: live p5 first, qnight also running -> suffix +1.
  c = tickerContext();
  const t2 = tick(c, { p5: { running: true, display_running: true, pid: 4242 },
                       qnight: { running: true, pid: 777 } });
  assert(t2.includes('Đang chạy: P5'), 'K-25 live p5 shows: ' + t2);
  assert(t2.includes('pid 4242'), 'K-25 live p5 pid: ' + t2);
  assert(t2.includes('+1 tác vụ nữa'), 'K-24 suffix for the hidden qnight: ' + t2);
  // K-24: two ordinary phases -> first + "+1 tác vụ nữa".
  c = tickerContext();
  const t3 = tick(c, { qnight: { running: true, pid: 1 }, metadata: { running: true, pid: 2 } });
  assert(t3.includes('Đang chạy: QNight'), 'K-24 first phase: ' + t3);
  assert(t3.includes('+1 tác vụ nữa'), 'K-24 suffix: ' + t3);
  // K-24: three display-running -> "+2 tác vụ nữa".
  c = tickerContext();
  const t4 = tick(c, { p5: { running: true, display_running: true, pid: 5 },
                       qnight: { running: true, pid: 1 }, metadata: { running: true, pid: 2 } });
  assert(t4.includes('+2 tác vụ nữa'), 'K-24 suffix counts all hidden: ' + t4);
  // K-24: exactly one -> no suffix; progress variant carries the suffix too.
  c = tickerContext();
  const t5 = tick(c, { metadata: { running: true, pid: 2 } });
  assert(t5.includes('Đang chạy: P1') && !t5.includes('tác vụ nữa'), 'K-24 single phase, no suffix: ' + t5);
  c = tickerContext();
  const t6 = tick(c, { qnight: { running: true, done: 3, total: 10, pct: 30 },
                       metadata: { running: true, pid: 2 } });
  assert(t6.includes('cụm 3/10') && t6.includes('+1 tác vụ nữa'), 'K-24 progress variant suffix: ' + t6);
  // K-24: zero phases -> the resting form, unchanged.
  c = tickerContext();
  assert.equal(tick(c, {}), '○ Không có tác vụ nền', 'K-24 resting form');
  // K-25 x K-24: orphan p5 must not mask a real qnight behind it, and
  // must not count towards the suffix either.
  c = tickerContext();
  const t7 = tick(c, { p5: { running: true, display_running: false },
                       qnight: { running: true, pid: 9 } });
  assert(t7.includes('Đang chạy: QNight') && !t7.includes('tác vụ nữa'),
    'K-25 orphan p5 neither shows nor counts: ' + t7);
}

/* ---------------- renderOverview zone block ---------------- */
const ovStart = html.indexOf('function renderOverview(){');
assert(ovStart > 0, 'renderOverview not found');
const ovEnd = html.indexOf('function ovCountsAgeText', ovStart);
assert(ovEnd > ovStart, 'renderOverview end not found');
const ovSrc = html.slice(ovStart, ovEnd);

function zonesContext() {
  const boxes = { '#ovZones': el(), '#zFoot': el(), '#ovZoneFoot': el() };
  const sandbox = {
    console, Math, JSON,
    $: id => boxes[id] || null,
    $$: () => [],
    anim: (elm, to) => { if (elm) elm.textContent = String(to); },
    nf: n => String(n),
    esc: s => String(s),
    shortPath: s => String(s),
    ago: () => '',
    renderDistill: () => {},
    ovQueueText: () => '—',
    ovCountsAgeText: () => '',
    STALE_TXT: 'bản gần nhất — chưa cập nhật được',
    BROWSE: null,
    TQ: { zones: [], zonesComputed: false, zonesStale: false, zonesCached: false, pend: null },
  };
  vm.createContext(sandbox);
  vm.runInContext(ovSrc, sandbox);
  return { s: sandbox, boxes };
}
function paintZones(c, mut) {
  mut(c.s.TQ);
  vm.runInContext('renderOverview()', c.s);
  return { n: c.boxes['#ovZones'].textContent, foot: c.boxes['#ovZoneFoot'].textContent,
           zf: c.boxes['#zFoot'].textContent };
}
const Z = n => ({ name: n });

function zonesRender() {
  let c = zonesContext();
  let r = paintZones(c, tq => { tq.zones = [Z('Z1'), Z('Z2')]; tq.zonesComputed = true; });
  assert.equal(r.n, '2', 'K-12 computed count is the single number: ' + r.n);
  assert.equal(r.zf, '', 'K-12 no N/N fraction remnant in zFoot: ' + JSON.stringify(r.zf));
  assert.equal(r.foot, 'Z1 · Z2', 'K-13 name strip kept: ' + r.foot);

  c = zonesContext();
  r = paintZones(c, tq => { tq.zones = [Z('Z1'), Z('Z2')]; tq.zonesComputed = false; });
  assert.equal(r.n, '—', 'K-12 uncomputed list must render unknown, not a count: ' + r.n);
  assert.equal(r.zf, '', 'K-12 uncomputed: no fraction');

  c = zonesContext();
  r = paintZones(c, tq => { tq.zones = []; tq.zonesComputed = true; });
  assert.equal(r.n, '0', 'K-44c computed empty renders a real 0: ' + r.n);
  assert(r.foot.includes('chưa có vùng nào'), 'K-44c empty line: ' + r.foot);

  c = zonesContext();
  r = paintZones(c, tq => { tq.zones = []; tq.zonesComputed = false; });
  assert.equal(r.n, '—', 'T-44b unknown empty must not render 0: ' + r.n);

  c = zonesContext();
  r = paintZones(c, tq => { tq.zones = [Z('Z1')]; tq.zonesComputed = true; tq.zonesStale = true; });
  assert.equal(r.n, '1', 'K-44 stale keeps the last count: ' + r.n);
  assert(r.foot.includes('bản gần nhất — chưa cập nhật được'), 'K-44 stale mark AT the card: ' + r.foot);

  c = zonesContext();
  r = paintZones(c, tq => { tq.zones = [Z('Z1')]; tq.zonesComputed = true; tq.zonesCached = true; });
  assert(r.foot.includes('(cached)'), 'K-12 cached mark when painted from session cache: ' + r.foot);
}

/* ---------------- loadZones slice ---------------- */
const sdStart = html.indexOf('function snapDecision(');
assert(sdStart > 0, 'snapDecision not found');
const sdEnd = html.indexOf('async function loadBrowse', sdStart);
assert(sdEnd > sdStart, 'snapDecision end not found');
const lzStart = html.indexOf('async function loadZones(){');
assert(lzStart > 0, 'loadZones not found');
const lzEnd = html.indexOf('function renderZones()', lzStart);
assert(lzEnd > lzStart, 'loadZones end not found');
const lzSrc = html.slice(sdStart, sdEnd) + '\n' + html.slice(lzStart, lzEnd);

function loadContext() {
  const ctl = { mode: 'ok', payload: null, renders: [] };
  const store = new Map();
  const sandbox = {
    console, Math, JSON, Array, Object,
    ZCOLORS: ['#111', '#222', '#333'],
    TQ: { zones: [], zonesComputed: false, zonesStale: false, zonesCached: false,
          api: { get: async () => ctl.payload, err: e => 'ERR' } },
    _stabCacheGet: k => (store.has(k) ? store.get(k) : null),
    _stabCacheSet: (k, v) => { store.set(k, v); },
    _stabFetch: async () => { if (ctl.mode === 'err') throw new Error('net down'); return ctl.payload; },
    snapDecision: null,  // filled by the real slice below
    renderZones: () => {}, renderZoneSel: () => {}, renderCmZone: () => {},
    fillKwZone: () => {}, fillAskZone: () => {},
    renderOverview: () => { ctl.renders.push({ n: sandbox.TQ.zones.length,
      computed: sandbox.TQ.zonesComputed, stale: sandbox.TQ.zonesStale, cached: sandbox.TQ.zonesCached }); },
    toast: () => {},
  };
  vm.createContext(sandbox);
  vm.runInContext(lzSrc, sandbox);
  return { s: sandbox, ctl, store };
}
const OK2 = { ok: true, zones: [{ name: 'Z1' }, { name: 'Z2' }], zones_computed: true, errors: [], snapshot: { stale: false } };

async function loadZonesCases() {
  // success: flag + list land together, no stale/cached marks.
  let c = loadContext();
  c.ctl.payload = OK2;
  await vm.runInContext('loadZones()', c.s);
  assert.equal(c.s.TQ.zones.length, 2, 'LZ success paints the list');
  assert.equal(c.s.TQ.zonesComputed, true, 'LZ success takes the BE flag');
  assert.equal(c.s.TQ.zonesStale, false, 'LZ success has no stale mark');
  assert.equal(c.s.TQ.zonesCached, false, 'LZ success is not the cache paint');
  assert(c.store.has('toolq.cache.zones'), 'LZ success caches the payload (flag travels with it)');

  // T-44a: error after success -> old list stays WITH the stale mark;
  // a later success clears it.
  c.ctl.mode = 'err';
  await vm.runInContext('loadZones()', c.s);
  assert.equal(c.s.TQ.zones.length, 2, 'T-44a error keeps the last list');
  assert.equal(c.s.TQ.zonesStale, true, 'T-44a error marks stale at the card state');
  assert(c.ctl.renders.some(r => r.stale === true), 'T-44a a render carried the stale mark');
  c.ctl.mode = 'ok'; c.ctl.payload = OK2;
  await vm.runInContext('loadZones()', c.s);
  assert.equal(c.s.TQ.zonesStale, false, 'T-44a recovery clears the stale mark');

  // degraded keep-old (snapDecision paint=false): old list + stale mark.
  const cd = loadContext();
  cd.ctl.payload = { ok: true, zones: [{ name: 'Z1' }], zones_computed: true, errors: [], snapshot: { stale: false } };
  await vm.runInContext('loadZones()', cd.s);
  cd.ctl.payload = { ok: true, zones: [], zones_computed: true, errors: ['coverage:TimeoutError'], snapshot: { stale: false } };
  await vm.runInContext('loadZones()', cd.s);
  assert.equal(cd.s.TQ.zones.length, 1, 'K-44 degraded variant keeps the old list');
  assert.equal(cd.s.TQ.zonesStale, true, 'K-44 degraded variant marks stale at the card');

  // T-44b: first-load error, no cache -> still unknown (flag stays off).
  const cb = loadContext();
  cb.ctl.mode = 'err';
  await vm.runInContext('loadZones()', cb.s);
  assert.equal(cb.s.TQ.zones.length, 0, 'T-44b no zones');
  assert.notEqual(cb.s.TQ.zonesComputed, true, 'T-44b computed flag stays off -> card renders unknown');

  // T-44c: valid empty with the flag -> computed, empty, no stale.
  const ce = loadContext();
  ce.ctl.payload = { ok: true, zones: [], zones_computed: true, errors: [], snapshot: { stale: false } };
  await vm.runInContext('loadZones()', ce.s);
  assert.equal(ce.s.TQ.zones.length, 0, 'T-44c empty list');
  assert.equal(ce.s.TQ.zonesComputed, true, 'T-44c flag on -> card may render the real 0');
  assert.equal(ce.s.TQ.zonesStale, false, 'T-44c no stale mark on a valid empty');

  // uncomputed payload (flag absent) -> list paints for other tabs but
  // the overview count stays unknown.
  const cu = loadContext();
  cu.ctl.payload = { ok: true, zones: [{ name: 'Z1' }], errors: [], snapshot: { stale: false } };
  await vm.runInContext('loadZones()', cu.s);
  assert.equal(cu.s.TQ.zones.length, 1, 'LZ legacy payload still paints the list');
  assert.notEqual(cu.s.TQ.zonesComputed, true, 'K-12 absent flag -> unknown, never inferred');

  // session-cache paint: carries the cached mark AND the cached flag,
  // then the fresh success replaces both.
  const cc = loadContext();
  cc.store.set('toolq.cache.zones', { zones: [{ name: 'Z9' }], zones_computed: true });
  cc.ctl.payload = OK2;
  await vm.runInContext('loadZones()', cc.s);
  assert(cc.ctl.renders.some(r => r.cached === true && r.n === 1 && r.computed === true),
    'K-12 cache paint carries cached mark + flag: ' + JSON.stringify(cc.ctl.renders));
  assert.equal(cc.s.TQ.zonesCached, false, 'K-12 fresh success clears the cached mark');
  assert.equal(cc.s.TQ.zones.length, 2, 'K-12 fresh list wins after cache paint');
}

(async () => { ticker(); zonesRender(); await loadZonesCases();
  console.log('PASS: pkg4 K-25 ticker trust, K-24 suffix, K-12/Q-4 zone card, K-44 stale-at-card'); })()
  .catch(e => { console.error(e && e.stack || e); process.exit(1); });
