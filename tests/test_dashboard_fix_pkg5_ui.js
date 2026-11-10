'use strict';
/* Pkg5 FE harness (K-41 browse error marks + recovery gate, K-43 ops
   poll error marks, NB-6 cache-paint inside try, NB-5 counts null vs 0;
   regression slices for T-44a state, T-28, T-42): run the REAL slices
   of the UI file in a vm with stub DOM.
   - browse slice: rTab/BROWSE decls + _stab helpers + snapDecision +
     loadBrowse (real), driven by a controllable TQ.api.post.
   - overview slice: LAST_OPS/STALE_TXT + renderDistill + ovQueueText +
     renderOverview + ovCountsAgeText + refreshOverviewFresh (real).
   - ticker slice: renderTicker (real) with OPS_ERR / OPS_INCOMPLETE.
   - zones slice: loadZones (real) abbreviated T-44a.
   - tps slice: updateTps (real) abbreviated T-28/T-42.
   The 60s browse gate is extracted verbatim from poll() (balanced
   braces) and evaluated in the combined context (T-41d). */
const assert = require('node:assert/strict'), fs = require('node:fs'),
      path = require('node:path'), vm = require('node:vm');
const root = process.env.TOOLQ_PKG5_SOURCE;
const html = fs.readFileSync(path.join(root, 'toolQ_UI/Qwen_html_20260819_council.html'), 'utf8');
const STALE = 'bản gần nhất — chưa cập nhật được';
const LOST = 'Không đọc được';

function el() {
  return { textContent: '', innerHTML: '', title: '', className: '', style: {}, dataset: {},
           classList: { add() {}, remove() {}, toggle() {} } };
}
function boxMap(ids) { const m = {}; for (const id of ids) m[id] = el(); return m; }
function balanced(src, startIdx) {
  let depth = 0;
  for (let i = startIdx; i < src.length; i++) {
    if (src[i] === '{') depth++;
    else if (src[i] === '}') { depth--; if (depth === 0) return src.slice(startIdx, i + 1); }
  }
  throw new Error('unbalanced block');
}

/* ---------------- combined browse + overview context ---------------- */
const bStart = html.indexOf("let rTab='distilled';let BROWSE=null;");
assert(bStart > 0, 'browse decl slice not found');
const bEnd = html.indexOf('/* Fix-P 2026-08-21: bang', bStart);
assert(bEnd > bStart, 'browse slice end not found');
const browseSrc = html.slice(bStart, bEnd);

const oStart = html.indexOf('let LAST_OPS=null,LAST_OPS_AT=0,LAST_DISTILL=null;');
assert(oStart > 0, 'overview slice not found');
const oEnd = html.indexOf('/* ═════════════════ NHẬP LIỆU', oStart);
assert(oEnd > oStart, 'overview slice end not found');
const overviewSrc = html.slice(oStart, oEnd);

const OV_IDS = ['#ovPts', '#ptsTop', '#ovRaw', '#ovRaw2', '#ovToday', '#ovCountsAge',
  '#ovZones', '#zFoot', '#ovZoneFoot', '#ovDistillH', '#ovDistillFill', '#ovDistillTxt',
  '#ovRecent', '#ovTicker'];
const GOOD = { ok: true, counts: { distilled_points: 111, raw_turns: 222, points_today: 7 },
  counts_live: true, snapshot: { counts_age_s: 5, stale: false }, errors: [],
  recent_raw_turns: [{ id: 1, up: 'turn one', created_at: '2026-11-10T10:00:00', source_path: 'D:/x/y.txt' }],
  recent_distilled: [] };
const GOOD2 = { ok: true, counts: { distilled_points: 333, raw_turns: 444, points_today: 9 },
  counts_live: true, snapshot: { counts_age_s: 2, stale: false }, errors: [],
  recent_raw_turns: [{ id: 2, up: 'turn two', created_at: '2026-11-10T11:00:00', source_path: 'D:/x/z.txt' }],
  recent_distilled: [] };
const DISTILL = { pct: 85, total_raw: 200, distilled: 170, queue_count: 3,
  pend: 30, computed_at: '2026-11-10T10:00:00',
  pending_breakdown: { captured: 3, distilled_z4_requeue: 0, distilled_other: 20, skipped: 6, unindexable: 1 } };

function combinedContext() {
  const boxes = boxMap(OV_IDS);
  const store = new Map();
  const ctl = { mode: 'ok', payload: GOOD, fetches: 0, zonesCalls: 0 };
  const localStorage = {
    getItem: k => (store.has(k) ? store.get(k) : null),
    setItem: (k, v) => { store.set(k, String(v)); },
    removeItem: k => { store.delete(k); },
  };
  const sandbox = {
    console, Math, JSON, Number, String, Array, Object, Promise, isFinite,
    Date, localStorage,
    setTimeout: (fn, ms, ...a) => setTimeout(fn, Math.min(ms || 0, 5), ...a),
    clearTimeout,
    $: id => boxes[id] || null,
    $$: () => [],
    anim: (elm, to) => { if (elm) elm.textContent = String(to); },
    nf: n => String(n),
    esc: s => String(s),
    shortPath: s => String(s),
    ago: () => '5p trước',
    toast: () => {},
    refreshAskCount: () => {},
    renderRecent: () => {},
    cur: 'overview',
    loadZones: () => { ctl.zonesCalls++; },
    TQ: { zones: [], zonesComputed: false, zonesStale: false, zonesCached: false,
          pend: null, queueStale: false,
          api: { post: async () => { ctl.fetches++; if (ctl.mode === 'err') throw new Error('net down'); return ctl.payload; },
                 err: e => 'ERR' } },
  };
  vm.createContext(sandbox);
  vm.runInContext(browseSrc + '\n' + overviewSrc, sandbox);
  return { s: sandbox, boxes, ctl, store };
}
const run = (c, code) => vm.runInContext(code, c.s);

async function browseCases() {
  /* ---- T-NB5 + T-41b: counts all null (cold snapshot) + no cache ->
     unknown "—", never fabricated 0; first-load /browse error -> "—" */
  let c = combinedContext();
  c.ctl.payload = { ok: true, counts: { distilled_points: null, raw_turns: null, points_today: null },
    counts_live: false, snapshot: { stale: false }, errors: [], recent_raw_turns: [], recent_distilled: [] };
  await run(c, 'loadBrowse()');
  assert.equal(c.boxes['#ovPts'].textContent, '—', 'T-NB5 null points must be unknown, got: ' + c.boxes['#ovPts'].textContent);
  assert.equal(c.boxes['#ptsTop'].textContent, '—', 'T-NB5 null points (top chip)');
  assert.equal(c.boxes['#ovRaw'].textContent, '—', 'T-NB5 null raw must be unknown, got: ' + c.boxes['#ovRaw'].textContent);
  assert.equal(c.boxes['#ovToday'].textContent, '—', 'T-NB5 null today');
  // partial null: only the null field is unknown
  c.ctl.payload = { ok: true, counts: { distilled_points: null, raw_turns: 50, points_today: 0 },
    counts_live: true, snapshot: { counts_age_s: 1, stale: false }, errors: [], recent_raw_turns: [], recent_distilled: [] };
  await run(c, 'loadBrowse()');
  assert.equal(c.boxes['#ovPts'].textContent, '—', 'T-NB5 partial null points');
  assert.equal(c.boxes['#ovRaw'].textContent, '50', 'T-NB5 present raw renders');
  assert.equal(c.boxes['#ovToday'].textContent, '0', 'T-NB5 real 0 today renders as 0');
  // real zeros render as 0
  c.ctl.payload = { ok: true, counts: { distilled_points: 0, raw_turns: 0, points_today: 0 },
    counts_live: true, snapshot: { counts_age_s: 1, stale: false }, errors: [], recent_raw_turns: [], recent_distilled: [] };
  await run(c, 'loadBrowse()');
  assert.equal(c.boxes['#ovPts'].textContent, '0', 'T-NB5 real 0 points renders as 0');
  assert.equal(c.boxes['#ovRaw'].textContent, '0', 'T-NB5 real 0 raw renders as 0');
  // T-41b: first-load error, no cache -> dashes stay (unknown), error state set
  c = combinedContext();
  c.ctl.mode = 'err';
  await run(c, 'loadBrowse()');
  assert.equal(run(c, 'BROWSE'), null, 'T-41b BROWSE stays empty after first-load error');
  assert.equal(run(c, 'BROWSE_ERR'), true, 'T-41b structured error state is set');
  assert.equal(c.boxes['#ovPts'].textContent, '—', 'T-41b points unknown on first-load error');

  /* ---- T-41a: error AFTER data -> old numbers stay AND every cluster
     carries the shared stale mark AT the element */
  c = combinedContext();
  run(c, 'TQ.zones=[{name:"Z1"},{name:"Z2"}];TQ.zonesComputed=true;');
  run(c, 'LAST_OPS={distill:' + JSON.stringify(DISTILL) + '};renderDistill();');
  await run(c, 'loadBrowse()');
  assert.equal(c.boxes['#ovPts'].textContent, '111', 'T-41a setup points');
  assert.equal(run(c, 'BROWSE_ERR'), false, 'T-41a setup: no error state');
  c.ctl.mode = 'err';
  await run(c, 'loadBrowse()');
  assert.equal(run(c, 'BROWSE_ERR'), true, 'T-41a error state set');
  assert.equal(c.boxes['#ovPts'].textContent, '111', 'T-41a old points stay (Night-tab pattern), got: ' + c.boxes['#ovPts'].textContent);
  assert(c.boxes['#ovCountsAge'].textContent.includes(STALE), 'T-41a points card carries the stale mark at the element: ' + c.boxes['#ovCountsAge'].textContent);
  assert(c.boxes['#ovZoneFoot'].textContent.includes(STALE), 'T-41a zone card carries the stale mark at the card: ' + c.boxes['#ovZoneFoot'].textContent);
  assert(c.boxes['#ovRecent'].innerHTML.includes(STALE), 'T-41a recent panel carries the stale mark in the panel: ' + c.boxes['#ovRecent'].innerHTML.slice(0, 200));
  // distill panel in its last-good form carries the same shared mark (K-10 mechanism)
  run(c, 'LAST_OPS=null;renderDistill();refreshOverviewFresh();');
  assert(c.boxes['#ovDistillH'].textContent.includes(STALE), 'T-41a distill title mark: ' + c.boxes['#ovDistillH'].textContent);
  assert(c.boxes['#ovDistillTxt'].innerHTML.includes(STALE), 'T-41a distill detail mark');
  assert(c.boxes['#ovRaw2'].textContent.includes(STALE), 'T-41a queue at points card mark: ' + c.boxes['#ovRaw2'].textContent);
  // recovery: a later success clears the browse marks everywhere
  c.ctl.mode = 'ok'; c.ctl.payload = GOOD2;
  await run(c, 'loadBrowse()');
  assert.equal(run(c, 'BROWSE_ERR'), false, 'T-41a recovery clears the error state');
  assert.equal(c.boxes['#ovPts'].textContent, '333', 'T-41a recovery paints fresh numbers');
  assert(!c.boxes['#ovCountsAge'].textContent.includes(STALE), 'T-41a recovery: points mark gone');
  assert(!c.boxes['#ovZoneFoot'].textContent.includes(STALE), 'T-41a recovery: zone mark gone');
  assert(!c.boxes['#ovRecent'].innerHTML.includes(STALE), 'T-41a recovery: recent mark gone');

  /* ---- T-41c: cache paint first, fetch fails -> cached numbers WITH
     marks; recovery behaves at least as before */
  c = combinedContext();
  c.store.set('toolq.cache.browse.v2', JSON.stringify({ ...GOOD, ts: Date.now() }));
  c.ctl.mode = 'err';
  await run(c, 'loadBrowse()');
  assert.equal(c.boxes['#ovPts'].textContent, '111', 'T-41c cache numbers painted before the failed fetch');
  assert(c.boxes['#ovCountsAge'].textContent.includes(STALE), 'T-41c cached numbers carry the mark after the error');
  assert.equal(run(c, '_browseInflight'), null, 'T-41c inflight released after error');
  c.ctl.mode = 'ok'; c.ctl.payload = GOOD2;
  await run(c, 'loadBrowse()');
  assert.equal(c.boxes['#ovPts'].textContent, '333', 'T-41c recovery paints fresh numbers');

  /* ---- T-41d: NO cache, first load errors, server recovers, user
     stays: the REAL 60s gate snippet from poll() must fire loadBrowse
     (and loadZones, pkg4 attachment) even though BROWSE is null */
  c = combinedContext();
  c.ctl.mode = 'err';
  await run(c, 'loadBrowse()');
  assert.equal(run(c, 'BROWSE'), null, 'T-41d setup: BROWSE empty');
  const gateIdx = html.indexOf("if(cur==='overview'");
  assert(gateIdx > 0, 'T-41d gate snippet not found in poll()');
  const gateSrc = balanced(html, gateIdx);
  c.ctl.mode = 'ok'; c.ctl.payload = GOOD;
  run(c, 'LAST_BROWSE_AUTO=Date.now()-61000;');
  const fetchesBefore = c.ctl.fetches;
  run(c, gateSrc);
  await run(c, '_browseInflight');
  assert(c.ctl.fetches > fetchesBefore, 'T-41d gate fired a browse reload despite BROWSE==null');
  assert(c.ctl.zonesCalls >= 1, 'T-41d gate also recovers zones (pkg4 attachment rides the fixed gate)');
  assert.equal(c.boxes['#ovPts'].textContent, '111', 'T-41d points recover in place: ' + c.boxes['#ovPts'].textContent);
  assert.equal(c.boxes['#ptsTop'].textContent, '111', 'T-41d top chip recovers');
  assert.equal(c.boxes['#ovRaw'].textContent, '222', 'T-41d raw recovers');
  assert.equal(c.boxes['#ovToday'].textContent, '7', 'T-41d today recovers');
  assert(c.boxes['#ovRecent'].innerHTML.includes('turn one'), 'T-41d recent panel recovers');

  /* ---- NB-6: cache is valid JSON but wrong shape -> the paint throws;
     _browseInflight must STILL be released and the NEXT loadBrowse
     must fetch again */
  c = combinedContext();
  c.store.set('toolq.cache.browse.v2', JSON.stringify({ ok: true,
    counts: { distilled_points: 5, raw_turns: 6 }, counts_live: true,
    snapshot: { counts_age_s: 1 }, errors: [], recent_raw_turns: 'not-an-array', recent_distilled: [] }));
  c.ctl.mode = 'ok'; c.ctl.payload = GOOD;
  await run(c, 'loadBrowse()').catch(() => {});
  assert.equal(run(c, '_browseInflight'), null, 'NB-6 inflight released even when cache paint throws');
  const fBefore = c.ctl.fetches;
  await run(c, 'loadBrowse()');
  assert(c.ctl.fetches > fBefore, 'NB-6 the next loadBrowse fetches again (browse not wedged)');
  assert.equal(c.boxes['#ovPts'].textContent, '111', 'NB-6 good payload paints after the bad cache');
  // well-shaped cache: behaviour unchanged (paints, then fresh wins)
  c = combinedContext();
  c.store.set('toolq.cache.browse.v2', JSON.stringify({ ...GOOD, ts: Date.now() }));
  c.ctl.payload = GOOD2;
  await run(c, 'loadBrowse()');
  assert.equal(c.boxes['#ovPts'].textContent, '333', 'NB-6 well-shaped cache: fresh payload wins as before');

  /* ---- K-43 (overview effects): poll error state makes renderDistill
     show the last-good WITH the shared mark at all positions, and
     refreshOverviewFresh stops exiting silently on the error state */
  c = combinedContext();
  run(c, 'LAST_OPS={distill:' + JSON.stringify(DISTILL) + '};renderDistill();');
  await run(c, 'loadBrowse()');  // paints #ovRaw2 via renderOverview, as on the real tab
  assert(!c.boxes['#ovDistillH'].textContent.includes(STALE), 'K-43 setup: fresh distill has no mark');
  assert(!c.boxes['#ovRaw2'].textContent.includes(STALE), 'K-43 setup: fresh queue has no mark');
  run(c, 'OPS_ERR=true;OPS_ERR_AT=Date.now();renderDistill();refreshOverviewFresh();');
  assert(c.boxes['#ovDistillH'].textContent.includes(STALE), 'K-43 distill title marked on poll error: ' + c.boxes['#ovDistillH'].textContent);
  assert(c.boxes['#ovDistillTxt'].innerHTML.includes(STALE), 'K-43 distill detail marked on poll error');
  assert(c.boxes['#ovRaw2'].textContent.includes(STALE), 'K-43 queue marked on poll error: ' + c.boxes['#ovRaw2'].textContent);
  run(c, 'OPS_ERR=false;renderDistill();refreshOverviewFresh();');
  assert(!c.boxes['#ovDistillH'].textContent.includes(STALE), 'K-43 recovery: distill mark clears');
  assert(!c.boxes['#ovRaw2'].textContent.includes(STALE), 'K-43 recovery: queue mark clears');
}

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
    LAST_OPS: null, OPS_ERR: false, OPS_INCOMPLETE: false,
    LOG_PHASE_LAZY: [{ id: 'p5', label: 'P5', logKey: 'p5_log', progKey: 'p5' }],
    LOG_PHASES: [
      { id: 'bm25', label: 'BM25', logKey: 'bm25_log', progKey: 'bm25' },
      { id: 'qnight', label: 'QNight', logKey: 'qnight_log', progKey: 'qnight' },
      { id: 'qsleep', label: 'QSleep', logKey: 'qsleep_log', progKey: 'qsleep' },
      { id: 'p1', label: 'P1', logKey: 'p1_log', progKey: 'metadata' },
      { id: 'p2', label: 'P2', logKey: 'p2_log', progKey: 'dedup' },
      { id: 'p3', label: 'P3', logKey: 'p3_log', progKey: 'rerank' },
      { id: 'p4', label: 'P4', logKey: 'p4_log', progKey: 'purge' }],
  };
  vm.createContext(sandbox);
  vm.runInContext(tkSrc, sandbox);
  return { s: sandbox, tk };
}
function tickerCases() {
  // T-43a: error after data -> lost mark on the ticker within the poll
  // cycle (renderTicker is what the poll catch re-runs); recovery clears
  let c = tickerContext();
  c.s.LAST_OPS = { qnight: { running: true, pid: 9 } };
  vm.runInContext('renderTicker(null)', c.s);
  assert(c.tk.textContent.includes('Đang chạy: QNight'), 'T-43a setup running: ' + c.tk.textContent);
  c.s.OPS_ERR = true;
  vm.runInContext('renderTicker(null)', c.s);
  assert(c.tk.textContent.includes(LOST), 'T-43a running ticker carries the lost mark: ' + c.tk.textContent);
  c.s.OPS_ERR = false;
  vm.runInContext('renderTicker(null)', c.s);
  assert(!c.tk.textContent.includes(LOST), 'T-43a recovery clears the ticker mark');
  // resting + error: must not keep claiming "no background tasks"
  c = tickerContext();
  c.s.LAST_OPS = { qnight: { running: false } };
  c.s.OPS_ERR = true;
  vm.runInContext('renderTicker(null)', c.s);
  assert(c.tk.textContent.includes(LOST), 'T-43a resting+error carries the lost mark: ' + c.tk.textContent);
  assert.notEqual(c.tk.textContent, '○ Không có tác vụ nền', 'T-43a resting+error must not assert idleness');
  // T-43b: error on the very first poll -> unknown state, no idle claim
  c = tickerContext();
  c.s.LAST_OPS = null; c.s.OPS_ERR = true;
  vm.runInContext('renderTicker(null)', c.s);
  assert.notEqual(c.tk.textContent, '○ Không có tác vụ nền', 'T-43b first-poll error must not assert idleness');
  assert(c.tk.textContent.includes(LOST) || c.tk.textContent.includes('Chưa biết'),
    'T-43b first-poll error shows the unknown/lost state: ' + c.tk.textContent);
  // T-43c: ok payload but phase keys missing -> missing-data mark, no fake rest
  c = tickerContext();
  c.s.LAST_OPS = { distill: { pct: 85 }, embed: {} };
  c.s.OPS_INCOMPLETE = true;
  vm.runInContext('renderTicker(null)', c.s);
  assert.notEqual(c.tk.textContent, '○ Không có tác vụ nền', 'T-43c missing phases must not fake rest');
  assert(c.tk.textContent.includes('dữ liệu thiếu') || c.tk.textContent.includes(LOST),
    'T-43c ticker carries the missing-data mark: ' + c.tk.textContent);
  // pkg4 compat: plain empty payload without flags -> resting form kept
  c = tickerContext();
  c.s.LAST_OPS = {};
  vm.runInContext('renderTicker(null)', c.s);
  assert.equal(c.tk.textContent, '○ Không có tác vụ nền', 'ticker resting form kept when no error flags');
}

/* ---------------- loadZones abbreviated regression (T-44a) ---------------- */
const sdStart = html.indexOf('function snapDecision(');
const sdEnd = html.indexOf('async function loadBrowse', sdStart);
const lzStart = html.indexOf('async function loadZones(){');
const lzEnd = html.indexOf('function renderZones()', lzStart);
assert(sdStart > 0 && lzStart > 0, 'zones slices found');
const lzSrc = html.slice(sdStart, sdEnd) + '\n' + html.slice(lzStart, lzEnd);
async function zonesCases() {
  const ctl = { mode: 'ok', payload: null };
  const store = new Map();
  const sandbox = {
    console, Math, JSON, Array, Object,
    ZCOLORS: ['#111', '#222'],
    TQ: { zones: [], zonesComputed: false, zonesStale: false, zonesCached: false,
          api: { get: async () => ctl.payload, err: e => 'ERR' } },
    _stabCacheGet: k => (store.has(k) ? store.get(k) : null),
    _stabCacheSet: (k, v) => { store.set(k, v); },
    _stabFetch: async () => { if (ctl.mode === 'err') throw new Error('net down'); return ctl.payload; },
    renderZones: () => {}, renderZoneSel: () => {}, renderCmZone: () => {},
    fillKwZone: () => {}, fillAskZone: () => {}, renderOverview: () => {},
    toast: () => {},
  };
  vm.createContext(sandbox);
  vm.runInContext(lzSrc, sandbox);
  ctl.payload = { ok: true, zones: [{ name: 'Z1' }, { name: 'Z2' }], zones_computed: true, errors: [], snapshot: { stale: false } };
  await vm.runInContext('loadZones()', sandbox);
  assert.equal(sandbox.TQ.zonesStale, false, 'T-44a setup: no stale after success');
  ctl.mode = 'err';
  await vm.runInContext('loadZones()', sandbox);
  assert.equal(sandbox.TQ.zonesStale, true, 'T-44a error marks stale at the card state');
  ctl.mode = 'ok';
  await vm.runInContext('loadZones()', sandbox);
  assert.equal(sandbox.TQ.zonesStale, false, 'T-44a recovery clears the stale mark');
}

/* ---------------- throughput abbreviated regression (T-28/T-42) ---------------- */
const tpsStart = html.indexOf('let TPS_HIST');
const tpsEnd = html.indexOf('function startModelPoll', tpsStart);
assert(tpsStart > 0 && tpsEnd > tpsStart, 'tps slice found');
const tpsSrc = html.slice(tpsStart, tpsEnd);
function tpsCases() {
  const ctx2d = { beginPath() {}, clearRect() {}, setTransform() {}, stroke() {}, moveTo() {}, lineTo() {} };
  const spark = { getContext: () => ctx2d, getBoundingClientRect: () => ({ width: 200, height: 64 }), width: 0, height: 0 };
  const boxes = boxMap(['#ovTps', '#ovTpsUnit', '#ovTpsLbl', '#ovTpsAge', '#mTps', '#mTpsAge']);
  boxes['#ovSpark'] = spark;
  const ctl = { now: 1000000 };
  const sandbox = { console, Math, Number, isFinite, $: id => boxes[id] || null,
    window: { devicePixelRatio: 1 }, drawSparkEmpty: () => {}, Date: { now: () => ctl.now } };
  vm.createContext(sandbox);
  vm.runInContext(tpsSrc, sandbox);
  const RR = v => ({ embed: { reranker: { pairs_per_s: v }, qwen: { tok_per_s: null, busy: false }, bge: {} } });
  const NONE = { embed: { reranker: { pairs_per_s: null }, qwen: { tok_per_s: null, busy: false }, bge: {} } };
  vm.runInContext('updateTps(' + JSON.stringify(RR(5.5)) + ')', sandbox);
  assert.equal(boxes['#ovTpsUnit'].textContent, 'rerank pairs/s', 'T-28 unit on the visible face');
  ctl.now += 45000;
  vm.runInContext('updateTps(' + JSON.stringify(NONE) + ')', sandbox);
  assert(boxes['#ovTpsAge'].textContent.includes('cách đây 45s'), 'T-42 age stamp when the source dries: ' + boxes['#ovTpsAge'].textContent);
  vm.runInContext('updateTps(' + JSON.stringify(RR(6.5)) + ')', sandbox);
  assert.equal(boxes['#ovTpsAge'].textContent, '', 'T-42 new sample clears the stamp');
}

(async () => {
  await browseCases();
  tickerCases();
  await zonesCases();
  tpsCases();
  console.log('PASS: pkg5 K-41 marks+gate, K-43 poll-error marks, NB-6 inflight, NB-5 null-vs-0, T-44a/T-28/T-42 regression slices');
})().catch(e => { console.error(e && e.stack || e); process.exit(1); });
