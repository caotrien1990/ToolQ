'use strict';
/* Pkg3 FE harness (K-15/Q-5, K-16, K-17, K-19, K-20 behaviour via markup
   tests in the .py, K-28, K-39, K-42): run the REAL slices of the UI file
   in a vm with stub DOM.
   - refreshServices slice: summary wording on both surfaces, api tile
     suffix, upstream unknown/stale faces, error-branch synchronisation.
   - updateTps slice: unit on the visible face, source-switch sparkline
     break, age stamp when the source stops feeding samples.
   - svcPollTick slice: 30s services cadence counted off the 6s poll. */
const assert = require('node:assert/strict'), fs = require('node:fs'),
      path = require('node:path'), vm = require('node:vm');
const root = process.env.TOOLQ_PKG3_SOURCE;
const html = fs.readFileSync(path.join(root, 'toolQ_UI/Qwen_html_20260819_council.html'), 'utf8');

function el() { return { textContent: '', innerHTML: '', title: '', className: '', style: {} }; }
function boxMap(ids) {
  const m = {};
  for (const id of ids) m[id] = el();
  return m;
}

/* ---------------- services slice ---------------- */
const svcStart = html.indexOf('async function refreshServices');
assert(svcStart > 0, 'refreshServices not found');
const svcEnd = html.indexOf('\n/* ═', svcStart);
assert(svcEnd > svcStart, 'refreshServices end not found');
const svcSrc = html.slice(svcStart, svcEnd);

const SVC_IDS = ['#svcTxt', '#svcChip .dot', '#ovSvcTxt', '#ovSvcChip .dot',
  '#svcModelChip', '#ovAlerts', '#ovRerankNote', '#modelLoad', '#diagSvc'];

function svcContext() {
  const boxes = boxMap(SVC_IDS);
  const ctl = { mode: 'ok', payload: null };
  const sandbox = {
    console, JSON, Math, Number, String,
    $: id => boxes[id] || null,
    esc: s => String(s),
    toast: () => {},
    TQ: { svc: null, api: {
      get: async () => { if (ctl.mode === 'err') throw new Error('net down'); return ctl.payload; },
      err: e => 'ERR',
    } },
  };
  vm.createContext(sandbox);
  vm.runInContext(svcSrc, sandbox);
  return { s: sandbox, boxes, ctl };
}

function svcPayload(mut) {
  const sv = {
    api: { ok: true, status: 200 },
    qwen: { ok: true, upstream_ok: true, upstream_stale: false },
    bge: { ok: true }, bge_8094: { ok: true },
    qgen: { ok: true, upstream_ok: true, upstream_stale: false },
    reranker: { ok: true, state: 'ready' },
  };
  if (mut) mut(sv);
  return { services: sv };
}

async function services() {
  // T-15: fixed 6-key payload, one down -> count unchanged, new wording
  let c = svcContext();
  c.ctl.payload = svcPayload(sv => { sv.qgen.ok = false; sv.qgen.upstream_ok = false; sv.qgen.error = '401'; });
  await vm.runInContext('refreshServices(true)', c.s);
  assert.equal(c.boxes['#svcTxt'].textContent, '5/6 đầu kiểm tra sức khỏe', 'T-15 header: ' + c.boxes['#svcTxt'].textContent);
  assert.equal(c.boxes['#ovSvcTxt'].textContent, '5/6 đầu kiểm tra sức khỏe', 'T-15 chip: ' + c.boxes['#ovSvcTxt'].textContent);
  assert(c.boxes['#modelLoad'].innerHTML.includes('api (tự kiểm tra)'), 'T-15 api suffix in modelLoad: ' + c.boxes['#modelLoad'].innerHTML);
  assert(c.boxes['#diagSvc'].innerHTML.includes('api (tự kiểm tra)'), 'T-15 api suffix in diag: ' + c.boxes['#diagSvc'].innerHTML);
  assert.equal(c.boxes['#ovRerankNote'].textContent, 'ổn định', 'K-21 kept: reranker ok');

  // T-16: upstream_ok null / false / true -> three distinct faces
  const faces = {};
  for (const [name, val] of [['null', null], ['false', false], ['true', true]]) {
    const cc = svcContext();
    // pkg3 report: qgen is driven with the same upstream state, otherwise its
    // 'Upstream: ổn' (upstream_ok=true in the base payload) makes the whole-face
    // null assertion below unsatisfiable regardless of the qwen rendering.
    cc.ctl.payload = svcPayload(sv => { sv.qwen.upstream_ok = val; sv.qgen.upstream_ok = val; if (val === false) { sv.qwen.ok = false; sv.qgen.ok = false; } });
    await vm.runInContext('refreshServices(true)', cc.s);
    faces[name] = cc.boxes['#modelLoad'].innerHTML + '|' + cc.boxes['#diagSvc'].innerHTML;
  }
  assert(faces['null'].includes('chưa rõ'), 'T-16 null face must say chưa rõ: ' + faces['null']);
  assert(faces['false'].includes('Upstream: lỗi'), 'T-16 false face: ' + faces['false']);
  assert(faces['true'].includes('Upstream: ổn'), 'T-16 true face: ' + faces['true']);
  assert(faces['null'] !== faces['false'] && faces['null'] !== faces['true'] && faces['false'] !== faces['true'], 'T-16 three faces must differ');
  assert(!faces['null'].includes('Upstream: ổn'), 'T-16 null must not claim ổn');

  // DQ-1: upstream_ok false/true -> split faces, row-scoped. Completes the
  // 7-face matrix; the other 5 faces live in .cjs L283-298.
  for (const [name, val] of [['false', false], ['true', true]]) {
    const cc = svcContext();
    cc.ctl.payload = svcPayload(sv => { sv.qwen.upstream_ok = val; sv.qgen.upstream_ok = val; if (val === false) { sv.qwen.ok = false; sv.qgen.ok = false; sv.qwen.error = 'upstream down'; } else { sv.qwen.model = 'qwen-test.gguf'; } });
    await vm.runInContext('refreshServices(true)', cc.s);
    const panel = cc.boxes['#modelLoad'].innerHTML.split('<span>qwen</span>')[1].split('<span>bge</span>')[0];
    const row = cc.boxes['#diagSvc'].innerHTML.split('<tr>').find(v => v.includes('</i>qwen</td>'));
    if (val === false) {
      assert(panel.includes('Local: chạy · Upstream: lỗi'), 'DQ-1 false panel: ' + panel);
      assert(panel.includes('width:8%'), 'DQ-1 false panel width: ' + panel);
      assert(panel.includes('class="tag red"'), 'DQ-1 false panel tag: ' + panel);
      assert(row.includes('Local: chạy · Upstream: lỗi'), 'DQ-1 false row: ' + row);
      assert(row.includes('upstream down'), 'DQ-1 false row error: ' + row);
      assert(row.includes('class="dot wr"'), 'DQ-1 false row dot: ' + row);
    } else {
      assert(panel.includes('Local: chạy · Upstream: ổn'), 'DQ-1 true panel: ' + panel);
      assert(panel.includes('width:100%'), 'DQ-1 true panel width: ' + panel);
      assert(panel.includes('class="tag blu"'), 'DQ-1 true panel tag: ' + panel);
      assert(row.includes('qwen-test.gguf'), 'DQ-1 true row model: ' + row);
      assert(row.includes('class="dot ok"'), 'DQ-1 true row dot: ' + row);
    }
  }

  // T-17: upstream_stale true vs false -> visibly different verdict
  const st = svcContext();
  st.ctl.payload = svcPayload(sv => { sv.qwen.upstream_stale = true; });
  await vm.runInContext('refreshServices(true)', st.s);
  assert(st.boxes['#modelLoad'].innerHTML.includes('dữ liệu cũ'), 'T-17 stale mark in modelLoad: ' + st.boxes['#modelLoad'].innerHTML);
  assert(st.boxes['#diagSvc'].innerHTML.includes('dữ liệu cũ'), 'T-17 stale mark in diag: ' + st.boxes['#diagSvc'].innerHTML);
  const fr = svcContext();
  fr.ctl.payload = svcPayload(null);
  await vm.runInContext('refreshServices(true)', fr.s);
  assert(!fr.boxes['#modelLoad'].innerHTML.includes('dữ liệu cũ'), 'T-17 fresh has no stale mark');
  assert(!fr.boxes['#diagSvc'].innerHTML.includes('dữ liệu cũ'), 'T-17 fresh diag has no stale mark');

  // T-39: success -> failure syncs every element -> success restores all
  const c39 = svcContext();
  c39.ctl.payload = svcPayload(sv => { sv.qgen.ok = false; sv.qgen.upstream_ok = false; sv.qgen.error = '401'; });
  await vm.runInContext('refreshServices(true)', c39.s);
  assert(c39.boxes['#ovAlerts'].innerHTML.includes('qgen'), 'T-39 setup alert: ' + c39.boxes['#ovAlerts'].innerHTML);
  c39.ctl.mode = 'err';
  await vm.runInContext('refreshServices(true)', c39.s);
  assert.equal(c39.boxes['#svcTxt'].textContent, 'mất kết nối :8082', 'T-39 header');
  assert.equal(c39.boxes['#ovSvcTxt'].textContent, 'mất kết nối', 'T-39 overview chip: ' + c39.boxes['#ovSvcTxt'].textContent);
  assert.equal(c39.boxes['#ovSvcChip .dot'].className, 'dot wr', 'T-39 overview dot');
  assert(c39.boxes['#ovAlerts'].innerHTML.includes('mất kết nối'), 'T-39 panel: ' + c39.boxes['#ovAlerts'].innerHTML);
  assert(!c39.boxes['#ovAlerts'].innerHTML.includes('qgen'), 'T-39 panel must drop the old banner');
  assert.equal(c39.boxes['#ovRerankNote'].textContent, 'chưa rõ', 'T-39 rerank note: ' + c39.boxes['#ovRerankNote'].textContent);
  assert.equal(c39.boxes['#svcModelChip'].textContent, 'mất kết nối', 'T-39 model chip');
  assert(c39.boxes['#modelLoad'].innerHTML.includes('mất kết nối'), 'T-39 modelLoad');
  assert(c39.boxes['#diagSvc'].innerHTML.includes('mất kết nối'), 'T-39 diagSvc');
  c39.ctl.mode = 'ok';
  c39.ctl.payload = svcPayload(null);
  await vm.runInContext('refreshServices(true)', c39.s);
  assert.equal(c39.boxes['#ovSvcTxt'].textContent, '6/6 đầu kiểm tra sức khỏe', 'T-39 restore chip');
  assert(c39.boxes['#ovAlerts'].innerHTML.includes('Tất cả dịch vụ ổn định'), 'T-39 restore panel: ' + c39.boxes['#ovAlerts'].innerHTML);
  assert.equal(c39.boxes['#ovRerankNote'].textContent, 'ổn định', 'T-39 restore rerank note');
  assert(!c39.boxes['#modelLoad'].innerHTML.includes('mất kết nối'), 'T-39 restore modelLoad');

  // QGEN-BADGE-1: sanitized payload (BE fix output) shows the short label
  const cq1 = svcContext();
  cq1.ctl.payload = svcPayload(sv => { sv.qgen.ok = false; sv.qgen.upstream_ok = false; sv.qgen.upstream_error_class = 'transient'; sv.qgen.error = '502 Bad Gateway'; });
  await vm.runInContext('refreshServices(true)', cq1.s);
  assert(cq1.boxes['#ovAlerts'].innerHTML.includes('Upstream qgen lỗi'), 'QGEN-BADGE-1 badge title: ' + cq1.boxes['#ovAlerts'].innerHTML);
  assert(cq1.boxes['#ovAlerts'].innerHTML.includes('502 Bad Gateway'), 'QGEN-BADGE-1 badge detail: ' + cq1.boxes['#ovAlerts'].innerHTML);
  assert(!cq1.boxes['#ovAlerts'].innerHTML.includes('<html'), 'QGEN-BADGE-1 badge must not contain markup');
  assert(cq1.boxes['#diagSvc'].innerHTML.includes('502 Bad Gateway'), 'QGEN-BADGE-1 diag detail: ' + cq1.boxes['#diagSvc'].innerHTML);
  assert(!cq1.boxes['#diagSvc'].innerHTML.includes('<html'), 'QGEN-BADGE-1 diag must not contain markup');

  // QGEN-BADGE-2: unsanitized payload (old server) -> FE guard shows the
  // upstream_error_class label instead of the raw HTML page on both surfaces
  const cq2 = svcContext();
  cq2.ctl.payload = svcPayload(sv => { sv.qgen.ok = false; sv.qgen.upstream_ok = false; sv.qgen.upstream_error_class = 'transient'; sv.qgen.error = '<html>\n<head><title>502 Bad Gateway</title></head>\n<body><center><h1>502 Bad Gateway</h1></center></body></html>'; });
  await vm.runInContext('refreshServices(true)', cq2.s);
  assert(!cq2.boxes['#ovAlerts'].innerHTML.includes('<html'), 'QGEN-BADGE-2 badge must not contain raw markup: ' + cq2.boxes['#ovAlerts'].innerHTML);
  assert(!cq2.boxes['#ovAlerts'].innerHTML.includes('<head>'), 'QGEN-BADGE-2 badge must not contain head tag');
  assert(cq2.boxes['#ovAlerts'].innerHTML.includes('upstream transient'), 'QGEN-BADGE-2 badge shows class label: ' + cq2.boxes['#ovAlerts'].innerHTML);
  assert(!cq2.boxes['#diagSvc'].innerHTML.includes('<html'), 'QGEN-BADGE-2 diag must not contain raw markup: ' + cq2.boxes['#diagSvc'].innerHTML);
  assert(cq2.boxes['#diagSvc'].innerHTML.includes('upstream transient'), 'QGEN-BADGE-2 diag shows class label: ' + cq2.boxes['#diagSvc'].innerHTML);

  // QGEN-BADGE-3: plain-text error keeps the existing display behaviour
  const cq3 = svcContext();
  cq3.ctl.payload = svcPayload(sv => { sv.qgen.ok = false; sv.qgen.upstream_ok = false; sv.qgen.upstream_error_class = 'transient'; sv.qgen.error = 'upstream timeout after 30s'; });
  await vm.runInContext('refreshServices(true)', cq3.s);
  assert(cq3.boxes['#ovAlerts'].innerHTML.includes('upstream timeout after 30s'), 'QGEN-BADGE-3 badge keeps plain text: ' + cq3.boxes['#ovAlerts'].innerHTML);
  assert(cq3.boxes['#diagSvc'].innerHTML.includes('upstream timeout after 30s'), 'QGEN-BADGE-3 diag keeps plain text: ' + cq3.boxes['#diagSvc'].innerHTML);
}

/* ---------------- throughput slice ---------------- */
const tpsStart = html.indexOf('let TPS_HIST');
assert(tpsStart > 0, 'TPS slice not found');
const tpsEnd = html.indexOf('function startModelPoll', tpsStart);
assert(tpsEnd > tpsStart, 'TPS slice end not found');
const tpsSrc = html.slice(tpsStart, tpsEnd);

function tpsContext() {
  const ctx2d = { moves: 0, lines: 0, beginPath() {}, clearRect() {}, setTransform() {},
    stroke() {}, moveTo() { this.moves++; }, lineTo() { this.lines++; } };
  const spark = { getContext: () => ctx2d, getBoundingClientRect: () => ({ width: 200, height: 64 }), width: 0, height: 0 };
  const boxes = boxMap(['#ovTps', '#ovTpsUnit', '#ovTpsLbl', '#ovTpsAge', '#mTps', '#mTpsAge']);
  boxes['#ovSpark'] = spark;
  const ctl = { now: 1000000 };
  const sandbox = {
    console, Math, Number, isFinite,
    $: id => boxes[id] || null,
    window: { devicePixelRatio: 1 },
    drawSparkEmpty: () => {},
    Date: { now: () => ctl.now },
  };
  vm.createContext(sandbox);
  vm.runInContext(tpsSrc, sandbox);
  return { s: sandbox, boxes, ctl, ctx2d };
}
const RR = v => ({ embed: { reranker: { pairs_per_s: v }, qwen: { tok_per_s: null, busy: false }, bge: {} } });
const QW = v => ({ embed: { reranker: { pairs_per_s: null }, qwen: { tok_per_s: v, busy: true }, bge: {} } });
const NONE = { embed: { reranker: { pairs_per_s: null }, qwen: { tok_per_s: null, busy: false }, bge: {} } };

function tps() {
  // T-28: unit on the visible face; source switch breaks the sparkline run
  let c = tpsContext();
  vm.runInContext(`updateTps(${JSON.stringify(RR(5.5))})`, c.s);
  assert.equal(c.boxes['#ovTps'].textContent, '5.5', 'T-28 value: ' + c.boxes['#ovTps'].textContent);
  assert.equal(c.boxes['#ovTpsUnit'].textContent, 'rerank pairs/s', 'T-28 unit rerank: ' + c.boxes['#ovTpsUnit'].textContent);
  assert.equal(c.boxes['#ovTpsLbl'].textContent, 'rerank pairs/s', 'T-28 panel label follows source: ' + c.boxes['#ovTpsLbl'].textContent);
  vm.runInContext(`updateTps(${JSON.stringify(QW(7.5))})`, c.s);
  assert.equal(c.boxes['#ovTpsUnit'].textContent, 'qwen tok/s', 'T-28 unit qwen: ' + c.boxes['#ovTpsUnit'].textContent);
  assert.equal(c.boxes['#ovTpsLbl'].textContent, 'qwen tok/s', 'T-28 label qwen');
  const hist = vm.runInContext('TPS_HIST', c.s);
  assert(hist.includes(null), 'T-28 sparkline series must be cut at source switch: ' + JSON.stringify(hist));
  assert.equal(c.ctx2d.lines, 0, 'T-28 no line segment may join the two units');

  // T-42: sample -> source dries up -> last number carries a growing age stamp
  c = tpsContext();
  vm.runInContext(`updateTps(${JSON.stringify(RR(5.5))})`, c.s);
  assert.equal(c.boxes['#ovTpsAge'].textContent, '', 'T-42 fresh sample has no age stamp');
  c.ctl.now += 45000;
  vm.runInContext(`updateTps(${JSON.stringify(NONE)})`, c.s);
  assert.equal(c.boxes['#ovTps'].textContent, '5.5', 'T-42 last value stays but stamped');
  assert(c.boxes['#ovTpsAge'].textContent.includes('cách đây 45s'), 'T-42 age stamp: ' + c.boxes['#ovTpsAge'].textContent);
  assert(!/waiting for first live sample|qwen busy/.test(c.boxes['#ovTps'].title), 'T-42 tooltip must not claim current state: ' + c.boxes['#ovTps'].title);
  assert(c.boxes['#ovTps'].title.includes('cách đây'), 'T-42 tooltip carries the age: ' + c.boxes['#ovTps'].title);
  c.ctl.now += 60000;
  vm.runInContext(`updateTps(${JSON.stringify(NONE)})`, c.s);
  assert(c.boxes['#ovTpsAge'].textContent.includes('cách đây 1p45s'), 'T-42 age grows with the clock: ' + c.boxes['#ovTpsAge'].textContent);
  // mTps branch: it never had a qwen sample in this context -> old tooltip only
  assert.equal(c.boxes['#mTps'].title, 'qwen idle or between tasks', 'T-42 mTps never-sampled tooltip kept');
  vm.runInContext(`updateTps(${JSON.stringify(QW(7.5))})`, c.s);
  assert.equal(c.boxes['#ovTpsAge'].textContent, '', 'T-42 new sample clears the stamp');
  assert.equal(c.boxes['#mTps'].textContent, '7.5', 'T-42 mTps live value');
  c.ctl.now += 30000;
  vm.runInContext(`updateTps(${JSON.stringify(NONE)})`, c.s);
  assert(c.boxes['#mTpsAge'].textContent.includes('cách đây 30s'), 'T-42 mTps age stamp: ' + c.boxes['#mTpsAge'].textContent);
  assert(c.boxes['#mTps'].title.includes('cách đây'), 'T-42 mTps tooltip carries the age');

  // never sampled: the two legacy tooltips are the only ones allowed
  c = tpsContext();
  vm.runInContext(`updateTps(${JSON.stringify(NONE)})`, c.s);
  assert.equal(c.boxes['#ovTps'].title, 'waiting for first live sample');
  assert.equal(c.boxes['#ovTpsAge'].textContent, '');
  const busy = { embed: { reranker: { pairs_per_s: null }, qwen: { tok_per_s: null, busy: true }, bge: {} } };
  vm.runInContext(`updateTps(${JSON.stringify(busy)})`, c.s);
  assert.equal(c.boxes['#ovTps'].title, 'qwen busy — chưa có mẫu tok/s');
}

/* ---------------- services cadence slice (K-19) ---------------- */
function cadence() {
  const tickStart = html.indexOf('let SVC_POLL_N');
  assert(tickStart > 0, 'K-19 svcPollTick counter not found');
  const tickEnd = html.indexOf('async function refreshServices', tickStart);
  assert(tickEnd > tickStart, 'K-19 slice end not found');
  let calls = 0;
  const sandbox = { cur: 'overview', refreshServices: () => { calls++; } };
  vm.createContext(sandbox);
  vm.runInContext(html.slice(tickStart, tickEnd), sandbox);
  for (let i = 0; i < 4; i++) vm.runInContext('svcPollTick()', sandbox);
  assert.equal(calls, 0, 'T-19 no refresh before the 5th poll tick');
  vm.runInContext('svcPollTick()', sandbox);
  assert.equal(calls, 1, 'T-19 one refresh at tick 5 (=30s)');
  for (let i = 0; i < 5; i++) vm.runInContext('svcPollTick()', sandbox);
  assert.equal(calls, 2, 'T-19 second refresh at tick 10 (=60s)');
  sandbox.cur = 'model';
  for (let i = 0; i < 5; i++) vm.runInContext('svcPollTick()', sandbox);
  assert.equal(calls, 2, 'T-19 no services refresh while off the overview tab');
}

(async () => { await services(); tps(); cadence(); console.log('PASS: pkg3 T-15/T-16/T-17/T-39 services, DQ-1 split faces, T-28/T-42 throughput, T-19 cadence'); })()
  .catch(e => { console.error(e && e.stack || e); process.exit(1); });
