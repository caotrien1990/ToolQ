'use strict';
/* T-14p (recorded limit of K-14, FIXED in Pha C lane T-14p): a
   /service_health payload MISSING one tile must not let the header
   claim full-ok. The header denominator is the fixed EXPECTED set of
   6 tiles that BE _service_health builds (api, qwen, bge, bge_8094,
   qgen, reranker in bin/clm_librarian_api.py) -- a tile absent from
   the payload was never checked, so it counts as NOT ok: header
   "5/6", warning dot, and the alerts panel must name the missing
   tile instead of claiming "all stable". Edge cases below also pin:
   full 6 with one down -> "5/6" (unchanged), full 6 all ok -> "6/6"
   + all-stable (unchanged), empty / multi-missing payloads -> no
   all-stable claim and no render crash. */
const assert = require('node:assert/strict'), fs = require('node:fs'),
      path = require('node:path'), vm = require('node:vm');
const root = process.env.TOOLQ_PKG3_SOURCE;
const html = fs.readFileSync(path.join(root, 'toolQ_UI/Qwen_html_20260819_council.html'), 'utf8');
const start = html.indexOf('async function refreshServices');
assert(start > 0, 'refreshServices not found');
const end = html.indexOf('\n/* ═', start);
const src = html.slice(start, end);

function el() { return { textContent: '', innerHTML: '', title: '', className: '', style: {} }; }
const ids = ['#svcTxt', '#svcChip .dot', '#ovSvcTxt', '#ovSvcChip .dot',
  '#svcModelChip', '#ovAlerts', '#ovRerankNote', '#modelLoad', '#diagSvc'];

function fullSv() {
  return {
    api: { ok: true, status: 200 },
    qwen: { ok: true, upstream_ok: true, upstream_stale: false },
    bge: { ok: true }, bge_8094: { ok: true },
    qgen: { ok: true, upstream_ok: true, upstream_stale: false },
    reranker: { ok: true, state: 'ready' },
  };
}

async function run(payload) {
  const boxes = {};
  for (const id of ids) boxes[id] = el();
  const sandbox = {
    console, JSON, Math, Number, String,
    $: id => boxes[id] || null,
    esc: s => String(s),
    toast: () => {},
    TQ: { svc: null, api: { get: async () => payload, err: e => 'ERR' } },
  };
  vm.createContext(sandbox);
  vm.runInContext(src, sandbox);
  await vm.runInContext('refreshServices(true)', sandbox);
  return boxes;
}

(async () => {
  // A: reranker tile MISSING; the other five all ok (original scenario)
  const miss = fullSv(); delete miss.reranker;
  let b = await run({ services: miss });
  const header = b['#svcTxt'].textContent;
  const dot = b['#svcChip .dot'].className;
  const panel = b['#ovAlerts'].innerHTML;
  assert(!(header.startsWith('5/5') && dot === 'dot ok'),
    `missing tile must not show full-ok header: "${header}" dot="${dot}"`);
  assert(!panel.includes('Tất cả dịch vụ ổn định'),
    'panel must not claim all-stable when a tile was never checked: ' + panel);
  assert.equal(header, '5/6 đầu kiểm tra sức khỏe', 'missing tile header must use expected denominator 6: ' + header);
  assert.equal(b['#ovSvcTxt'].textContent, '5/6 đầu kiểm tra sức khỏe', 'overview chip must match header: ' + b['#ovSvcTxt'].textContent);
  assert.equal(dot, 'dot wr', 'missing tile dot must be warning, not ok: ' + dot);
  assert.equal(b['#ovSvcChip .dot'].className, 'dot wr', 'overview dot must be warning');
  assert(panel.includes('reranker'), 'panel must name the missing tile: ' + panel);
  assert(panel.includes('chưa rõ'), 'panel must present the missing tile as unknown, not down/stable: ' + panel);
  assert.equal(b['#ovRerankNote'].textContent, 'chậm/lỗi', 'missing reranker must not be noted as stable');

  // B: full 6 tiles, one down -> "5/6" + not all-stable (behaviour kept)
  const down = fullSv(); down.qgen.ok = false; down.qgen.upstream_ok = false; down.qgen.error = '401';
  b = await run({ services: down });
  assert.equal(b['#svcTxt'].textContent, '5/6 đầu kiểm tra sức khỏe', 'one-down header: ' + b['#svcTxt'].textContent);
  assert.equal(b['#svcChip .dot'].className, 'dot wr', 'one-down dot');
  assert(!b['#ovAlerts'].innerHTML.includes('Tất cả dịch vụ ổn định'), 'one-down panel must not claim all-stable');

  // C: full 6 tiles, all ok -> "6/6" + green dot + all-stable (behaviour kept)
  b = await run({ services: fullSv() });
  assert.equal(b['#svcTxt'].textContent, '6/6 đầu kiểm tra sức khỏe', 'all-ok header: ' + b['#svcTxt'].textContent);
  assert.equal(b['#svcChip .dot'].className, 'dot ok', 'all-ok dot');
  assert(b['#ovAlerts'].innerHTML.includes('Tất cả dịch vụ ổn định'), 'all-ok panel must claim all-stable');

  // D: empty payload -> "0/6", no all-stable, no crash
  b = await run({ services: {} });
  assert.equal(b['#svcTxt'].textContent, '0/6 đầu kiểm tra sức khỏe', 'empty header: ' + b['#svcTxt'].textContent);
  assert.equal(b['#svcChip .dot'].className, 'dot wr', 'empty dot must not be green');
  assert(!b['#ovAlerts'].innerHTML.includes('Tất cả dịch vụ ổn định'), 'empty panel must not claim all-stable');
  b = await run({});
  assert.equal(b['#svcTxt'].textContent, '0/6 đầu kiểm tra sức khỏe', 'no-services header: ' + b['#svcTxt'].textContent);
  assert(!b['#ovAlerts'].innerHTML.includes('Tất cả dịch vụ ổn định'), 'no-services panel must not claim all-stable');

  // E: several tiles missing (only api + qwen present, both ok) -> "2/6"
  const few = { api: { ok: true, status: 200 }, qwen: { ok: true, upstream_ok: true, upstream_stale: false } };
  b = await run({ services: few });
  assert.equal(b['#svcTxt'].textContent, '2/6 đầu kiểm tra sức khỏe', 'multi-missing header: ' + b['#svcTxt'].textContent);
  assert.equal(b['#svcChip .dot'].className, 'dot wr', 'multi-missing dot');
  assert(!b['#ovAlerts'].innerHTML.includes('Tất cả dịch vụ ổn định'), 'multi-missing panel must not claim all-stable');

  console.log('PASS: T-14p missing tile is not presented as full-ok');
})().catch(e => { console.error(e && e.stack || e); process.exit(1); });
