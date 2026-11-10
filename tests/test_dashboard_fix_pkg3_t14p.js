'use strict';
/* T-14p (recorded limit of K-14): a /service_health payload MISSING one
   tile must not let the header claim full-ok. Desired behaviour: with
   one of the 6 fixed tiles absent, the header must not present the
   remaining 5/5 as all-ok (green dot) and the alerts panel must not
   claim "all stable" while a service was never checked.
   Current code counts only the keys PRESENT in the payload, so this
   test is expected to FAIL until a future lane fixes the mechanism. */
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
const boxes = {};
for (const id of ids) boxes[id] = el();

const sv = { // reranker tile MISSING; the other five all ok
  api: { ok: true, status: 200 },
  qwen: { ok: true, upstream_ok: true, upstream_stale: false },
  bge: { ok: true }, bge_8094: { ok: true },
  qgen: { ok: true, upstream_ok: true, upstream_stale: false },
};
const sandbox = {
  console, JSON, Math, Number, String,
  $: id => boxes[id] || null,
  esc: s => String(s),
  toast: () => {},
  TQ: { svc: null, api: { get: async () => ({ services: sv }), err: e => 'ERR' } },
};
vm.createContext(sandbox);
vm.runInContext(src, sandbox);

(async () => {
  await vm.runInContext('refreshServices(true)', sandbox);
  const header = boxes['#svcTxt'].textContent;
  const dot = boxes['#svcChip .dot'].className;
  const panel = boxes['#ovAlerts'].innerHTML;
  assert(!(header.startsWith('5/5') && dot === 'dot ok'),
    `missing tile must not show full-ok header: "${header}" dot="${dot}"`);
  assert(!panel.includes('Tất cả dịch vụ ổn định'),
    'panel must not claim all-stable when a tile was never checked: ' + panel);
  console.log('PASS: T-14p missing tile is not presented as full-ok');
})().catch(e => { console.error(e && e.stack || e); process.exit(1); });
