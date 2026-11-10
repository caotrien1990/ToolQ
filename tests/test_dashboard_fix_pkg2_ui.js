'use strict';
/* Pkg2 FE harness (K-04/K-09/K-10): run renderDistill from the real UI file
   in a vm with stub DOM, feed it distill payloads, assert the visible text.
   - K-04: main queue number = queue_count; detail line carries the Q-2
     breakdown sentence with labelled denominators.
   - K-09: the "cap nhat" stamp equals the payload computed_at, not the
     client poll time (payload computed 120s before the poll).
   - K-10: when the payload is last-good (dFresh=false) the stale wording
     "ban gan nhat - chua cap nhat duoc" appears at all 3 positions
     (panel title #ovDistillH, detail line, points-card foot via
     ovQueueText); when fresh, nowhere; tooltip never says "last good"
     when the panel never had data (pct==null).
   - Unknown fields (queue_count absent) render as a dash, never fake 0. */
const assert = require('node:assert/strict'), fs = require('node:fs'),
      path = require('node:path'), vm = require('node:vm');
const root = process.env.TOOLQ_PKG2_SOURCE;
const html = fs.readFileSync(path.join(root, 'toolQ_UI/Qwen_html_20260819_council.html'), 'utf8');
const start = html.indexOf('let LAST_OPS=null'), end = html.indexOf('function ovAgeStr', start);
assert(start > 0 && end > start, 'renderDistill slice not found');
const STALE = 'bản gần nhất — chưa cập nhật được';

function context() {
  const fill = { style: {}, classList: { remove() {}, add() {} } };
  const boxes = {
    '#ovDistillFill': fill,
    '#ovDistillH': { textContent: '', title: '' },
    '#ovDistillTxt': { innerHTML: '', textContent: '' },
    '#ovRaw2': { textContent: '' },
  };
  const sandbox = { console, Date, Number, JSON, Math, isFinite,
    $: id => boxes[id], $$: () => [], nf: v => String(v), TQ: {} };
  vm.createContext(sandbox);
  vm.runInContext(html.slice(start, end), sandbox);
  return { s: sandbox, boxes };
}

const BD = { captured: 2, distilled_z4_requeue: 1, distilled_other: 2, skipped: 1, unindexable: 1 };
function payload(computedAt) {
  return { pct: 30, total_raw: 10, distilled: 3, queue_count: 3, pend: 7,
           pending_breakdown: { ...BD }, computed_at: computedAt };
}

function main() {
  // ---- fresh payload, computed_at 120s before poll time (K-09/K-04) ----
  const computedAt = new Date(Date.now() - 120000).toISOString().replace(/\.\d+Z$/, 'Z');
  const expectedTs = new Date(computedAt).toTimeString().slice(0, 8);
  const pollTs = new Date().toTimeString().slice(0, 8);
  assert.notEqual(expectedTs, pollTs, 'test setup: stamps must differ');
  let c = context();
  vm.runInContext(`LAST_OPS={distill:${JSON.stringify(payload(computedAt))}};LAST_OPS_AT=Date.now();renderDistill();`, c.s);
  let txt = c.boxes['#ovDistillTxt'].innerHTML;
  assert(txt.includes('cập nhật ' + expectedTs), 'K-09 stamp must be computed_at: ' + txt);
  assert(!txt.includes('cập nhật ' + pollTs), 'K-09 stamp must not be poll time: ' + txt);
  assert(txt.includes('Chờ chắt lọc 3 (gồm 2 lượt mới + 1 lượt Z4 nhặt lại)'), 'K-04 queue sentence: ' + txt);
  assert(txt.includes('Tổng chưa có điểm 7: đã chắt lọc nhưng điểm đã dọn 2 · đã bỏ qua 1 · không lập chỉ mục được 1'), 'K-04 breakdown: ' + txt);
  assert(!txt.includes(STALE), 'fresh detail must carry no stale wording');
  assert.equal(c.boxes['#ovDistillH'].textContent, '30%');
  assert.equal(c.boxes['#ovDistillH'].title, 'live');
  assert.equal(c.s.TQ.pend, 3, 'TQ.pend now carries queue_count for #ovRaw2');
  assert.equal(typeof c.s.ovQueueText, 'function', 'ovQueueText helper must exist');
  assert.equal(c.s.ovQueueText(), '3', 'fresh #ovRaw2 text');

  // ---- same payload served as last-good (K-10, all 3 positions) ----
  vm.runInContext('LAST_OPS=null;renderDistill();', c.s);
  assert(c.boxes['#ovDistillH'].textContent.includes(STALE), 'pos1 title: ' + c.boxes['#ovDistillH'].textContent);
  assert.equal(c.boxes['#ovDistillH'].title, 'last good');
  txt = c.boxes['#ovDistillTxt'].innerHTML;
  assert(txt.includes(STALE), 'pos2 detail line: ' + txt);
  assert(txt.includes('cập nhật ' + expectedTs), 'last-good stamp stays its own computed_at: ' + txt);
  assert(c.s.ovQueueText().includes(STALE) && c.s.ovQueueText().includes('3'), 'pos3 foot: ' + c.s.ovQueueText());

  // ---- never had data: pct==null tooltip must not say "last good" ----
  c = context();
  vm.runInContext('LAST_OPS={distill:{pct:null,total_raw:null,distilled:null}};LAST_OPS_AT=Date.now();renderDistill();', c.s);
  assert.equal(c.boxes['#ovDistillH'].textContent, '—');
  assert(!/last good/.test(c.boxes['#ovDistillH'].title), 'tooltip: ' + c.boxes['#ovDistillH'].title);
  assert.equal(c.s.ovQueueText(), '—');

  // ---- fields absent (BE has no data yet): dashes, never fake 0 ----
  c = context();
  const noFields = { pct: 30, total_raw: 10, distilled: 3, computed_at: computedAt };
  vm.runInContext(`LAST_OPS={distill:${JSON.stringify(noFields)}};LAST_OPS_AT=Date.now();renderDistill();`, c.s);
  txt = c.boxes['#ovDistillTxt'].innerHTML;
  assert(txt.includes('Chờ chắt lọc — (gồm — lượt mới + — lượt Z4 nhặt lại)'), 'unknown queue renders dash: ' + txt);
  assert(txt.includes('Tổng chưa có điểm —'), 'unknown pend renders dash: ' + txt);
  assert.equal(c.s.TQ.pend, null);
  assert.equal(c.s.ovQueueText(), '—');

  console.log('PASS: pkg2 K-04 queue/breakdown, K-09 computed_at stamp, K-10 stale wording x3 + tooltip, unknown=dash');
}
main();
