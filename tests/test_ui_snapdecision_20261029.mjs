// Sprint 1 (museR fix ToolQ clusters A+B+C, 2026-10-29): behavioral tests for
// snapDecision (B12b) and the restructured pending computation (B9).
// Extraction discipline: the functions under test are EXTRACTED from the real
// HTML file — never re-typed copies — so a regression in the shipped source
// fails here. Usage: node test_ui_snapdecision_20261029.mjs [path-to-html]
// Default path: ../toolQ_UI/Qwen_html_20260819_council.html relative to tests/.
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const here = dirname(fileURLToPath(import.meta.url));
const htmlPath = process.argv[2] || join(here, '..', 'toolQ_UI', 'Qwen_html_20260819_council.html');
const html = readFileSync(htmlPath, 'utf8');

let failures = 0;
const check = (name, cond, detail = '') => {
  console.log(`${cond ? 'PASS' : 'FAIL'} ${name}${detail ? ' — ' + detail : ''}`);
  if (!cond) failures++;
};

// Brace-matching extraction of a top-level function declaration.
function extractFn(src, header) {
  const at = src.indexOf(header);
  if (at < 0) return null;
  const open = src.indexOf('{', at);
  let depth = 0, inStr = null, esc = false;
  for (let i = open; i < src.length; i++) {
    const ch = src[i];
    if (inStr) {
      if (esc) esc = false;
      else if (ch === '\\') esc = true;
      else if (ch === inStr) inStr = null;
      continue;
    }
    if (ch === "'" || ch === '"' || ch === '`') { inStr = ch; continue; }
    if (ch === '{') depth++;
    else if (ch === '}') { depth--; if (depth === 0) return src.slice(at, i + 1); }
  }
  return null;
}

// ── snapDecision truth table ────────────────────────────────────────────────
const fnText = extractFn(html, 'function snapDecision');
check('snapDecision extractable from the HTML', !!fnText);
if (fnText) {
  const snapDecision = new Function(fnText + '\nreturn snapDecision;')();
  const rows = [
    // [description, envelope, incomingEmpty, currentCount, expected]
    ['healthy, empty, has current',      { errors: [], snapshot: { stale: false } }, true, 5, { paint: true,  cache: true  }],
    ['healthy, empty, no current',       { errors: [], snapshot: { stale: false } }, true, 0, { paint: true,  cache: true  }],
    ['healthy, non-empty',               { errors: [], snapshot: { stale: false } }, false, 0, { paint: true, cache: true  }],
    ['errored, non-empty',               { errors: ['recent:X'], snapshot: { stale: false } }, false, 0, { paint: true, cache: true }],
    ['errored, empty, has current',      { errors: ['recent:X'], snapshot: { stale: false } }, true, 3, { paint: false, cache: false }],
    ['errored, empty, no current',       { errors: ['recent:X'], snapshot: { stale: false } }, true, 0, { paint: true,  cache: false }],
    ['stale, empty, has current',        { errors: [], snapshot: { stale: true } }, true, 3, { paint: false, cache: false }],
    ['stale, empty, no current',         { errors: [], snapshot: { stale: true } }, true, 0, { paint: true,  cache: false }],
    ['stale, non-empty',                 { errors: [], snapshot: { stale: true } }, false, 0, { paint: true,  cache: true  }],
    ['no snapshot field, empty, cur>0',  { errors: [] }, true, 2, { paint: true,  cache: true  }],
    ['no errors field, empty, cur>0',    {}, true, 2, { paint: true,  cache: true  }],
    ['never-published shape (errors [], stale, zones [])', { errors: [], snapshot: { stale: true }, zones: [] }, true, 6, { paint: false, cache: false }],
  ];
  for (const [name, r, empty, cur, want] of rows) {
    const got = snapDecision(r, empty, cur);
    check(`truth table: ${name}`, got.paint === want.paint && got.cache === want.cache,
      `got ${JSON.stringify(got)} want ${JSON.stringify(want)}`);
  }

  // ── browse instantiations (the two consultations, plan Sprint 1 fix 2) ──
  // counts-only degradation: lists arrive fine, counts all-null with errors,
  // previous counts exist -> counts decision must refuse the overwrite.
  const listsDec = snapDecision({ errors: ['live_count:X'] }, false, 7);
  check('browse lists consultation paints fresh lists', listsDec.paint === true && listsDec.cache === true);
  const countsDec = snapDecision({ errors: ['live_count:X'] }, true, 1);
  check('browse counts consultation refuses all-null overwrite', countsDec.cache === false);
  const prevCounts = { raw_turns: 98881, distilled_points: 584933 };
  const composed = countsDec.cache ? { raw_turns: null, distilled_points: null } : prevCounts;
  check('browse counts retention keeps the previous counts object', composed === prevCounts);
  // lists degradation: both lists empty with errors, previous lists exist.
  const listsDec2 = snapDecision({ errors: ['recent:X'] }, true, 4);
  check('browse lists consultation keeps previous lists on errored empty', listsDec2.paint === false && listsDec2.cache === false);
}

// ── B9: the restructured pend computation, extracted verbatim ───────────────
const pendMatch = html.match(/const pendNum=[\s\S]*?TQ\.pend=pendNum;/);
check('pend computation extractable from the HTML', !!pendMatch);
if (pendMatch) {
  const nf = (n) => 'FMT(' + n + ')';
  const run = (d) => {
    const TQ = {};
    new Function('d', 'nf', 'TQ', pendMatch[0])(d, nf, TQ);
    return TQ.pend;
  };
  check('pend: normal inputs give the numeric difference', run({ total_raw: 98881, distilled: 88123 }) === 10758);
  check('pend: clamp — total_raw < distilled gives 0, never negative', run({ total_raw: 100, distilled: 250 }) === 0);
  check('pend: null input resets to null', run({ total_raw: null, distilled: 5 }) === null);
  check('pend: value is a number, not the formatted string', typeof run({ total_raw: 10, distilled: 4 }) === 'number');
}

console.log(failures === 0 ? '\nALL PASS' : `\n${failures} FAILURE(S)`);
process.exit(failures === 0 ? 0 : 1);
