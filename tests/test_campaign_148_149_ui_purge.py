# pyright: reportArgumentType=false, reportGeneralTypeIssues=false, reportIndexIssue=false
# WHY: the DOM snapshot parsed by json.loads is typed object; the test drives it by
# the live snapshot shape (len/iterate/index), which pyright cannot narrow.
"""Regression contract for the live UI's destructive purge-all confirmation.

The Node driver evaluates only initDanger with inert DOM/API doubles. It never
opens the live UI or contacts the filter API.
"""
from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
UI = ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html"


def _init_danger_source() -> str:
    text = UI.read_text(encoding="utf-8")
    marker = "function initDanger(){"
    start = text.index(marker)
    opening = text.index("{", start)
    depth = 0
    quote: str | None = None
    escaped = False
    line_comment = False
    block_comment = False

    for index in range(opening, len(text)):
        char = text[index]
        following = text[index + 1] if index + 1 < len(text) else ""

        if line_comment:
            if char == "\n":
                line_comment = False
            continue
        if block_comment:
            if char == "*" and following == "/":
                block_comment = False
            continue
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = None
            continue
        if char in ("'", '"'):
            quote = char
            continue
        if char == "/" and following == "/":
            line_comment = True
            continue
        if char == "/" and following == "*":
            block_comment = True
            continue
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return text[start : index + 1]

    raise AssertionError("initDanger is not balanced")


_DRIVER = r"""
const input = JSON.parse(require("fs").readFileSync(0, "utf8"));
const elements = new Map(), events = {}, frames = new Map();
const posts = [], prompts = [], toasts = [];
const prefs = new Map([["toolq.prefs", '{"theme":"dark","page":"danger"}']]);
let flashes = 0, reloads = 0, now = 0, frameId = 0, settle;
function element(id) {
  if (!elements.has(id)) elements.set(id, {
    value: "", textContent: "", disabled: false, style: {}, handlers: {},
    addEventListener(type, handler) { this.handlers[type] = handler; },
  });
  return elements.get(id);
}
globalThis.$ = selector => element(String(selector).replace(/^#/, ""));
globalThis.$$ = () => [];
globalThis.addEventListener = (type, handler) => { events[type] = handler; };
globalThis.performance = {now: () => now};
globalThis.requestAnimationFrame = callback => { frames.set(++frameId, callback); return frameId; };
globalThis.cancelAnimationFrame = id => frames.delete(id);
globalThis.setTimeout = () => 1;
globalThis.window = {prompt(message, initial) { prompts.push({message, initial}); return input.confirmation; }};
globalThis.document = {createElement: () => ({className: "", remove() {}}),
  body: {appendChild() { flashes++; }}};
globalThis.localStorage = {removeItem: key => prefs.delete(key), clear: () => prefs.clear(),
  setItem: (key, value) => prefs.set(key, value), getItem: key => prefs.get(key)};
globalThis.location = {reload() { reloads++; }};
globalThis.toast = (...args) => toasts.push(args);
globalThis.TQ = {api: {
  post(path, payload, timeout) {
    posts.push({path, payload, timeout});
    return new Promise((resolve, reject) => {
      settle = () => input.outcome === "reject" ? reject(new Error("offline")) :
        resolve({ok: input.outcome !== "error", wal_checkpoint: "mock"});
    });
  }, err: error => String(error),
}};
eval(input.source);
const fire = (type) => element("pHold").handlers[type]({preventDefault() {}});
function tick(delta) {
  now += delta;
  const pending = [...frames.values()]; frames.clear();
  pending.forEach(callback => callback());
}
(async () => {
  initDanger();
  fire("mousedown");
  if (input.double) fire("touchstart");
  if (input.cancel) { tick(500); events[input.cancel](); }
  tick(1501);
  const pendingDisabled = element("pHold").disabled;
  if (input.double) { fire("mousedown"); tick(1501); }
  const beforeSettle = posts.length;
  if (settle) settle();
  await Promise.resolve(); await Promise.resolve();
  const finalDisabled = element("pHold").disabled;
  const initialPosts = posts.length;
  if (input.retry) {
    fire("mousedown"); tick(1501);
    if (settle) settle();
    await Promise.resolve(); await Promise.resolve();
  }
  process.stdout.write(JSON.stringify({posts, prompts, flashes, reloads, toasts,
    prefs: Object.fromEntries(prefs), pendingDisabled, finalDisabled, beforeSettle, initialPosts}));
})().catch(error => { console.error(error.stack || String(error)); process.exitCode = 1; });
"""


def _run_purge(confirmation: str | None, **scenario) -> dict[str, object]:
    node = shutil.which("node")
    assert node, "node is required for the inert UI purge contract driver"
    process = subprocess.run(
        [node, "-e", _DRIVER],
        input=json.dumps({"source": _init_danger_source(), "confirmation": confirmation, **scenario}),
        text=True, encoding="utf-8", capture_output=True, timeout=10, check=False,
    )
    assert process.returncode == 0, process.stderr
    return json.loads(process.stdout)


def _assert_prefs(result):
    assert result["prefs"] == {"toolq.prefs": '{"theme":"dark","page":"danger"}'}
    assert result["reloads"] == 0


@pytest.mark.parametrize("confirmation", [None, "", "purge_all", "PURGE_ALL "])
def test_purge_refuses_any_non_exact_typed_confirmation(confirmation):
    result = _run_purge(confirmation)
    assert len(result["prompts"]) == 1
    assert result["posts"] == []
    assert result["flashes"] == 0
    assert not result["finalDisabled"]
    _assert_prefs(result)


def test_purge_posts_only_after_exact_confirmation_and_keeps_preferences():
    result = _run_purge("PURGE_ALL")
    assert result["posts"] == [{
        "path": "/filter_purge", "payload": {"confirm": "PURGE_ALL", "actor": "ui-v7"},
        "timeout": 120000,
    }]
    assert result["pendingDisabled"] and not result["finalDisabled"]
    _assert_prefs(result)


def test_duplicate_press_and_pending_request_do_not_duplicate_purge():
    result = _run_purge("PURGE_ALL", double=True)
    assert result["beforeSettle"] == len(result["posts"]) == 1
    assert len(result["prompts"]) == 1
    _assert_prefs(result)


@pytest.mark.parametrize("cancel", ["mouseup", "touchend", "touchcancel", "blur"])
def test_releasing_short_hold_cancels_purge(cancel):
    result = _run_purge("PURGE_ALL", cancel=cancel)
    assert result["prompts"] == result["posts"] == []
    assert not result["finalDisabled"]
    _assert_prefs(result)


@pytest.mark.parametrize("outcome", ["error", "reject"])
def test_purge_failure_keeps_prefs_and_allows_explicit_retry(outcome):
    result = _run_purge("PURGE_ALL", outcome=outcome, retry=True)
    assert result["initialPosts"] == 1 and len(result["posts"]) == 2
    assert not result["finalDisabled"]
    assert any("Purge thất bại" in toast[0] for toast in result["toasts"])
    _assert_prefs(result)


# The id-selector delete shares initDanger. Its button state is only a hint: the
# handler must refuse on its own, run once per press, and never trade the undo
# handle of a real deletion for a reply that deleted nothing (no_match has no event).
_DELETE_DRIVER = r"""
const input = JSON.parse(require("fs").readFileSync(0, "utf8"));
const elements = new Map(), posts = [], toasts = [], undos = [], pending = [];
let browses = 0;
function element(id) {
  if (!elements.has(id)) elements.set(id, {
    value: "", textContent: "", disabled: false, style: {}, handlers: {},
    addEventListener(type, handler) { this.handlers[type] = handler; },
  });
  return elements.get(id);
}
globalThis.$ = selector => element(String(selector).replace(/^#/, ""));
globalThis.addEventListener = () => {};
globalThis.performance = {now: () => 0};
globalThis.requestAnimationFrame = () => 1;
globalThis.cancelAnimationFrame = () => {};
globalThis.setTimeout = () => 1;
globalThis.toast = (...args) => toasts.push(args);
globalThis.showUndo = event => undos.push(event);
globalThis.loadBrowse = () => { browses++; };
globalThis.TQ = {lastEventId: "E-prev", api: {
  post(path, payload) {
    posts.push({path, payload});
    return new Promise((resolve, reject) => pending.push(() => {
      const reply = input.replies[path];
      return reply === "reject" ? reject(new Error("offline")) : resolve(reply);
    }));
  }, err: error => String(error && error.message || error),
}};
eval(input.source);
const drain = async () => { for (let i = 0; i < 20; i++) await Promise.resolve(); };
async function settleAll() { while (pending.length) { pending.shift()(); await drain(); } }
(async () => {
  initDanger();
  const button = element("dDel");
  element("dIds").value = input.ids;
  element("dWord").value = input.word;
  element("dIds").handlers.input();
  const gateDisabled = button.disabled;
  if (input.force) button.disabled = false;
  button.onclick();
  const inflightDisabled = button.disabled;
  if (input.double) { button.onclick(); await drain(); button.onclick(); }
  await settleAll();
  process.stdout.write(JSON.stringify({posts, toasts, undos, browses, gateDisabled,
    inflightDisabled, finalDisabled: button.disabled, lastEventId: TQ.lastEventId,
    ids: element("dIds").value}));
})().catch(error => { console.error(error.stack || String(error)); process.exitCode = 1; });
"""

_PREVIEW_OK = {"ok": True, "result": "preview"}
_DELETED = {"ok": True, "result": "soft_deleted", "event_id": "E-new-0123456789", "affected": 3}


def _run_delete(ids="5 7", word="XOÁ", replies=None, **scenario) -> dict[str, object]:
    node = shutil.which("node")
    assert node, "node is required for the inert UI delete contract driver"
    replies = {"/filter_preview": _PREVIEW_OK, "/filter_delete": _DELETED, **(replies or {})}
    process = subprocess.run(
        [node, "-e", _DELETE_DRIVER],
        input=json.dumps({"source": _init_danger_source(), "ids": ids, "word": word,
                          "replies": replies, **scenario}),
        text=True, encoding="utf-8", capture_output=True, timeout=10, check=False,
    )
    assert process.returncode == 0, process.stderr
    return json.loads(process.stdout)


def test_delete_posts_preview_then_delete_and_records_the_real_event():
    result = _run_delete()
    assert [post["path"] for post in result["posts"]] == ["/filter_preview", "/filter_delete"]
    assert all(post["payload"]["raw_turn_ids"] == [5, 7] for post in result["posts"])
    assert result["lastEventId"] == "E-new-0123456789"
    assert result["undos"] == ["E-new-0123456789"]
    assert result["toasts"][-1][1] == "ok"
    assert result["ids"] == "" and result["finalDisabled"] and result["browses"] == 1


def test_delete_that_matched_nothing_keeps_the_previous_undo_handle():
    # Ids already soft-deleted resolve to no_match, which writes no event.
    no_match = {"ok": True, "result": "no_match", "affected": 0, "raw_turn_ids": [5, 7]}
    result = _run_delete(replies={"/filter_delete": no_match})
    assert result["lastEventId"] == "E-prev"
    assert result["undos"] == []
    assert result["toasts"][-1][1] == "wr"


@pytest.mark.parametrize("ids,word", [("", "XOÁ"), ("abc 0 -3", "XOÁ"), ("5", "XOA"), ("5", "")])
def test_delete_handler_refuses_an_unarmed_gate_even_if_the_button_is_enabled(ids, word):
    result = _run_delete(ids=ids, word=word, force=True)
    assert result["gateDisabled"]
    assert result["posts"] == []


def test_repeated_press_while_pending_sends_one_delete():
    result = _run_delete(double=True)
    assert [post["path"] for post in result["posts"]] == ["/filter_preview", "/filter_delete"]
    assert result["inflightDisabled"]
    assert result["undos"] == ["E-new-0123456789"]


@pytest.mark.parametrize("reply", ["reject", {"ok": False, "error": "db locked"}])
def test_delete_failure_keeps_the_input_and_reenables_retry(reply):
    result = _run_delete(replies={"/filter_preview": reply})
    assert [post["path"] for post in result["posts"]] == ["/filter_preview"]
    assert any("Xoá thất bại" in toast[0] for toast in result["toasts"])
    assert result["lastEventId"] == "E-prev" and result["undos"] == []
    assert result["ids"] == "5 7" and not result["finalDisabled"]
