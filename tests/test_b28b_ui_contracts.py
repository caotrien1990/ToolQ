"""B28b L4: the council UI must not state a number it cannot measure.

Why these tests exist:
  * /browse returns a CAPPED recent window (<= limit of a 100-row snapshot), so
    counting today's rows in it yields a FLOOR. Printing that floor as today's
    total is a fabricated number, which is exactly what this UI forbids.
  * A phase at pct>=100 with no finished flag is not a completed phase. Treating
    it as complete reported a crashed QNight run as done.
  * Purge is a HARD delete. It needs its own typed confirmation, and it must not
    wipe toolq.prefs or reload the page: UI preferences are not purged rows and
    the reload threw the result away. It must still refresh the counts it voided.
  * The file is UTF-8. A tool that cannot write UTF-8 escaped the Vietnamese
    into numeric entities in ONE line, which is how mojibake starts.
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HTML = ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html"
JS = ROOT / "tests" / "test_room_0309_observability_ui.js"



def _no_js_comments(text):
    """Drop /* */ and // comments.

    A WHY-comment must be free to NAME the call it forbids; a raw grep would
    then fail on its own documentation.
    """
    text = re.sub(r"/\*.*?\*/", " ", text, flags=re.S)
    return re.sub(r"(?m)^\s*//.*$", " ", text)


def _html():
    return HTML.read_text(encoding="utf-8")


def test_html_stays_utf8_without_mojibake_or_entity_escapes():
    raw = HTML.read_bytes()
    assert not raw.startswith(b"\xef\xbb\xbf"), "no BOM"
    for moji in (b"\xc3\xa2\xe2\x82\xac", b"\xc3\x83", b"\xc3\xaf\xc2\xbb\xc2\xbf"):
        assert moji not in raw, moji
    raw.decode("utf-8")
    foot = [ln for ln in _html().splitlines() if 'id="ovToday"' in ln]
    assert len(foot) == 1, foot
    assert "&#" not in foot[0], foot[0]
    assert "h\u00f4m nay" in foot[0], foot[0]


def test_today_count_from_a_capped_window_says_at_least():
    """Renamed in substance by Q-3 (the name is kept so the suite's symbol
    set does not drift): the "today" figure is now the backend's
    counts.points_today, an exact SQL day count rendered as-is. The old
    capped-window behaviour this test used to pin -- count today's rows
    inside the recent window and mark saturation with a '+' floor suffix
    ("at least") -- is removed by council decision Q-3; the renderer must
    not reference the window or any cap/floor logic for this number."""
    src = _html()
    line = [ln for ln in src.splitlines() if "const ovT=$('#ovToday')" in ln]
    assert len(line) == 1, line
    body = line[0]
    assert "points_today" in body, body
    assert "recent_raw_turns" not in body, body
    assert "cap" not in body, body


def test_progress_is_complete_only_when_it_says_finished():
    src = _html()
    fn = re.search(r"function progressComplete\(prog\)\{(.*?)\n\}", src, re.S)
    assert fn, "progressComplete must exist"
    body = fn.group(1)
    assert "prog.finished===true" in body, body
    for marker in ("stopped_by_cap", "dead_pid", "pid_recycle", "orphan_progress",
                   "stale_abandoned", "paused", "incomplete", "failed"):
        assert marker in body, marker
    # pct>=100 alone must NOT be a completion signal anywhere in the renderers.
    assert "j.finished||j.pct>=100" not in src
    assert "purge.finished||purge.pct>=100" not in src


def test_progress_state_never_invents_a_metric():
    src = _html()
    fn = re.search(r"function progressMetric\(prog,key\)\{(.*?)\n\}", src, re.S)
    assert fn, "progressMetric must exist"
    assert "not reported" in fn.group(1), fn.group(1)
    state = re.search(r"function progressState\(prog\)\{(.*?)\n\}", src, re.S)
    assert state and "unknown" in state.group(1)


def test_purge_is_typed_confirmed_refreshes_data_and_keeps_prefs():
    src = _html()
    fn = re.search(r"async function purge\(\)\{(.*?)\n  \}", src, re.S)
    assert fn, "purge() must exist"
    body = fn.group(1)
    assert "PURGE_ALL" in body and "window.prompt(" in body, body
    assert "purging" in body, "a held button must not fire purge twice"
    assert "loadBrowse()" in body, "a hard purge voids every count on screen"
    assert "Do NOT location.reload()" in body, "keep the WHY for the removal"
    code = _no_js_comments(body)
    assert "location.reload" not in code, code
    assert "toolq.prefs" not in code, "UI preferences are not purged rows"


def test_delete_handler_keeps_the_last_real_undo_handle():
    src = _html()
    assert "if(r.event_id){TQ.lastEventId=r.event_id;showUndo(r.event_id);" in src
    # no_match writes no event; overwriting lastEventId with null loses the undo.
    assert "TQ.lastEventId=r.event_id||null;" not in src


def test_js_sandbox_stubs_getelementbyid():
    # The region under test calls document.getElementById; an unstubbed sandbox
    # throws and the whole observability suite reports a false red.
    src = JS.read_text(encoding="utf-8")
    assert "getElementById:()=>null" in src, src[-400:]
    assert b"\r" not in JS.read_bytes()


def test_hash_route_accepts_both_hash_forms():
    assert r"location.hash.match(/^#\/?(\w+)$/)" in _html()


def test_no_match_delete_warns_instead_of_claiming_success():
    # Measured gap: nothing pinned the no_match path, so a delete that matched
    # nothing could still render the success toast and a stale undo handle.
    src = _html()
    assert 'else toast(' in src, 'the no_match path must have its own message'
    assert chr(39) + 'wr' + chr(39) + ',7000)' in src, 'it must warn, not say ok'


def test_js_test_file_is_lf_and_utf8():
    raw = JS.read_bytes()
    assert bytes([13]) not in raw, 'the js test must stay LF'
    raw.decode('utf-8')
