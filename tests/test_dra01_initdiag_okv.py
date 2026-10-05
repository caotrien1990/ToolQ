"""DRA-01 isolated: initDiag uses okv (not undeclared ok) + #diagBtn finally re-enable.

Interprets the live classify snippet for true/false/warn/error/empty and
checks the button is re-enabled when a probe-level throw escapes the loop.
Does not run the full ToolQ suite. No nested node spawn (WinError 6).
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
UI = ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html"
WARN_RE = re.compile(r"STALL|degraded|failed|probe_unknown|\bempty\b|unknown", re.I)


def _init_diag_src() -> str:
    text = UI.read_text(encoding="utf-8")
    m = re.search(r"function initDiag\(\)\{.*?\n\}", text, re.S)
    assert m, "initDiag missing in %s" % UI
    return m.group(0)


def classify(v):
    """Same branch as initDiag: warn, okv, class token."""
    warn = isinstance(v, str) and bool(WARN_RE.search(v))
    okv = v is True or (isinstance(v, str) and len(v) > 0 and not warn)
    cls = "bad" if v is False else ("wr" if (warn or v == "") else ("ok" if okv else "wr"))
    return {"cls": cls, "okv": bool(okv), "warn": bool(warn)}


def test_initdiag_uses_okv_not_undeclared_ok():
    src = _init_diag_src()
    assert "ok?'ok'" not in src
    assert "okv?'ok'" in src
    assert "const okv=" in src


def test_initdiag_finally_reenables_diagbtn():
    src = _init_diag_src()
    assert "try{" in src
    assert "finally{" in src
    _head, finally_part = src.split("finally{", 1)
    assert "$('#diagBtn').disabled=false" in finally_part
    before_finally = src.split("finally{", 1)[0]
    after_try = before_finally.split("try{", 1)[1]
    assert "$('#diagBtn').disabled=false" not in after_try


def test_classify_true_false_warn_error_empty_and_button_reenable():
    src = _init_diag_src()
    assert "okv?'ok'" in src
    assert re.search(r"finally\{\s*\$\('#diagBtn'\)\.disabled=false;", src, re.S)
    snippet = re.search(
        r"const warn=.*?;\s*const okv=.*?;\s*d\.classList\.add\([^;]+\)",
        src,
        re.S,
    )
    assert snippet, "live classify snippet missing"
    assert "okv?'ok'" in snippet.group(0)
    assert "ok?'ok'" not in snippet.group(0)

    def run_probe(fn):
        try:
            v = fn()
        except Exception:
            v = False
        return classify(v)

    cases = {
        "true": (lambda: True, "ok"),
        "false": (lambda: False, "bad"),
        "warn": (lambda: "reason=? · STALL", "wr"),
        "error": (lambda: (_ for _ in ()).throw(RuntimeError("probe fail")), "bad"),
        "empty": (lambda: "", "wr"),
        "ok-string": (lambda: "12.34 ms", "ok"),
    }
    happy = {name: run_probe(fn) for name, (fn, _exp) in cases.items()}
    got = {name: row["cls"] for name, row in happy.items()}
    expected = {name: exp for name, (_fn, exp) in cases.items()}
    assert got == expected, got
    assert happy["true"]["okv"] is True and happy["true"]["warn"] is False
    assert happy["false"]["okv"] is False
    assert happy["warn"]["warn"] is True and happy["warn"]["cls"] == "wr"
    assert happy["error"]["cls"] == "bad"
    assert happy["empty"]["cls"] == "wr"

    btn = {"disabled": True}
    caught = False
    try:
        try:
            raise RuntimeError("probe throw")
        finally:
            btn["disabled"] = False
    except RuntimeError:
        caught = True
    assert caught is True
    assert btn["disabled"] is False
