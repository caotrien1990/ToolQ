"""P1FIX Sprint 7 (X6): capture post-parse leaf scan — plan v8, Sprint 7.

Hook: ``parse_jsonl`` (the shared choke point for ``parse_claude`` and
``parse_codex``). After ``json.loads``, the parsed value's string leaves are
scanned with S1's ``string_leaves``; on a hit ONE finding dict in the existing
``IntegrityFinding`` shape is appended (``finding_type``/``severity``/
``disposition="quarantine"``/``reason_code`` + the ``source_path``/``source_line``
enrichment), and the :739-740 gate (pre-edit numbering) quarantines the whole
file. Single-slot rule (DEC-B17): NUL -> ``nul_byte_present``; C0/DEL-only ->
``control_char_present``; depth exceedance -> ``scan_depth_exceeded``.
Precedence (recorded design decision, asserted in
``test_capture_reason_code_rule``): a definite corruption code wins over
exceedance — the sentinel means the scan stopped early, and a NUL/control
leaf already observed is the stronger evidence.

Depth record (Stage-3 sprint record, plan requirement): max observed depth
24 on the full real capture sample available 18/11/2026 — 3 session .jsonl
files (1 Claude + 2 Codex), 71,993 parsed lines, 81 lines deeper than 10,
0 lines over 100. The 4 deepest lines (depth 18–24) cluster in one session
file; everything else is ≤17. The cap of 100 stands (no STOP triggered).
(Corrected per S7 G3b audit O1: the first probe capped lines at 2000/file
and understated the sample; figures above are the uncapped re-measurement,
independently reproduced by the auditor.)

The scan runs only when a findings list is passed (matches the existing
decode-finding enrichment pattern): callers without a findings list discard
the output anyway, so no scan cost is paid there.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import sqlite3
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "bin"))


def _load(name: str, rel: str):
    spec = importlib.util.spec_from_file_location(name, REPO / rel)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


cap = _load("clm_librarian_capture_s07_test", "bin/clm_librarian_capture.py")


def _claude_pair(user_text: str, *, uid: str = "u1", aid: str = "a1") -> list[str]:
    user = {
        "type": "user",
        "sessionId": "s07",
        "timestamp": "2026-11-18T00:00:00Z",
        "uuid": uid,
        "message": {"role": "user", "content": user_text},
    }
    asst = {
        "type": "assistant",
        "sessionId": "s07",
        "timestamp": "2026-11-18T00:00:01Z",
        "uuid": aid,
        "message": {"role": "assistant", "content": "reply"},
    }
    return [json.dumps(user), json.dumps(asst)]


def _codex_pair(user_text: str, *, uid: str = "u1", aid: str = "a1") -> list[str]:
    user = {
        "type": "response_item",
        "timestamp": "2026-11-18T00:00:00Z",
        "payload": {"role": "user", "content": user_text, "id": uid},
    }
    asst = {
        "type": "response_item",
        "timestamp": "2026-11-18T00:00:01Z",
        "payload": {"role": "assistant", "content": "reply", "id": aid},
    }
    return [json.dumps(user), json.dumps(asst)]


def _write_jsonl(path: Path, lines: list[str]) -> None:
    path.write_bytes(("\n".join(lines) + "\n").encode("utf-8"))


def _scan_args() -> argparse.Namespace:
    return argparse.Namespace(
        since_days=10,
        limit_files=0,
        max_file_mb=100.0,
        oversize_policy="skip",
        max_text_chars=50000,
        skip_prune=True,
    )


def _scratch_db(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    cap.init_db(conn)
    return conn


def _nested(depth: int) -> dict:
    value: object = "leaf"
    for _ in range(depth):
        value = {"k": value}
    assert isinstance(value, dict)
    return value


def _parse_findings(path: Path) -> list[dict]:
    findings: list[dict] = []
    list(cap.parse_jsonl(path, findings=findings))
    return findings


def test_capture_quarantines_escaped_nul(tmp_path: Path):
    # The file bytes carry the 6-char escape \u0000 (json.dumps form); the NUL
    # exists only AFTER json.loads, so the pre-parse check cannot see it.
    path = tmp_path / "nul.jsonl"
    _write_jsonl(path, _claude_pair("hello\x00world"))
    assert b"\\u0000" in path.read_bytes()
    assert b"\x00" not in path.read_bytes()

    findings: list[dict] = []
    turns, errors = cap.parse_claude(path, 50000, findings=findings)
    assert errors == 0
    assert len(turns) == 1  # the scan reports; it does not suppress the yield
    assert len(findings) == 1  # exactly one: the pre-parse check saw no NUL
    finding = findings[0]
    assert finding["finding_type"] == "encoding_integrity"
    assert finding["severity"] == "high"
    assert finding["disposition"] == "quarantine"
    assert finding["reason_code"] == "nul_byte_present"
    assert finding["field"] == "source_line"
    assert finding["object_id"] is None
    assert finding["related_ids"] == []
    assert finding["evidence"] is None
    assert finding["source_path"] == str(path)
    assert finding["source_line"] == 1

    # Codex parser: same shared hook, same finding.
    xpath = tmp_path / "nul_codex.jsonl"
    _write_jsonl(xpath, _codex_pair("hello\x00world"))
    xfindings: list[dict] = []
    xturns, xerrors = cap.parse_codex(xpath, 50000, findings=xfindings)
    assert xerrors == 0 and len(xturns) == 1
    assert len(xfindings) == 1
    assert xfindings[0]["reason_code"] == "nul_byte_present"
    assert xfindings[0]["disposition"] == "quarantine"

    # Full driver: the gate quarantines the whole file — zero turns inserted,
    # no watermark row either.
    root = tmp_path / "root"
    root.mkdir()
    _write_jsonl(root / "nul.jsonl", _claude_pair("hello\x00world"))
    conn = _scratch_db(tmp_path / "cap.db")
    summary = cap.scan_writer("claude", root, _scan_args(), conn)
    assert summary["files_scanned"] == 1
    assert summary["turns_found"] == 1
    assert summary["turns_inserted"] == 0
    assert summary["integrity_quarantined"] == 1
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM file_state").fetchone()[0] == 0
    conn.close()


def test_capture_accepts_clean_escapes(tmp_path: Path):
    # Every escape EXCEPT the control escapes decodes clean: newline/tab/quote/
    # backslash/unicode, plus explicit tab/LF/CR escapes (allowed controls).
    clean = "line1\nline2\ttabbed \"quoted\" \\ slash caf\u00e9 \U0001f600 \t\r\n end"
    path = tmp_path / "clean.jsonl"
    _write_jsonl(path, _claude_pair(clean))
    findings: list[dict] = []
    turns, errors = cap.parse_claude(path, 50000, findings=findings)
    assert errors == 0
    assert findings == []
    assert len(turns) == 1
    assert "caf\u00e9" in turns[0].user_prompt
    assert "\U0001f600" in turns[0].user_prompt

    # A payload of only tab/LF/CR leaves is clean too (allowed controls).
    path2 = tmp_path / "ws.jsonl"
    _write_jsonl(path2, [json.dumps({"a": "\t\r\n", "b": ["\t", {"c": "\n"}]})])
    assert _parse_findings(path2) == []

    # Non-string leaves and empty containers carry no finding.
    path3 = tmp_path / "nums.jsonl"
    _write_jsonl(path3, [json.dumps({"n": 42, "b": True, "z": None, "e": {}, "l": []})])
    assert _parse_findings(path3) == []


def test_leaf_scan_bound(tmp_path: Path):
    # Depth 100 (100 container edges to the deepest leaf) scans fully.
    path100 = tmp_path / "d100.jsonl"
    _write_jsonl(path100, [json.dumps(_nested(100))])
    events = list(cap.parse_jsonl(path100, findings=[]))
    assert len(events) == 1
    assert _parse_findings(path100) == []
    # The yielded event keeps the full nested structure intact.
    assert events[0][1] == _nested(100)

    # Depth 101 yields the sentinel -> scan_depth_exceeded + quarantine.
    path101 = tmp_path / "d101.jsonl"
    _write_jsonl(path101, [json.dumps(_nested(101))])
    findings101 = _parse_findings(path101)
    assert len(findings101) == 1
    assert findings101[0]["reason_code"] == "scan_depth_exceeded"
    assert findings101[0]["disposition"] == "quarantine"
    assert findings101[0]["source_line"] == 1

    # Lists count as containers too: 101 nested lists exceed the cap.
    deep_list: object = "leaf"
    for _ in range(101):
        deep_list = [deep_list]
    path_list = tmp_path / "dlist.jsonl"
    _write_jsonl(path_list, [json.dumps(deep_list)])
    list_findings = _parse_findings(path_list)
    assert len(list_findings) == 1
    assert list_findings[0]["reason_code"] == "scan_depth_exceeded"


def test_capture_reason_code_rule(tmp_path: Path):
    def codes_for(payload: object) -> list[str]:
        path = tmp_path / "case.jsonl"
        _write_jsonl(path, [json.dumps(payload)])
        return [f["reason_code"] for f in _parse_findings(path)]

    # NUL anywhere in a leaf -> nul_byte_present (value and KEY).
    assert codes_for({"text": "a\x00b"}) == ["nul_byte_present"]
    assert codes_for({"a\x00b": "clean"}) == ["nul_byte_present"]
    assert codes_for(["x", {"y": "z\x00"}]) == ["nul_byte_present"]
    # C0/DEL-only (no NUL) -> control_char_present, each family.
    assert codes_for({"text": "a\x07b"}) == ["control_char_present"]  # BEL
    assert codes_for({"text": "a\x0bb"}) == ["control_char_present"]  # VT
    assert codes_for({"text": "a\x1bb"}) == ["control_char_present"]  # ESC
    assert codes_for({"text": "a\x7fb"}) == ["control_char_present"]  # DEL
    # Single slot: NUL + control in one value -> NUL wins, exactly one finding.
    assert codes_for({"a": "x\x00y", "b": "p\x07q"}) == ["nul_byte_present"]
    # Single slot: three bad leaves -> exactly one finding.
    assert codes_for(["\x00", "\x07", "\x00"]) == ["nul_byte_present"]
    # Exceedance alone -> scan_depth_exceeded.
    assert codes_for(_nested(101)) == ["scan_depth_exceeded"]
    # Precedence: control at SHALLOW depth + exceedance in a sibling subtree
    # -> control wins (recorded design decision: definite corruption beats
    # scan-incompleteness). The control leaf must be reachable before the cap:
    # a bad leaf nested BELOW depth 100 is never observed (sentinel first).
    shallow_control = {"early": "has\x07bell", "deep": _nested(101)}
    assert codes_for(shallow_control) == ["control_char_present"]
    # And NUL seen before the sentinel -> NUL wins.
    shallow_nul = {"early": "has\x00nul", "deep": _nested(101)}
    assert codes_for(shallow_nul) == ["nul_byte_present"]
    # A bad leaf nested below the cap is NOT observed: sentinel wins.
    buried: object = {"early": "has\x07bell"}
    for _ in range(101):
        buried = {"k": buried}
    assert codes_for(buried) == ["scan_depth_exceeded"]
    # Clean payloads -> no finding.
    assert codes_for({"text": "plain", "n": 1}) == []


def test_benchmark_capture_fixture(tmp_path: Path):
    # 20 files: 5 clean / 5 escaped-NUL / 5 raw-NUL / 5 deep-nested. <60s.
    cases: list[tuple[str, str, list[str]]] = []
    for i in range(5):
        cases.append(("clean", f"clean{i}.jsonl", _claude_pair(f"clean text {i}", uid=f"c{i}")))
        cases.append(("esc", f"esc{i}.jsonl", _claude_pair(f"bad\x00text {i}", uid=f"e{i}")))
        cases.append(("deep", f"deep{i}.jsonl", [json.dumps(_nested(101))]))
    raw_paths = []
    for i in range(5):
        raw = tmp_path / f"raw{i}.jsonl"
        raw.write_bytes(b'{"type": "user", "message": {"content": "a\x00b"}}\n')
        raw_paths.append(raw)
    started = time.monotonic()
    per_kind: dict[str, list[list[dict]]] = {"clean": [], "esc": [], "deep": []}
    for kind, name, lines in cases:
        path = tmp_path / name
        _write_jsonl(path, lines)
        per_kind[kind].append(_parse_findings(path))
    raw_findings = [_parse_findings(p) for p in raw_paths]
    elapsed = time.monotonic() - started
    assert elapsed < 60

    for found in per_kind["clean"]:
        assert found == []
    for found in per_kind["esc"]:
        assert len(found) == 1
        assert found[0]["reason_code"] == "nul_byte_present"
        assert found[0]["disposition"] == "quarantine"
    for found in per_kind["deep"]:
        assert len(found) == 1
        assert found[0]["reason_code"] == "scan_depth_exceeded"
    for found in raw_findings:
        # Raw NUL bytes: the PRE-parse check fires (same code, same shape);
        # the line itself is unparseable JSON and yields no event.
        assert len(found) >= 1
        assert all(f["reason_code"] == "nul_byte_present" for f in found)
        assert all(f["disposition"] == "quarantine" for f in found)


def test_real_capture_run_mixed_root(tmp_path: Path):
    # Real-test line: full capture run over a root holding one clean file and
    # one escaped-NUL file — the clean file inserts, the NUL file quarantines,
    # and the two do not interfere.
    root = tmp_path / "root"
    root.mkdir()
    _write_jsonl(root / "clean.jsonl", _claude_pair("clean turn"))
    _write_jsonl(root / "nul.jsonl", _claude_pair("bad\x00turn"))
    conn = _scratch_db(tmp_path / "cap.db")
    summary = cap.scan_writer("claude", root, _scan_args(), conn)
    assert summary["files_scanned"] == 2
    assert summary["turns_found"] == 2
    assert summary["turns_inserted"] == 1
    assert summary["integrity_quarantined"] == 1
    rows = conn.execute("SELECT user_prompt FROM raw_turns").fetchall()
    assert len(rows) == 1
    assert rows[0][0] == "clean turn"
    states = conn.execute("SELECT path FROM file_state").fetchall()
    assert len(states) == 1
    assert states[0][0].endswith("clean.jsonl")
    conn.close()
