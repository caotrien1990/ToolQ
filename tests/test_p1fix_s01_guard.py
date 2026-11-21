"""P1FIX S1: guard rejects NUL/C0/DEL + the shared string-leaf scanner.

The guard predicate gains two issue codes (overlap rule, DEC-F1): text with
NUL only yields nul_byte_present; text with other C0/DEL chars only yields
control_char_present; text with both yields BOTH codes. Tab/LF/CR stay
accepted. The shared set lives in exactly one place (see the tripwire test
below); later sprints import it, they never redefine it.

Provenance of the 33-text corpus fixture (tests/p1fix_baseline_33texts.jsonl):
Phase-0 extract, 2026-11-18, live DB read mode=ro, BLOB/instr NUL predicate
over distilled_points ordered by id; 33 lines, format {"id", "point_b64"},
SHA-256 f09502643ff2a0bacb821dc9e5c986585768debce4f567c462a9422625dc2bcd,
byte-verified 33/33 against the live DB. Full record: campaign run log
(stage3-run-log.md, Phase 0 section 8). Do not regenerate by hand.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import importlib.util
import json
import re
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

# clm_librarian_distill imports clm_text_integrity by bare name, so bin/ must
# be on sys.path BEFORE exec_module - same pattern as
# tests/test_distill_aag_ingress_aah.py.
sys.path.insert(0, str(ROOT / "bin"))

import clm_text_integrity as ti
from clm_text_integrity import (
    CONTROL_CHARS,
    SCAN_DEPTH_EXCEEDED,
    string_leaves,
    validate_text_integrity,
)

FIXTURE_SHA256 = "f09502643ff2a0bacb821dc9e5c986585768debce4f567c462a9422625dc2bcd"
FIXTURE_IDS = list(range(1699254, 1699287))

# DEC-A11 registry: relative paths allowed to carry their own duplicate
# definition of the shared set, each with its own divergence test. Empty at
# S1: every consumer imports the canonical object. A duplicate outside this
# registry fails test_shared_constant_single_definition.
ALLOWED_DUPLICATE_DEFINITIONS: frozenset[str] = frozenset()
CANONICAL_DEFINITION = "bin/clm_text_integrity.py"


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    # sys.modules BEFORE exec_module: the file has @dataclass, and
    # dataclasses._is_type consults sys.modules during exec.
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def dist():
    return _load("clm_librarian_distill_s01_test", ROOT / "bin" / "clm_librarian_distill.py")


def _issues(text: str) -> set[str]:
    return set(validate_text_integrity(text).issues)


def test_guard_rejects_nul() -> None:
    assert _issues("\x00abc") == {"nul_byte_present"}
    assert _issues("ab\x00cd") == {"nul_byte_present"}
    assert _issues("abc\x00") == {"nul_byte_present"}
    # Overlap rule (DEC-F1): exact issue sets for the three cases.
    assert _issues("ab\x07cd") == {"control_char_present"}
    assert _issues("ab\x00\x07cd") == {"nul_byte_present", "control_char_present"}
    # Tab beside NUL adds nothing: tab is an accepted exception.
    assert _issues("a\x00\tb") == {"nul_byte_present"}
    assert validate_text_integrity("ab\x00cd").ok is False


def test_guard_rejects_c0_except_tab_lf_cr() -> None:
    for code in range(0x20):
        if code in (0x09, 0x0A, 0x0D):
            continue
        text = f"a{chr(code)}b"
        if code == 0x00:
            assert _issues(text) == {"nul_byte_present"}, f"code {code}"
        else:
            assert _issues(text) == {"control_char_present"}, f"code {code}"
    assert _issues("a\tb") == set()
    assert _issues("a\nb") == set()
    assert _issues("a\rb") == set()
    assert _issues("a\tb\nc\rd") == set()


def test_guard_accepts_clean_with_tab_lf_cr() -> None:
    result = validate_text_integrity(
        "Hello, world!\nSecond line.\tTabbed.\r\nCRLF line. caf\xe9 ti\u1ebfng Vi\u1ec7t."
    )
    assert result.ok is True
    assert result.issues == []


def test_guard_rejects_del() -> None:
    assert _issues("a\x7fb") == {"control_char_present"}
    assert _issues("\x7f") == {"control_char_present"}


def test_guard_rejects_ansi() -> None:
    assert _issues("\x1b[31mred\x1b[0m") == {"control_char_present"}
    assert _issues("\x1b]8;;https://example.invalid\x07link\x1b]8;;\x07") == {
        "control_char_present"
    }


def test_shared_constant_single_definition() -> None:
    # Consumers resolve to the same object as the defining module.
    assert CONTROL_CHARS is ti.CONTROL_CHARS
    expected = frozenset(chr(code) for code in range(0x20) if code not in (0x09, 0x0A, 0x0D)) | {
        "\x7f"
    }
    assert CONTROL_CHARS == expected
    assert len(CONTROL_CHARS) == 30
    assert "\x00" in CONTROL_CHARS
    assert "\x1b" in CONTROL_CHARS
    assert "\x7f" in CONTROL_CHARS
    # E1 tripwire: exactly one definition site in the tree, modulo the
    # DEC-A11 registry above. Any new definition outside the registry fails.
    pattern = re.compile(r"^\s*CONTROL_CHARS\s*=")
    hits: dict[str, int] = {}
    for base in (ROOT / "bin", ROOT / "qsleep", ROOT / "q_agent", ROOT / "tests"):
        for path in sorted(base.rglob("*.py")):
            if ".venv" in path.parts:
                continue
            for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
                if pattern.match(line):
                    rel = path.relative_to(ROOT).as_posix()
                    hits[rel] = hits.get(rel, 0) + 1
    assert hits.get(CANONICAL_DEFINITION, 0) == 1, f"canonical hits: {hits}"
    unexpected = {
        path: count
        for path, count in hits.items()
        if path != CANONICAL_DEFINITION and path not in ALLOWED_DUPLICATE_DEFINITIONS
    }
    assert not unexpected, f"unregistered duplicate definitions: {unexpected}"


def _nest(depth: int):
    value = "leaf"
    for _ in range(depth):
        value = [value]
    return value


def test_string_leaves_depth_cap() -> None:
    # Depth = number of container edges from the root. Depth 100 scans fully.
    leaves = list(string_leaves(_nest(100)))
    assert leaves == [((0,) * 100, "leaf")]
    # Depth 101 yields the sentinel singleton and stops: nothing after it.
    leaves = list(string_leaves(_nest(101)))
    assert len(leaves) == 1
    assert leaves[0][1] is SCAN_DEPTH_EXCEEDED
    leaves = list(string_leaves([_nest(101), "after"]))
    assert len(leaves) == 1
    assert leaves[0][1] is SCAN_DEPTH_EXCEEDED
    # The max_depth parameter is honored, not just the default.
    assert list(string_leaves(_nest(3), max_depth=2))[0][1] is SCAN_DEPTH_EXCEEDED
    assert list(string_leaves(_nest(2), max_depth=2)) == [((0, 0), "leaf")]
    # Dict keys are scanned as leaves; a key's path is parent path + the key;
    # the key leaf precedes its value's leaves; non-strings are skipped.
    assert list(string_leaves({"a": "x", "b": ["y", 1, None]})) == [
        (("a",), "a"),
        (("a",), "x"),
        (("b",), "b"),
        (("b", 0), "y"),
    ]
    # A NUL-bearing dict key is visible as a leaf (the S7 capture use case).
    assert list(string_leaves({"ke\x00y": "v"})) == [
        (("ke\x00y",), "ke\x00y"),
        (("ke\x00y",), "v"),
    ]
    # Degenerate shapes.
    assert list(string_leaves({})) == []
    assert list(string_leaves([])) == []
    assert list(string_leaves("s")) == [((), "s")]
    assert list(string_leaves(123)) == []
    assert list(string_leaves(None)) == []


def test_guard_rejects_33_real_nul_texts() -> None:
    fixture = Path(__file__).with_name("p1fix_baseline_33texts.jsonl")
    raw = fixture.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == FIXTURE_SHA256
    rows = [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]
    assert len(rows) == 33
    assert [row["id"] for row in rows] == FIXTURE_IDS
    for row in rows:
        text = base64.b64decode(row["point_b64"]).decode("utf-8")
        assert "\x00" in text, f"fixture row {row['id']} carries no NUL"
        result = validate_text_integrity(text)
        assert result.ok is False
        assert "nul_byte_present" in result.issues


def test_guard_rejects_synthetic_corpus_200() -> None:
    corpus: list[tuple[str, set[str]]] = []
    templates = [
        "Clean prose sentence {i} with tab\tand newline\nand return\r.",
        "Sentence {i}: the migration plan covers three phases.",
        "Ghi chu {i}: ke hoach gom ba giai doan, tab\tnewline\n.",
        "Review note {i} — caf\xe9, na\xefve, plain ASCII otherwise.",
    ]
    for i in range(40):
        corpus.append((templates[i % len(templates)].format(i=i), set()))
    for i in range(40):
        corpus.append((f"Text before\x00text after {i}", {"nul_byte_present"}))
    c0_codes = [c for c in range(0x20) if c not in (0x00, 0x09, 0x0A, 0x0D)]
    for i in range(40):
        corpus.append(
            (f"ctrl{chr(c0_codes[i % len(c0_codes)])}char {i}", {"control_char_present"})
        )
    for i in range(40):
        corpus.append((f"del\x7fchar {i}", {"control_char_present"}))
    for i in range(40):
        corpus.append((f"\x1b[{30 + i % 8}mcolored {i}\x1b[0m", {"control_char_present"}))
    assert len(corpus) == 200
    for text, expected in corpus:
        assert _issues(text) == expected, f"text={text!r}"


def test_build_chunk_text_raises_on_nul(dist) -> None:
    turn = dist.RawTurn(
        id=1,
        writer="claude",
        session_id="s1",
        project="p",
        source_path="",
        source_line_start=1,
        source_line_end=1,
        assistant_timestamp="2026-11-18T00:00:00+00:00",
        user_prompt="What is the plan?",
        assistant_response="The plan covers three phases.",
    )
    point = dist.Point(
        subject="s",
        subtopic="t",
        point="has\x00nul",
        confidence=0.9,
        evidence_snippet="ev",
        tags=[],
        token_estimate=1,
    )
    with pytest.raises(ValueError, match="nul_byte_present"):
        dist.build_chunk_text(turn, point)


def test_distill_precheck_skips_nul_turn(dist, tmp_path) -> None:
    """Real-test line: the S3 classifier pre-check on a scratch DB.

    One NUL turn through the real distill_turn + _distill_turns path: the NUL
    line is filtered as structural noise (S3/C7), zero points are created, and
    the turn takes the empty-candidate skip. Pre-S3 this turn took the Fix-AAI
    permanent-skip path (unindexable + audit row); S3 closes the NUL-candidate
    path earlier, at the classifier. The direct guard rejection of NUL text is
    pinned by test_build_chunk_text_raises_on_nul. Scratch DB only; the live
    DB is never touched.
    """
    db_path = tmp_path / "s01_scratch.db"
    conn = sqlite3.connect(str(db_path))
    try:
        conn.executescript(
            """
            CREATE TABLE raw_turns (id INTEGER PRIMARY KEY, status TEXT);
            CREATE TABLE distilled_points (id INTEGER PRIMARY KEY);
            CREATE TABLE filter_events (
                event_id TEXT PRIMARY KEY, action TEXT, actor TEXT,
                reason TEXT, query TEXT, match_json TEXT,
                affected_json TEXT, affected_count INTEGER, created_at TEXT
            );
            """
        )
        conn.execute("INSERT INTO raw_turns (id, status) VALUES (1, 'captured')")
        conn.commit()
        turn = dist.RawTurn(
            id=1,
            writer="claude",
            session_id="s1",
            project="p",
            source_path="",
            source_line_start=1,
            source_line_end=1,
            assistant_timestamp="2026-11-18T00:00:00+00:00",
            user_prompt="What is the migration plan?",
            assistant_response="The migration plan\x00 covers three phases for the rollout.",
            source_type="",
        )
        # S3 (C7): the NUL line is structural noise at candidate_lines, so
        # distill_turn yields no point at all — the NUL-candidate path that
        # S1's original version of this test exercised no longer exists.
        points = dist.distill_turn(turn, 1)
        assert len(points) == 0, f"setup: expected 0 points, got {len(points)}"
        args = argparse.Namespace(dry_run=False, max_points_per_turn=1)
        stats = {
            "raw_seen": 1,
            "points_created": 0,
            "chunks_indexed": 0,
            "skipped": 0,
            "retryable_turns": 0,
            "points_deferred": 0,
            "points_rejected": 0,
        }
        dist._distill_turns(conn, args, [turn], stats)
        # Empty-candidate path: skipped, zero points, no unindexable machinery.
        # (The empty-skip audit record is S4's scope, deliberately unasserted.)
        assert stats["points_created"] == 0
        assert stats["skipped"] == 1
        assert stats["points_rejected"] == 0
        assert conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 0
        assert conn.execute("SELECT status FROM raw_turns WHERE id = 1").fetchone()[0] == (
            "skipped"
        )
    finally:
        conn.close()
