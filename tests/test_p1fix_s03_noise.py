"""P1FIX Sprint 3 (C7): NUL/C0 lines are structural noise.

Plan: STAGE2_PLAN.md section "Sprint 3". `is_structural_noise` treats any line
containing the shared CONTROL_CHARS (Sprint 1's constant) as structural noise;
`clean_space` is UNTOUCHED (whitespace-only contract, pinned by test);
`candidate_lines` is unchanged (it consumes the classifier).

U-D2-5 SCOPE NOTE (settled by Stage 3, recorded here per the plan): the
19/24 figures in the distill.py Fix-AAG comment are MEASUREMENT-sample counts
from a 3600-raw_turn measurement; the 24-sample set itself is NOT locatable —
repo-wide greps for the English ("19/24", "19 of 24", "24-sample") and
Vietnamese ("19 mau", "24 mau", "mau rac that", "mau noi dung that") phrasings
find only the comment itself, no file or list enumerates the samples. This
sprint therefore uses the 10 REAL_SHORT + 20 NOISE fixture items copied
verbatim from tests/test_distill_aag_ingress_aah.py (NOISE :92-117, REAL_SHORT
:121-134) and does NOT claim the 24-sample coverage.
"""

from __future__ import annotations

import argparse
import importlib.util
import sqlite3
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
for _p in (str(BIN), str(BIN / "clm_lib"), str(ROOT / "qsleep" / "bin")):
    if _p not in sys.path:
        sys.path.insert(0, _p)


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def dist():
    return _load("clm_librarian_distill_s03_test", BIN / "clm_librarian_distill.py")


@pytest.fixture(scope="module")
def guard():
    return _load("clm_text_integrity_s03_test", BIN / "clm_text_integrity.py")


# ------------------------------------------------------------------ fixtures

# Verbatim copies from tests/test_distill_aag_ingress_aah.py (see scope note).
NOISE = [
    "{",
    "},",
    "2.",
    "...",
    "try:",
    "pass",
    "break",
    "continue",
    '"id": 2787397,',
    '"turn_index": 101,',
    '"writer": "claude",',
    "```",
    "~~~",
    "|---|---|",
    "-----",
    "conn.commit(",
    'detail = ""',
    "items = []",
    "except Exception:",
    'return True, ""',
]

REAL_SHORT = [
    "Logo: **Dr. Eye",
    "Hotline tu van:",
    "trang 39 . vision",
    "# Project Map",
    "Mau chinh: #005BAC",
    "TIN TUC",
    "BAC SI",
    "Bo cuc trang**:",
    "Font: Roboto",
    "Size: A4",
]


def prose(n):
    return f"The working group reviewed item {n} of the rollout checklist today."


def make_db(path):
    conn = sqlite3.connect(str(path))
    conn.executescript(
        """
        CREATE TABLE raw_turns (
            id INTEGER PRIMARY KEY, writer TEXT, session_id TEXT,
            project TEXT, source_path TEXT, source_line_start INTEGER,
            source_line_end INTEGER, assistant_timestamp TEXT,
            user_prompt TEXT, assistant_response TEXT, source_type TEXT,
            status TEXT
        );
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT,
            subtopic TEXT, point TEXT, point_type TEXT, confidence REAL,
            evidence_snippet TEXT, verify_status TEXT, rag_indexed INTEGER,
            created_at TEXT, observation_count INTEGER, session_ids TEXT,
            last_seen TEXT, tags TEXT, mood TEXT, priority INTEGER,
            deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT
        );
        CREATE UNIQUE INDEX idx_distilled_points_unique
            ON distilled_points(raw_turn_id, point);
        CREATE TABLE rag_chunks (
            id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER,
            writer TEXT, session_id TEXT, project TEXT, subject TEXT,
            subtopic TEXT, chunk_text TEXT, tags_json TEXT, aliases_json TEXT,
            source_path TEXT, source_line_start INTEGER, source_line_end INTEGER,
            token_estimate INTEGER, created_at TEXT,
            deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT
        );
        CREATE VIRTUAL TABLE rag_chunks_fts
            USING fts5(chunk_text, subject, subtopic, tags);
        CREATE TABLE filter_events (
            event_id TEXT PRIMARY KEY, action TEXT, actor TEXT,
            reason TEXT, query TEXT, match_json TEXT, affected_json TEXT,
            affected_count INTEGER, created_at TEXT
        );
        """
    )
    conn.commit()
    return conn


def make_turn(dist, turn_id, body):
    return dist.RawTurn(
        id=turn_id,
        writer="claude",
        session_id="s1",
        project="p1",
        source_path="/tmp/turn.jsonl",
        source_line_start=1,
        source_line_end=1,
        assistant_timestamp="2026-11-18T00:00:00+00:00",
        user_prompt="What is the plan for the rollout?",
        assistant_response=body,
        source_type="",
    )


def make_stats():
    return {
        "raw_seen": 0,
        "points_created": 0,
        "chunks_indexed": 0,
        "skipped": 0,
        "retryable_turns": 0,
        "points_deferred": 0,
        "points_rejected": 0,
        "quarantine_blocked": 0,
    }


# --------------------------------------------------------------------- tests


def test_nul_line_is_structural_noise(dist, guard):
    # The classifier consumes S1's shared constant (no literal duplication;
    # the S1 tripwire test independently pins exactly one definition site).
    assert dist.CONTROL_CHARS == guard.CONTROL_CHARS
    assert len(dist.CONTROL_CHARS) == 30
    cases = [
        "hello\x00world this is a normal looking sentence here",
        "\x00The working group reviewed item 1 of the checklist today.",
        "The working group reviewed item 2 of the checklist today.\x00",
        "The working group reviewed item 3\x00 of the checklist today.",
        "\x00",
        "word\x00",
        "plain words here but with \x00\x00 two nuls inside ok",
    ]
    for line in cases:
        assert dist.is_structural_noise(line) is True, repr(line)
    # candidate_lines (unchanged) drops NUL lines via the classifier.
    out = dist.candidate_lines(
        "clean line one here ok\nbad\x00line here ok\nclean line two here ok"
    )
    assert out == ["clean line one here ok", "clean line two here ok"]
    assert not any("\x00" in line for line in out)


def test_c0_line_is_structural_noise(dist, guard):
    # Every CONTROL_CHARS member except tab/LF/CR (excluded by S1) + DEL,
    # each embedded in an otherwise-clean prose line.
    codes = (
        list(range(0x00, 0x09)) + [0x0B, 0x0C] + list(range(0x0E, 0x20)) + [0x7F]
    )
    assert set(chr(c) for c in codes) == set(guard.CONTROL_CHARS)
    for c in codes:
        line = f"Normal words before {chr(c)} and normal words after here ok"
        assert dist.is_structural_noise(line) is True, repr(line)
    # ANSI escape sequences (ESC is a C0 member) are noise.
    assert dist.is_structural_noise("\x1b[31mred text\x1b[0m with words") is True
    # Placement check: the arm runs on the RAW line — a leading VT would be
    # erased by strip() before the shape rules, but the line is still noise.
    assert (
        dist.is_structural_noise("\x0bThe working group reviewed the item today.")
        is True
    )
    # candidate_lines drops a C0 line too.
    out = dist.candidate_lines("clean line here ok\nbell \x07 line here ok")
    assert out == ["clean line here ok"]


def test_clean_lines_unaffected(dist, guard):
    # Fixture pins, measured pre-S3 (baseline probe): NOISE all True,
    # REAL_SHORT all False. The S3 arm must change none of them.
    assert len(NOISE) == 20
    assert len(REAL_SHORT) == 10
    for line in NOISE:
        assert dist.is_structural_noise(line) is True, repr(line)
    for line in REAL_SHORT:
        assert dist.is_structural_noise(line) is False, repr(line)
    # Tab / CR / LF are NOT in CONTROL_CHARS: prose carrying only them is
    # unaffected by the S3 arm.
    assert (
        dist.is_structural_noise("word\tword more words in this sentence here")
        is False
    )
    assert dist.is_structural_noise("line with trailing CR\r") is False
    assert dist.is_structural_noise("line with trailing LF\n") is False
    assert dist.is_structural_noise("  padded line with spaces   ") is False
    # Benchmark scale: 500 synthetic lines through the classifier, <5s.
    lines = []
    for i in range(250):
        lines.append(prose(i))
    codes = sorted(guard.CONTROL_CHARS, key=ord)
    for i in range(250):
        lines.append(prose(1000 + i) + codes[i % len(codes)] + " tail words ok")
    t0 = time.monotonic()
    verdicts = [dist.is_structural_noise(line) for line in lines]
    assert time.monotonic() - t0 < 5.0
    assert verdicts[:250] == [False] * 250
    assert verdicts[250:] == [True] * 250


def test_clean_space_unchanged(dist):
    # clean_space is UNTOUCHED by S3: whitespace-only contract, pinned.
    # NUL and non-whitespace C0 bytes are KEPT (the classifier, not the
    # cleaner, owns byte hygiene).
    assert dist.clean_space("a\x00b") == "a\x00b"
    assert dist.clean_space("a\x07b") == "a\x07b"
    assert dist.clean_space("a\x1bb") == "a\x1bb"
    # Whitespace collapse + strip (the contract itself).
    assert dist.clean_space("a  b\n\tc") == "a b c"
    assert dist.clean_space("  padded  ") == "padded"
    assert dist.clean_space("") == ""
    # VT/FF are whitespace: collapsed, not kept — the contract boundary.
    assert dist.clean_space("a\x0bb") == "a b"
    assert dist.clean_space("a\x0cb") == "a b"
    # Unicode preserved.
    assert dist.clean_space("tiếng Việt có dấu") == "tiếng Việt có dấu"


def test_mixed_turn_distills_clean_lines_only(dist, tmp_path):
    """Real-test line: _distill_turns on a scratch DB with a mixed
    clean/NUL turn → NUL lines skipped as noise, clean lines distilled."""
    conn = make_db(tmp_path / "t.db")
    conn.execute(
        "INSERT INTO raw_turns(id, status) VALUES(1, 'captured')"
    )
    conn.commit()
    clean1 = prose(201)
    clean2 = prose(202)
    nul_line = "A corrupted draft line carrying a hidden control byte \x00 inside prose text."
    body = "\n".join([clean1, nul_line, clean2])
    stats = make_stats()
    dist._distill_turns(
        conn,
        argparse.Namespace(dry_run=False, max_points_per_turn=10),
        [make_turn(dist, 1, body)],
        stats,
    )
    assert stats["points_created"] == 2
    # The NUL line never reached build_chunk_text: no permanent skip.
    assert stats.get("points_unindexable", 0) == 0
    assert (
        conn.execute("SELECT status FROM raw_turns WHERE id=1").fetchone()[0]
        == "distilled"
    )
    points = [
        r[0] for r in conn.execute("SELECT point FROM distilled_points").fetchall()
    ]
    assert sorted(points) == sorted([clean1, clean2])
    assert not any("\x00" in p for p in points)
    conn.close()
