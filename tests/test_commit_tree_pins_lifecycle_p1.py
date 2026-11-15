"""Pin lifecycle on the real Pha-1 schema (package 2, pair T2).

SOT: EXEC_SPEC2 section 1 + reports/pkg2_mechanism.md (real DDL names win
over plan prose: ingest_pins(root, pin_commit, ...); the batch ledger's
free-text column is `note`; a duplicate proposal surfaces the PRIMARY KEY
sqlite3.IntegrityError). Every test builds a temp DB through
ensure_schema (SCHEMA_VERSION 2026110902); no production DB is touched.
"""
from __future__ import annotations

import hashlib
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib import commit_tree as ct
from clm_lib.schema import SCHEMA_VERSION, ensure_schema

ZONE = "Z5"
MAIN = "code"
CAND = "code+pin-candidate"
ROOT_PATH = r"D:\repo-pins"
T0 = "2026-11-09T00:00:00Z"
T1 = "2026-11-09T01:00:00Z"
T2 = "2026-11-09T02:00:00Z"
T3 = "2026-11-09T03:00:00Z"

_BATCH_COLS = ("phase", "kind", "converted_count", "retired_count",
               "ended_at", "note", "started_at")


@pytest.fixture
def conn():
    c = sqlite3.connect(":memory:")
    ensure_schema(c)
    c.commit()
    try:
        yield c
    finally:
        c.close()


def _pin(conn: sqlite3.Connection, commit: str):
    return conn.execute(
        "SELECT state, prev_hash, promoted_at FROM ingest_pins "
        "WHERE root=? AND pin_commit=?",
        (ROOT_PATH, commit),
    ).fetchone()


def _batch(conn: sqlite3.Connection, batch_id: str) -> dict:
    row = conn.execute(
        "SELECT phase, kind, converted_count, retired_count, ended_at, "
        "note, started_at FROM ingest_pin_batches WHERE batch_id=?",
        (batch_id,),
    ).fetchone()
    assert row is not None
    return dict(zip(_BATCH_COLS, row))


def _make_raw(conn: sqlite3.Connection, name: str, text: str) -> int:
    path = ROOT_PATH + "\\" + name
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    ch = hashlib.sha256((path + "|" + digest).encode("utf-8")).hexdigest()
    cur = conn.execute(
        "INSERT INTO raw_turns(writer, session_id, project, source_path, "
        "turn_index, user_prompt, prompt_sha256, content_hash, created_at, "
        "zone, source_type) VALUES('A', 'watch-test', 'repo', ?, 0, ?, ?, "
        "?, ?, ?, 'file')",
        (path, text, digest, ch, T0, ZONE),
    )
    return int(cur.lastrowid) if cur.lastrowid is not None else -1


def _live_lines(conn: sqlite3.Connection, raw_id: int):
    return conn.execute(
        "SELECT subzone, batch_id FROM zone_index WHERE raw_turn_id=? "
        "AND deleted_at IS NULL ORDER BY subzone",
        (raw_id,),
    ).fetchall()


def test_temp_db_uses_current_schema_version(conn: sqlite3.Connection):
    assert SCHEMA_VERSION >= 2026110902
    versions = {int(r[0]) for r in conn.execute(
        "SELECT version FROM schema_versions")}
    assert SCHEMA_VERSION in versions
    assert conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' "
        "AND name='ingest_root_stop'").fetchone() is not None


def test_propose_promote_cycle_a_then_b(conn: sqlite3.Connection):
    """A active -> propose shadow B -> promote B: A retired, B active,
    the batch ledger records phase/converted exactly, and candidate
    lines merge per the alpha law (shared row keeps its main line's
    batch mark; candidate-only row is relabelled in place)."""
    batch_a = ct.propose_pin(conn, ROOT_PATH, "aaa111", ZONE, "tester", T0)
    conn.commit()
    assert _pin(conn, "aaa111") == ("shadow", None, None)
    led_a = _batch(conn, batch_a)
    assert led_a["phase"] == "shadow" and led_a["kind"] == "shadow"
    assert led_a["started_at"] == T0 and led_a["converted_count"] == 0

    out_a = ct.promote(conn, ROOT_PATH, "aaa111", T1)
    conn.commit()
    assert out_a["batch_id"] == batch_a
    assert out_a["converted_count"] == 0 and out_a["retired_count"] == 0
    assert out_a["prev_hash"] is None
    assert _pin(conn, "aaa111") == ("active", None, T1)
    active = ct.active_pin(conn, ROOT_PATH)
    assert active is not None and active["pin_commit"] == "aaa111"

    shared = _make_raw(conn, "shared.md", "shared chunk text")
    solo = _make_raw(conn, "solo.md", "solo chunk text")
    assert ct.attach_line(conn, shared, ZONE, MAIN, "batch-main", T1) == "attached"

    batch_b = ct.propose_pin(conn, ROOT_PATH, "bbb222", ZONE, "tester", T1)
    conn.commit()
    # prev_hash of the shadow is the currently active pin's commit.
    assert _pin(conn, "bbb222") == ("shadow", "aaa111", None)
    assert ct.attach_line(conn, shared, ZONE, CAND, batch_b, T1) == "attached"
    assert ct.attach_line(conn, solo, ZONE, CAND, batch_b, T1) == "attached"
    conn.commit()

    out_b = ct.promote(conn, ROOT_PATH, "bbb222", T2)
    conn.commit()
    assert out_b["converted_count"] == 2 and out_b["retired_count"] == 0
    assert out_b["prev_hash"] == "aaa111"
    assert _pin(conn, "aaa111") == ("retired", None, T1)
    assert _pin(conn, "bbb222") == ("active", "aaa111", T2)
    led_b = _batch(conn, batch_b)
    assert led_b["phase"] == "promoted"
    assert led_b["converted_count"] == 2 and led_b["retired_count"] == 0

    # Shared row: candidate line was attach-merged (soft-deleted, keeps
    # the shadow batch mark as history); the main line is untouched and
    # keeps its own batch mark (alpha exception CWC-1).
    assert _live_lines(conn, shared) == [(MAIN, "batch-main")]
    dead = conn.execute(
        "SELECT batch_id, deleted_at FROM zone_index WHERE raw_turn_id=? "
        "AND subzone=?", (shared, CAND)).fetchall()
    assert dead == [(batch_b, T2)]
    # Candidate-only row: its line became the main line in place and
    # keeps the shadow batch's mark.
    assert _live_lines(conn, solo) == [(MAIN, batch_b)]

    active = ct.active_pin(conn, ROOT_PATH)
    assert active is not None and active["pin_commit"] == "bbb222"


def test_cancel_shadow_retires_pin_and_batch_with_reason(
        conn: sqlite3.Connection):
    batch_a = ct.propose_pin(conn, ROOT_PATH, "aaa111", ZONE, "tester", T0)
    ct.promote(conn, ROOT_PATH, "aaa111", T1)
    batch_c = ct.propose_pin(conn, ROOT_PATH, "ccc333", ZONE, "tester", T2)
    conn.commit()
    assert _pin(conn, "ccc333") == ("shadow", "aaa111", None)

    returned = ct.cancel_shadow(conn, ROOT_PATH, "ccc333", T3,
                                "pin rejected by user")
    conn.commit()
    assert returned == batch_c
    assert _pin(conn, "ccc333")[0] == "retired"
    led_c = _batch(conn, batch_c)
    assert led_c["phase"] == "retired"
    assert led_c["ended_at"] == T3
    assert led_c["note"] is not None
    assert "pin rejected by user" in str(led_c["note"])
    # The active pin is untouched by the cancellation.
    active = ct.active_pin(conn, ROOT_PATH)
    assert active is not None and active["pin_commit"] == "aaa111"
    assert _batch(conn, batch_a)["phase"] == "promoted"


def test_duplicate_propose_raises_explicit_error(conn: sqlite3.Connection):
    ct.propose_pin(conn, ROOT_PATH, "aaa111", ZONE, "tester", T0)
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        ct.propose_pin(conn, ROOT_PATH, "aaa111", ZONE, "tester", T1)
    conn.rollback()
    rows = conn.execute(
        "SELECT state FROM ingest_pins WHERE root=?", (ROOT_PATH,)).fetchall()
    assert rows == [("shadow",)]  # never overwritten, never duplicated
    # The PK covers every state: re-proposing after promotion also fails.
    ct.promote(conn, ROOT_PATH, "aaa111", T1)
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        ct.propose_pin(conn, ROOT_PATH, "aaa111", ZONE, "tester", T2)
    conn.rollback()
    assert _pin(conn, "aaa111")[0] == "active"


def test_active_pin_none_and_missing_pin_guards(conn: sqlite3.Connection):
    assert ct.active_pin(conn, ROOT_PATH) is None
    assert ct.active_pin(conn, r"D:\no-such-root") is None
    with pytest.raises(ValueError):
        ct.cancel_shadow(conn, ROOT_PATH, "missing", T0, "nope")
    with pytest.raises(ValueError):
        ct.promote(conn, ROOT_PATH, "missing", T0)
    # Promote/cancel only act on shadow pins, not on the active one.
    ct.propose_pin(conn, ROOT_PATH, "aaa111", ZONE, "tester", T0)
    ct.promote(conn, ROOT_PATH, "aaa111", T1)
    conn.commit()
    with pytest.raises(ValueError):
        ct.promote(conn, ROOT_PATH, "aaa111", T2)
    with pytest.raises(ValueError):
        ct.cancel_shadow(conn, ROOT_PATH, "aaa111", T2, "too late")
    conn.rollback()
    assert _pin(conn, "aaa111")[0] == "active"
