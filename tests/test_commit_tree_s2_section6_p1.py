"""S2_DECISION section 6 -- mandatory two-way test suite (items 1-8).

Filed for Pha 1 (campaign toolq-phase1-20261109) by pair T. SOT:
S2_DECISION_local.md section 6 (items 1-8) + section 5 C3/C5/C7/C9.
All tests run on sandbox DBs (tmp_path) against the NEW schema and the
new watcher of the atomic Pha 1 unit; no production DB is touched.
Tracks: TRACK_A = "code" (main), TRACK_B = "code+draft" (shadow).
"""

from __future__ import annotations

import hashlib
import importlib.util
import os
import sqlite3
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "bin" / "clm_folder_watcher.py"

ZONE = "Z5"
TRACK_A = "code"
TRACK_B = "code+draft"

CONTENT_X = (
    "Alpha main track note. The garden report describes roses, rain, "
    "and the morning watering schedule for the east beds.\n"
)
CONTENT_Y = (
    "Beta shadow track note. The harbour report describes tides, fog, "
    "and the evening ferry schedule for the north pier.\n"
)


def load_watcher():
    os.environ.setdefault("CLM_VISION_INGEST", "1")
    os.environ.setdefault("CLM_WATCHER_RUN_MAX_SEC", "1800")
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_s2_section6_p1", MODULE_PATH
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    setattr(module, "RUN_MAX_SEC", 1800.0)
    return module


@pytest.fixture(scope="module")
def watcher():
    return load_watcher()


@pytest.fixture
def sandbox(watcher, tmp_path: Path):
    db_path = tmp_path / "sandbox.db"
    conn = sqlite3.connect(db_path)
    watcher.ensure_schema(conn)
    conn.commit()
    folder = tmp_path / "root"
    folder.mkdir()
    try:
        yield watcher, conn, db_path, folder
    finally:
        conn.close()


def _write(path: Path, text: str) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    old = time.time() - 3600  # settle mtime so the fresh-mtime guard passes
    os.utime(path, (old, old))
    return str(path)


def _write_bytes(path: Path, data: bytes) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    old = time.time() - 3600
    os.utime(path, (old, old))
    return str(path)


def _ingest(watcher, conn, path, subzone, content):
    n = watcher.ingest_file(conn, path, ZONE, subzone, "root", content=content)
    conn.commit()
    return n


def _run_folder(watcher, conn, db_path, folder, subzone, ttl=None):
    watcher._RUN_T0 = time.monotonic()
    row = (str(folder), str(db_path), ZONE, subzone, 1, ttl, None, None)
    return watcher.watch_folder(
        conn, row, False, main_db_path=watcher.Path(str(db_path))
    )


def _live_rows(conn, source_path: str):
    return conn.execute(
        "SELECT id, user_prompt, session_id FROM raw_turns "
        "WHERE source_path=? AND source_type='file' AND deleted_at IS NULL "
        "ORDER BY id",
        (source_path,),
    ).fetchall()


def _live_lines(conn, source_path: str):
    """Live zone_index subzones for the live rows of one path."""
    return {
        row[0]
        for row in conn.execute(
            "SELECT z.subzone FROM zone_index z JOIN raw_turns r "
            "ON r.id = z.raw_turn_id WHERE r.source_path=? "
            "AND r.deleted_at IS NULL AND z.deleted_at IS NULL",
            (source_path,),
        )
    }


def _served_by_subzone(conn, subzone):
    return {
        row[0]
        for row in conn.execute(
            "SELECT r.user_prompt FROM raw_turns r JOIN zone_index z "
            "ON z.raw_turn_id=r.id WHERE z.subzone=? AND r.deleted_at IS NULL "
            "AND z.deleted_at IS NULL",
            (subzone,),
        )
    }


def _track_digest(watcher, conn, folder, subzone):
    state = watcher.get_track_file_state(
        conn, zone=ZONE, root=str(folder), subzone=subzone
    )
    return state


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ------------------------------------------------------------- section 6 item 1
def test_s6_item1_rescan_own_track_skips(sandbox):
    """Item 1: ingest (path, X) on the main track; a rescan of the main
    track with X must skip: inserted=0, no replace, row + main line intact."""
    watcher, conn, db_path, folder = sandbox
    src = _write(folder / "own.md", CONTENT_X)
    first = _run_folder(watcher, conn, db_path, folder, TRACK_A)
    assert first["inserted"] >= 1
    rows_before = _live_rows(conn, src)
    assert len(rows_before) == 1
    assert _live_lines(conn, src) == {TRACK_A}

    second = _run_folder(watcher, conn, db_path, folder, TRACK_A)
    assert second["errors"] == [], second["errors"]
    assert second["inserted"] == 0, second
    assert _live_rows(conn, src) == rows_before
    assert _live_lines(conn, src) == {TRACK_A}


# ------------------------------------------------------------- section 6 item 2
def test_s6_item2_cross_track_no_false_skip_both_directions(sandbox):
    """Item 2: no cross-track false skip, both directions. X lives on the
    main track, Y on the shadow track (same path). Scanning the main track
    with X on disk skips; scanning it with Y on disk must NOT skip (it goes
    down the main track's write branch). Mirror for the shadow track."""
    watcher, conn, db_path, folder = sandbox
    src = _write(folder / "cross.md", CONTENT_X)
    _ingest(watcher, conn, src, TRACK_A, CONTENT_X)
    _ingest(watcher, conn, src, TRACK_B, CONTENT_Y)

    stats = _run_folder(watcher, conn, db_path, folder, TRACK_A)
    assert stats["inserted"] == 0, stats  # own content: skip

    _write(Path(src), CONTENT_Y)
    _run_folder(watcher, conn, db_path, folder, TRACK_A)
    # Shadow's content: NOT a skip -- the main track goes down its write
    # branch. That branch reuses the existing Y row (prompt_sha match),
    # so stats["inserted"] can be 0; the discriminating evidence is the
    # track digest moving X -> Y and Y being served for the main track.
    assert _track_digest(watcher, conn, folder, TRACK_A).get(src) == _sha(CONTENT_Y)
    assert CONTENT_Y in _served_by_subzone(conn, TRACK_A)

    _write(Path(src), CONTENT_X)
    _run_folder(watcher, conn, db_path, folder, TRACK_B)
    # Mirror direction: NOT a skip. The write branch reuses the existing
    # X row, so stats["inserted"] can be 0; the discriminating evidence
    # is the track digest moving to X and X being served for track B.
    assert _track_digest(watcher, conn, folder, TRACK_B).get(src) == _sha(CONTENT_X)
    assert CONTENT_X in _served_by_subzone(conn, TRACK_B)


# ------------------------------------------------------------- section 6 item 3
def test_s6_item3_shadow_scan_unchanged_attaches_line_and_serves(sandbox):
    """Item 3: a shadow scan of an unchanged file must attach the shadow's
    own zone_index line to the shared row; serving per subzone then shows
    the content under both tracks."""
    watcher, conn, db_path, folder = sandbox
    src = _write(folder / "same.md", CONTENT_X)
    _run_folder(watcher, conn, db_path, folder, TRACK_A)
    assert _served_by_subzone(conn, TRACK_A) == {CONTENT_X}
    assert _live_lines(conn, src) == {TRACK_A}

    _run_folder(watcher, conn, db_path, folder, TRACK_B)
    assert _live_lines(conn, src) == {TRACK_A, TRACK_B}
    assert _served_by_subzone(conn, TRACK_B) == {CONTENT_X}
    assert _served_by_subzone(conn, TRACK_A) == {CONTENT_X}
    state = _track_digest(watcher, conn, folder, TRACK_B)
    assert state.get(src) == _sha(CONTENT_X)


# ------------------------------------------------------------- section 6 item 4
def test_s6_item4_shadow_change_keeps_main_track_content(sandbox):
    """Item 4: after the shadow track scans a changed file, the main
    track's serving is still its own (older) content."""
    watcher, conn, db_path, folder = sandbox
    src = _write(folder / "changed.md", CONTENT_X)
    _run_folder(watcher, conn, db_path, folder, TRACK_A)
    assert _served_by_subzone(conn, TRACK_A) == {CONTENT_X}

    _write(Path(src), CONTENT_Y)
    _run_folder(watcher, conn, db_path, folder, TRACK_B)
    assert _served_by_subzone(conn, TRACK_B) == {CONTENT_Y}
    assert _served_by_subzone(conn, TRACK_A) == {CONTENT_X}
    assert _track_digest(watcher, conn, folder, TRACK_A).get(src) == _sha(CONTENT_X)
    assert _track_digest(watcher, conn, folder, TRACK_B).get(src) == _sha(CONTENT_Y)


# ------------------------------------------------------------- section 6 item 5
def test_s6_item5_removal_absent_from_inventory_keeps_shadow_row(sandbox):
    """Item 5 (removal variant): P belongs only to the shadow track. The
    main track then scans while P is ABSENT from its inventory (deleted
    from disk). P's row and the shadow's line must survive
    (PLAN.md:35(iii) line-level law)."""
    watcher, conn, db_path, folder = sandbox
    src = _write(folder / "shadow_only.md", CONTENT_X)
    _run_folder(watcher, conn, db_path, folder, TRACK_B)
    assert _served_by_subzone(conn, TRACK_B) == {CONTENT_X}

    Path(src).unlink()
    stats = _run_folder(watcher, conn, db_path, folder, TRACK_A)
    assert stats["deleted"] == 0, stats
    assert len(_live_rows(conn, src)) == 1
    assert _live_lines(conn, src) == {TRACK_B}
    assert _served_by_subzone(conn, TRACK_B) == {CONTENT_X}


def test_s6_item5_ttl_case_with_explicit_ttl_and_aging(sandbox):
    """Item 5 (TTL companion case): same setup as the removal variant,
    plus the two parameter conditions of S2 section 6 item 5:
    (alpha) the main track's folder row carries a REAL ttl (ttl=1) --
    the probe helper _run_folder hardcodes ttl=None, so the row is built
    explicitly here; (beta) the row's created_at is aged past the
    apply_ttl cutoff by an explicit UPDATE step (no small-ttl shortcut
    exists: ttl is int()-cast and ttl=0 disables the purge gate).
    The main scan's TTL purge must not purge the shadow's row."""
    watcher, conn, db_path, folder = sandbox
    src = _write(folder / "shadow_ttl.md", CONTENT_X)
    _run_folder(watcher, conn, db_path, folder, TRACK_B)
    assert _served_by_subzone(conn, TRACK_B) == {CONTENT_X}

    # (beta) explicit aging step: push created_at far past the 1h cutoff.
    conn.execute(
        "UPDATE raw_turns SET created_at='2020-01-01T00:00:00+00:00' "
        "WHERE source_path=?",
        (src,),
    )
    conn.commit()

    Path(src).unlink()
    # (alpha) explicit folder row with ttl=1 (hours) for the main track.
    watcher._RUN_T0 = time.monotonic()
    row = (str(folder), str(db_path), ZONE, TRACK_A, 1, 1, None, None)
    stats = watcher.watch_folder(
        conn, row, False, main_db_path=watcher.Path(str(db_path))
    )
    assert stats["ttl_purged"] == 0, stats
    assert stats["deleted"] == 0, stats
    assert len(_live_rows(conn, src)) == 1
    assert _live_lines(conn, src) == {TRACK_B}
    assert _served_by_subzone(conn, TRACK_B) == {CONTENT_X}


# ------------------------------------------------------------- section 6 item 6
def _block(label: str) -> str:
    """One ~1100-char prose block; chunk_text cuts one chunk per block
    (blocks are joined by blank lines and each exceeds the 1000-char
    break threshold), so a 10-block text yields 10 chunks."""
    parts = []
    total = 0
    i = 0
    while total < 1100:
        sentence = (
            f"{label} segment {i} describes rivers, stones, gardens, "
            "ferries and the turning of the tides. "
        )
        parts.append(sentence)
        total += len(sentence)
        i += 1
    return "".join(parts)[:1100].ljust(1100, ".")


def _join(blocks) -> str:
    return "\n\n".join(blocks)


def test_s6_item6_shared_chunk_crossing_via_real_scans(sandbox):
    """Item 6 (C5): two contents share one chunk at different positions,
    built through REAL scans (watch_folder), including changed-file scans
    that go through replace_file_atomic. The shared chunk crosses at
    least one kept chunk of the other track (>=3 chunks; relative order
    changes for real). Digests are asserted for BOTH tracks after every
    changed-file scan, including the unchanged track (the potential
    victim of the prompt_sha reuse + turn_index UPDATE mechanism)."""
    watcher, conn, db_path, folder = sandbox
    shared = _block("SHARED")
    a_blocks = [_block(f"ALPHA{i}") for i in range(9)]
    b_blocks = [_block(f"BRAVO{i}") for i in range(9)]
    content_a = _join([shared] + a_blocks)                    # shared @0
    content_b = _join([b_blocks[0], b_blocks[1], shared] + b_blocks[2:])  # @2
    content_b2 = _join([b_blocks[0], b_blocks[1], b_blocks[2], shared] + b_blocks[3:])  # @3
    content_a2 = _join([a_blocks[0], shared] + a_blocks[1:])   # shared @1
    assert len(watcher.chunk_text(content_a)) >= 3

    src = _write(folder / "shared_chunk.md", content_a)
    _run_folder(watcher, conn, db_path, folder, TRACK_A)
    assert _track_digest(watcher, conn, folder, TRACK_A).get(src) == _sha(content_a)

    _write(Path(src), content_b)
    _run_folder(watcher, conn, db_path, folder, TRACK_B)
    assert _track_digest(watcher, conn, folder, TRACK_B).get(src) == _sha(content_b)
    assert _track_digest(watcher, conn, folder, TRACK_A).get(src) == _sha(content_a)

    # Changed-file scan for track B (replace path): shared chunk moves
    # from position 2 to position 3, crossing kept chunk BRAVO2.
    _write(Path(src), content_b2)
    _run_folder(watcher, conn, db_path, folder, TRACK_B)
    assert _track_digest(watcher, conn, folder, TRACK_B).get(src) == _sha(content_b2)
    assert _track_digest(watcher, conn, folder, TRACK_A).get(src) == _sha(content_a), (
        "track A's digest broke after track B's replace: the shared "
        "chunk row was reused/moved under track A"
    )

    # Changed-file scan for track A (replace path): shared chunk moves
    # to position 1; track B is the unchanged potential victim here.
    _write(Path(src), content_a2)
    _run_folder(watcher, conn, db_path, folder, TRACK_A)
    assert _track_digest(watcher, conn, folder, TRACK_A).get(src) == _sha(content_a2)
    assert _track_digest(watcher, conn, folder, TRACK_B).get(src) == _sha(content_b2), (
        "track B's digest broke after track A's replace: the shared "
        "chunk row was reused/moved under track B"
    )


# ------------------------------------------------------------- section 6 item 7
def test_s6_item7a_text_fast_path_attaches_shadow_line(sandbox, monkeypatch):
    """Item 7(a): TEXT fast path. The main track scans first (recording
    verified text signatures). A shadow scan of the unchanged target file
    must still attach the shadow's line -- the text fast-path return must
    not swallow it. A folder of 20 files keeps most files off the
    rotation's verify slice, so the fast path really engages."""
    monkeypatch.setenv("CLM_TEXT_SOURCE_SIGNATURE", "1")
    watcher, conn, db_path, folder = sandbox
    target = _write(folder / "target.txt", CONTENT_X)
    for i in range(19):
        _write(folder / f"filler{i:02}.txt", f"filler body {i} " + CONTENT_X)
    _run_folder(watcher, conn, db_path, folder, TRACK_A)
    assert _live_lines(conn, target) == {TRACK_A}

    stats = _run_folder(watcher, conn, db_path, folder, TRACK_B)
    assert stats["text_skipped_unchanged"] >= 1, stats
    assert TRACK_B in _live_lines(conn, target), (
        "shadow line missing after text fast-path scan: the fast-path "
        "return swallowed the attach step"
    )
    assert CONTENT_X in _served_by_subzone(conn, TRACK_B)


def test_s6_item7b_vision_skip_gate_attaches_shadow_line(sandbox):
    """Item 7(b), skip fixture: the main track has ingested the vision
    file and stamped its source signature (seeded here with the same two
    writes a main scan performs -- ingest_file + record_source_signature
    -- so the sandbox needs no vision decode). A shadow scan of the
    unchanged file must take the vision-skip gate, attach its line, and
    not re-decode (inserted=0, no new rows)."""
    watcher, conn, db_path, folder = sandbox
    src = _write_bytes(folder / "pic.png", b"\x89PNG\r\n\x1a\n" + b"0" * 64)
    _ingest(watcher, conn, src, TRACK_A, "vision description of pic")
    st = os.stat(src)
    watcher.record_source_signature(conn, src, ZONE, st.st_size, st.st_mtime, "d")
    conn.commit()
    rows_before = _live_rows(conn, src)
    assert len(rows_before) == 1

    stats = _run_folder(watcher, conn, db_path, folder, TRACK_B)
    assert stats["vision_skipped_unchanged"] == 1, stats
    assert stats["inserted"] == 0, stats
    assert _live_rows(conn, src) == rows_before
    assert _live_lines(conn, src) == {TRACK_A, TRACK_B}


def test_s6_item7b_vision_adopt_gate_attaches_shadow_line(sandbox):
    """Item 7(b), adopt fixture: the row already exists in db_state but
    NO source signature was ever stamped (e.g. first load ran with the
    signature flag off). A shadow scan must take the vision-adopt gate,
    attach its line, and stamp the signature -- the adopt return must
    not swallow the attach."""
    watcher, conn, db_path, folder = sandbox
    src = _write_bytes(folder / "pic2.png", b"\x89PNG\r\n\x1a\n" + b"1" * 64)
    _ingest(watcher, conn, src, TRACK_A, "vision description of pic2")
    assert conn.execute(
        "SELECT COUNT(*) FROM source_signature WHERE source_path=?", (src,)
    ).fetchone()[0] == 0

    stats = _run_folder(watcher, conn, db_path, folder, TRACK_B)
    assert stats["vision_adopted"] == 1, stats
    assert _live_lines(conn, src) == {TRACK_A, TRACK_B}
    assert conn.execute(
        "SELECT COUNT(*) FROM source_signature WHERE source_path=?", (src,)
    ).fetchone()[0] == 1


# ------------------------------------------------------------- section 6 item 8
def test_s6_item8_oracle_equality_on_legacy_fixture(sandbox):
    """Item 8: after the shared chunk-join refactor, get_db_file_state on
    a legacy-shaped fixture returns EXACTLY the independently computed
    dict (full-dict equality: every key, every digest). The fixture has
    multi-chunk files (chunks inserted out of order), a soft-deleted row
    and an outside-root row, both of which must be excluded."""
    watcher, conn, _db, folder = sandbox

    def add_row(path, chunks, deleted=False):
        ids = []
        for idx, chunk in enumerate(chunks):
            psha = hashlib.sha256(chunk.encode("utf-8")).hexdigest()
            chash = hashlib.sha256(
                f"{path}|{idx}|{chunk}".encode("utf-8")
            ).hexdigest()
            cur = conn.execute(
                "INSERT INTO raw_turns(writer,session_id,project,source_path,"
                "source_line_start,source_line_end,turn_index,user_prompt,"
                "prompt_sha256,content_hash,redacted,status,created_at,zone,"
                "source_type,deleted_at) "
                "VALUES('A','sess','proj',?,0,0,?,?,?,?,0,'captured',?,?,"
                "'file',?)",
                (
                    path, idx, chunk, psha, chash,
                    "2026-11-09T00:00:00+00:00", ZONE,
                    "2026-11-09T01:00:00+00:00" if deleted else None,
                ),
            )
            ids.append(cur.lastrowid)
        return ids

    f1 = str(folder / "a.txt")
    f2 = str(folder / "sub" / "b.txt")
    # Insert chunk idx 1 before idx 0: reconstruction must follow
    # ORDER BY source_path, turn_index, id, not insertion order.
    ids_f1 = add_row(f1, ["beta"]) + add_row(f1, ["alpha "])
    conn.execute(
        "UPDATE raw_turns SET turn_index=1 WHERE id=?", (ids_f1[0],)
    )
    conn.execute(
        "UPDATE raw_turns SET turn_index=0 WHERE id=?", (ids_f1[1],)
    )
    add_row(f2, ["gamma"])
    add_row(str(folder / "dead.txt"), ["dead"], deleted=True)
    add_row(str(folder.parent / "outside.txt"), ["outside"])
    for rid in ids_f1:
        conn.execute(
            "INSERT INTO zone_index(raw_turn_id,zone,subzone,ingested_at) "
            "VALUES(?,?,?,?)",
            (rid, ZONE, TRACK_A, "2026-11-09T00:00:00+00:00"),
        )
    conn.commit()

    expected = {f1: _sha("alpha beta"), f2: _sha("gamma")}
    assert watcher.get_db_file_state(conn, zone=ZONE, root=str(folder)) == expected
    assert watcher.get_track_file_state(
        conn, zone=ZONE, root=str(folder), subzone=TRACK_A
    ) == {f1: expected[f1]}
