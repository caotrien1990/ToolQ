# -*- coding: utf-8 -*-
"""C5 / G3b-F1 reproduction geometries (independent of the S6 evidence test).

The G3b auditor of the first C5 fix argued that the fall-through-to-insert
path can be defeated when the shared row already sits at the replace target
turn_index (only its stored line spans differ), because
_watch_file_identity looks rows up by (prompt_sha256, turn_index) and hands
back the shared row's own content_hash, so the INSERT is swallowed by
WHERE NOT EXISTS and no track-owned row is minted.

These tests build that geometry (plus the plain turn-move and
duplicate-chunk variants) with the watcher's real primitives (ingest_file +
replace_file_atomic + identity attach) and assert the filed C5 contract:
neither track's reconstruction digest changes because of the other track's
replace, and the shared row's stored position/spans are never rewritten by
the other track's replace.

Chunking facts this construction relies on (watcher chunk_text):
texts of at most 10000 chars are a single chunk; above that, the text is
split in MAX_CHUNK_CHARS=2000 windows that snap to the last blank-line
separator in the window's second half. Blocks of ~1145 chars therefore
land one per chunk. Every version below has 10 blocks (~11470 chars),
and the shared block X is always followed by the same suffix block S so
its chunk text (block + separator) is identical in every version.

Set CLM_WATCHER_PATH to run the same geometries against a different
watcher file (e.g. the pre-fix backup) as a sensitivity control.
"""

from __future__ import annotations

import hashlib
import importlib.util
from importlib.machinery import SourceFileLoader
import os
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
WATCHER_PATH = Path(os.environ.get("CLM_WATCHER_PATH") or (ROOT / "bin" / "clm_folder_watcher.py"))
ZONE = "Z5"
TRACK_A = "code"
TRACK_B = "code+draft"


def load_watcher():
    os.environ.setdefault("CLM_VISION_INGEST", "1")
    os.environ.setdefault("CLM_WATCHER_RUN_MAX_SEC", "0")
    bin_dir = str(ROOT / "bin")
    if bin_dir not in sys.path:
        sys.path.insert(0, bin_dir)
    loader = SourceFileLoader("clm_folder_watcher_c5repro", str(WATCHER_PATH))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    assert spec is not None
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


@pytest.fixture()
def sandbox(tmp_path):
    watcher = load_watcher()
    folder = tmp_path / "repro"
    folder.mkdir()
    conn = sqlite3.connect(str(tmp_path / "repro.db"))
    conn.row_factory = sqlite3.Row
    watcher.ensure_schema(conn)
    yield watcher, conn, folder
    conn.close()


def _lines_block(tag: str, n_lines: int, width: int) -> str:
    line = (f"{tag} " + "x" * max(1, width - len(tag) - 1))[:width]
    return "\n".join([line] * n_lines)


def _text(*blocks: str) -> str:
    return "\n\n".join(blocks)


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _digest(watcher, conn, folder, path, track):
    state = watcher.get_track_file_state(conn, zone=ZONE, root=str(folder), subzone=track)
    for key, value in state.items():
        if str(key) == str(path):
            return value
    raise AssertionError(f"path not in track state: {path}")


def _ingest(watcher, conn, path, text, track):
    path.write_text(text, encoding="utf-8")
    res = watcher.ingest_file(conn, str(path), ZONE, subzone=track, project="c5repro", content=text)
    assert res is not None
    return res


def _replace(watcher, conn, path, text, track):
    path.write_text(text, encoding="utf-8")
    res = watcher.replace_file_atomic(conn, str(path), ZONE, subzone=track, project="c5repro", content=text)
    assert res is not None
    return res


def _x_row(conn, path, track, x_chunk_text):
    row = conn.execute(
        "SELECT r.id, r.turn_index, r.source_line_start, r.source_line_end "
        "FROM zone_index AS zi JOIN raw_turns AS r ON r.id = zi.raw_turn_id "
        "WHERE zi.zone = ? AND zi.subzone = ? AND r.source_path = ? AND r.user_prompt = ? "
        "AND zi.deleted_at IS NULL AND r.deleted_at IS NULL",
        (ZONE, track, str(path), x_chunk_text),
    ).fetchone()
    assert row is not None
    return row


def _check_version(watcher, text, x_chunk_text, x_index):
    chunks = watcher.chunk_text(text)
    assert len(chunks) == 10, f"chunking precondition: expected 10 chunks, got {len(chunks)}"
    assert chunks[x_index][0] == x_chunk_text, "chunking precondition: X is not its own chunk"


def _setup_shared(sandbox):
    """A ingests [a0..a7, X, S] (X at chunk index 8); B ingests its own
    version [b0..b7, X, S] and attaches to A's row for X."""
    watcher, conn, folder = sandbox
    src = folder / "shared.txt"
    x = _lines_block("sharedx", 6, 190)
    s = _lines_block("suffixblk", 6, 190)
    x_chunk = x + "\n\n"
    a = [_lines_block(f"ablock{i}", 6, 190) for i in range(8)]
    b = [_lines_block(f"bblock{i}", 6, 190) for i in range(8)]
    v1 = _text(*a, x, s)
    _check_version(watcher, v1, x_chunk, 8)
    _ingest(watcher, conn, src, v1, TRACK_A)
    assert _digest(watcher, conn, folder, src, TRACK_A) == _sha(v1)
    v3 = _text(*b, x, s)
    _check_version(watcher, v3, x_chunk, 8)
    _ingest(watcher, conn, src, v3, TRACK_B)
    assert _digest(watcher, conn, folder, src, TRACK_B) == _sha(v3)
    row_a = _x_row(conn, src, TRACK_A, x_chunk)
    row_b = _x_row(conn, src, TRACK_B, x_chunk)
    assert row_b["id"] == row_a["id"], "precondition: B must attach to A's row for X"
    return watcher, conn, folder, src, x, x_chunk, s, a, b, v1, v3, row_a


def test_repro_turn_move(sandbox):
    watcher, conn, folder, src, x, x_chunk, s, a, b, v1, v3, row_a = _setup_shared(sandbox)
    before = (row_a["turn_index"], row_a["source_line_start"], row_a["source_line_end"])
    # B moves X from index 8 to index 4 (fork path: row is shared, position differs).
    v4 = _text(b[0], b[1], b[2], b[3], x, b[4], b[5], b[6], b[7], s)
    _check_version(watcher, v4, x_chunk, 4)
    _replace(watcher, conn, src, v4, TRACK_B)
    assert _digest(watcher, conn, folder, src, TRACK_B) == _sha(v4)
    assert _digest(watcher, conn, folder, src, TRACK_A) == _sha(v1), (
        "track A's digest broke after track B's replace"
    )
    row_a2 = _x_row(conn, src, TRACK_A, x_chunk)
    assert (row_a2["turn_index"], row_a2["source_line_start"], row_a2["source_line_end"]) == before, (
        "track B's replace rewrote track A's shared row position"
    )
    # Phase 2: A now moves its own X to index 0; B must stay intact.
    v2 = _text(x, *a, s)
    _check_version(watcher, v2, x_chunk, 0)
    _replace(watcher, conn, src, v2, TRACK_A)
    assert _digest(watcher, conn, folder, src, TRACK_A) == _sha(v2)
    assert _digest(watcher, conn, folder, src, TRACK_B) == _sha(v4), (
        "track B's digest broke after track A's replace"
    )


def test_repro_same_turn_span_shift(sandbox):
    """Auditor F1 geometry: the shared row already sits at B's target
    turn_index (8); only the stored line spans differ from B's target
    spans, so position-identical reuse must not fire and the insert
    branch is reached with the shared row sitting at (sha, target turn)."""
    watcher, conn, folder, src, x, x_chunk, s, a, b, v1, v3, row_a = _setup_shared(sandbox)
    before = (row_a["turn_index"], row_a["source_line_start"], row_a["source_line_end"])
    b0_tall = _lines_block("bblock0", 12, 95)
    v4 = _text(b0_tall, b[1], b[2], b[3], b[4], b[5], b[6], b[7], x, s)
    _check_version(watcher, v4, x_chunk, 8)
    chunks = watcher.chunk_text(v4)
    _, t_ls, t_le = chunks[8]
    assert (t_ls, t_le) != (before[1], before[2]), (
        "precondition: B's target spans for X must differ from the stored spans"
    )
    _replace(watcher, conn, src, v4, TRACK_B)
    assert _digest(watcher, conn, folder, src, TRACK_B) == _sha(v4)
    assert _digest(watcher, conn, folder, src, TRACK_A) == _sha(v1), (
        "track A's digest broke after track B's same-turn replace"
    )
    row_a2 = _x_row(conn, src, TRACK_A, x_chunk)
    assert (row_a2["turn_index"], row_a2["source_line_start"], row_a2["source_line_end"]) == before, (
        "track B's replace rewrote track A's shared row position/spans"
    )


def test_repro_duplicate_chunk(sandbox):
    watcher, conn, folder, src, x, x_chunk, s, a, b, v1, v3, row_a = _setup_shared(sandbox)
    before = (row_a["turn_index"], row_a["source_line_start"], row_a["source_line_end"])
    # B's new version contains X twice: at index 1 and at index 7.
    v4 = _text(b[0], x, b[1], b[2], b[3], b[4], b[5], x, b[6], s)
    chunks = watcher.chunk_text(v4)
    assert len(chunks) == 10
    assert chunks[1][0] == x_chunk and chunks[7][0] == x_chunk
    _replace(watcher, conn, src, v4, TRACK_B)
    assert _digest(watcher, conn, folder, src, TRACK_B) == _sha(v4)
    assert _digest(watcher, conn, folder, src, TRACK_A) == _sha(v1), (
        "track A's digest broke after track B's duplicate-chunk replace"
    )
    row_a2 = _x_row(conn, src, TRACK_A, x_chunk)
    assert (row_a2["turn_index"], row_a2["source_line_start"], row_a2["source_line_end"]) == before, (
        "track B's replace rewrote track A's shared row position"
    )


def test_repro_return_to_mint_index(sandbox):
    """G3b round-1 F1 geometry (the first auditor's executed repro): X is
    minted at index 0 for track A; an A-only replace moves the row in
    place to index 2 (its content_hash still encodes index 0); track B
    attaches at index 2; then B replaces so X must return to index 0 --
    the exact index the shared row's identity hash encodes. The insert
    branch must not silently keep the shared row at index 2."""
    watcher, conn, folder = sandbox
    src = folder / "shared.txt"
    x = _lines_block("sharedx", 6, 190)
    s = _lines_block("suffixblk", 6, 190)
    x_chunk = x + "\n\n"
    a = [_lines_block(f"ablock{i}", 6, 190) for i in range(8)]
    b = [_lines_block(f"bblock{i}", 6, 190) for i in range(8)]
    v1 = _text(x, *a, s)
    _check_version(watcher, v1, x_chunk, 0)
    _ingest(watcher, conn, src, v1, TRACK_A)
    assert _digest(watcher, conn, folder, src, TRACK_A) == _sha(v1)
    row_mint = _x_row(conn, src, TRACK_A, x_chunk)
    # A-only replace: X moves 0 -> 2 in place (hash still encodes index 0).
    v2 = _text(a[0], a[1], x, a[2], a[3], a[4], a[5], a[6], a[7], s)
    _check_version(watcher, v2, x_chunk, 2)
    _replace(watcher, conn, src, v2, TRACK_A)
    assert _digest(watcher, conn, folder, src, TRACK_A) == _sha(v2)
    row_a = _x_row(conn, src, TRACK_A, x_chunk)
    assert row_a["id"] == row_mint["id"], (
        "precondition: A's exclusive replace must move the minted row in place"
    )
    assert row_a["turn_index"] == 2
    before = (row_a["turn_index"], row_a["source_line_start"], row_a["source_line_end"])
    # B ingests its own version with X at index 2 and attaches to A's row.
    v3 = _text(b[0], b[1], x, b[2], b[3], b[4], b[5], b[6], b[7], s)
    _check_version(watcher, v3, x_chunk, 2)
    _ingest(watcher, conn, src, v3, TRACK_B)
    assert _digest(watcher, conn, folder, src, TRACK_B) == _sha(v3)
    row_b = _x_row(conn, src, TRACK_B, x_chunk)
    assert row_b["id"] == row_a["id"], "precondition: B must attach to A's row for X"
    # B replaces so X returns to index 0 -- the shared row's mint index.
    v4 = _text(x, *b, s)
    _check_version(watcher, v4, x_chunk, 0)
    _replace(watcher, conn, src, v4, TRACK_B)
    assert _digest(watcher, conn, folder, src, TRACK_B) == _sha(v4), (
        "track B's digest broke: X kept at the shared row's stored position "
        "instead of returning to index 0"
    )
    assert _digest(watcher, conn, folder, src, TRACK_A) == _sha(v2)
    row_a2 = _x_row(conn, src, TRACK_A, x_chunk)
    assert (row_a2["turn_index"], row_a2["source_line_start"], row_a2["source_line_end"]) == before
    row_b2 = _x_row(conn, src, TRACK_B, x_chunk)
    assert row_b2["turn_index"] == 0
    assert row_b2["id"] != row_a["id"], "B must own a distinct row for X at index 0"
