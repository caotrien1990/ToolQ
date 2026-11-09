"""PKG3 default-equivalence invariant (EXEC_SPEC3 item 3 regression law).

On a PLAIN fixture -- no dead zone_index lines, no track-suffixed
subzones, no tracks/corpus_view opt-in -- filtering, labels and the
retrieve-level eligibility must equal the pre-pkg3 behaviour.

Method choice (recorded per spec): expectations are HARD-CODED on the
data below instead of extracting HEAD code into a temp module inside
the test. Rationale: the HEAD versions of these functions are not
self-contained (the tree's own AST-extraction precedent,
test_sixpoint_retrieval_fallback, works only for the fallback branch of
filter_hits_by_zone with a hand-built namespace), and pkg3's resolver
depends on late-bound routes globals, so an extracted-HEAD oracle would
be brittle and would mostly test the extraction harness. On plain data
the pre-pkg3 semantics are unambiguous: one membership line per raw
(two lines for the multi-line raw, where the newer named line wins
under both the old ingested_at ordering and the new winner law), the
label is that line, the zone filter keeps exactly the raws holding a
line in the requested zone/subzone, and a never-indexed raw falls back
to raw_turns.zone. DB is a temp file built by ensure_schema.
"""
from __future__ import annotations

import hashlib
import sqlite3
import sys
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

import clm_librarian_api as api  # noqa: E402
from clm_lib import routes_read as rr  # noqa: E402
from clm_lib.schema import ensure_schema  # noqa: E402


def _add_raw(conn: sqlite3.Connection, path: str, zone: str, ts: str) -> int:
    cur = conn.execute(
        "INSERT INTO raw_turns(writer, session_id, project, source_path, "
        "source_line_start, source_line_end, turn_index, user_prompt, "
        "assistant_response, assistant_timestamp, prompt_sha256, "
        "content_hash, redacted, status, created_at, zone, source_type) "
        "VALUES('A','sess','proj',?,0,0,0,'prompt','answer text',?,'psha',?,"
        "0,'captured',?,?,'file')",
        (path, ts, hashlib.sha256(path.encode("utf-8")).hexdigest(), ts, zone),
    )
    return int(cur.lastrowid or 0)


def _add_line(conn: sqlite3.Connection, raw_id: int, zone: str,
              subzone: str | None, ingested_at: str) -> None:
    conn.execute(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) "
        "VALUES(?,?,?,?)",
        (raw_id, zone, subzone, ingested_at),
    )


def _hit(raw_id: int) -> dict[str, Any]:
    return {"id": raw_id, "raw_turn_id": raw_id, "score": 1.0, "source": "fts"}


@pytest.fixture
def plain(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    conn = sqlite3.connect(tmp_path / "plain.db")
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    root = str(tmp_path / "rootA")
    conn.execute(
        "INSERT INTO watched_folders(path, db_path, zone, subzone, added_at) "
        "VALUES(?,?,?,?,?)",
        (root, "fixture.db", "Z1", "code", "2026-01-01T00:00:00+00:00"),
    )
    ids: dict[str, int] = {}
    ids["code"] = _add_raw(conn, root + "/code.txt", "Z1",
                           "2026-01-01T00:00:00+00:00")
    _add_line(conn, ids["code"], "Z1", "code", "2026-01-01T00:00:00+00:00")
    ids["null_sub"] = _add_raw(conn, root + "/null.txt", "Z1",
                               "2026-01-02T00:00:00+00:00")
    _add_line(conn, ids["null_sub"], "Z1", None, "2026-01-02T00:00:00+00:00")
    ids["notes"] = _add_raw(conn, root + "/notes.txt", "Z2",
                            "2026-01-03T00:00:00+00:00")
    _add_line(conn, ids["notes"], "Z2", "notes", "2026-01-03T00:00:00+00:00")
    # Multi-line plain raw (the production Z2/<NULL> + Z2/code shape):
    # the newer, named line is the label under old and new law alike.
    ids["multi"] = _add_raw(conn, root + "/multi.txt", "Z1",
                            "2026-01-04T00:00:00+00:00")
    _add_line(conn, ids["multi"], "Z1", None, "2026-01-01T00:00:00+00:00")
    _add_line(conn, ids["multi"], "Z1", "code", "2026-01-04T00:00:00+00:00")
    ids["no_line"] = _add_raw(conn, root + "/none.txt", "ZFALL",
                              "2026-01-05T00:00:00+00:00")
    conn.commit()
    monkeypatch.setattr(rr, "resolve_serving_tracks",
                        api.resolve_serving_tracks, raising=False)
    monkeypatch.setattr(rr, "filter_hits_by_zone",
                        api.filter_hits_by_zone, raising=False)
    yield conn, ids
    conn.close()


# Hard-coded pre-pkg3 expectations for the plain fixture above.
EXPECTED_LABELS = {
    "code": ("Z1", "code"),
    "null_sub": ("Z1", None),
    "notes": ("Z2", "notes"),
    "multi": ("Z1", "code"),
    "no_line": ("ZFALL", None),
}


def test_metadata_labels_match_pre_pkg3(plain):
    conn, ids = plain
    hits = api.add_zone_metadata(conn, [_hit(r) for r in ids.values()])
    labels = {name: (next(h for h in hits if h["raw_turn_id"] == rid).get("zone"),
                     next(h for h in hits if h["raw_turn_id"] == rid).get("subzone"))
              for name, rid in ids.items()}
    assert labels == EXPECTED_LABELS


def test_zone_and_subzone_filters_match_pre_pkg3(plain):
    conn, ids = plain
    hits = [_hit(r) for r in ids.values()]
    in_z1 = {h["raw_turn_id"] for h in api.filter_hits_by_zone(conn, hits, ["Z1"])}
    assert in_z1 == {ids["code"], ids["null_sub"], ids["multi"]}
    in_z2 = {h["raw_turn_id"] for h in api.filter_hits_by_zone(conn, hits, ["Z2"])}
    assert in_z2 == {ids["notes"]}
    by_code = {h["raw_turn_id"] for h in
               api.filter_hits_by_zone(conn, hits, [], subzones=["code"])}
    assert by_code == {ids["code"], ids["multi"]}
    # No zone/subzone/track context at all: the filter is a pass-through.
    assert api.filter_hits_by_zone(conn, list(hits), []) == hits


def test_retrieve_level_eligibility_keeps_every_plain_raw(plain):
    conn, ids = plain
    hits = [_hit(r) for r in ids.values()]
    # api track-scope helper, default context.
    kept = {h["raw_turn_id"] for h in api.filter_hits_by_track_scope(conn, hits)}
    assert kept == set(ids.values())
    # routes retrieve-level filter, empty scope (what both handlers run
    # for a request without tracks/corpus_view).
    kept_rr = {h["raw_turn_id"] for h in rr._track_filter_hits(
        conn, hits, {"tracks": [], "corpus_view": None})}
    assert kept_rr == set(ids.values())
    # Serving track of every plain raw is main.
    serving = api.resolve_serving_tracks(conn, sorted(ids.values()))
    assert serving == {rid: "main" for rid in ids.values()}


def test_raw_latest_matches_pre_pkg3_on_plain_fixture(plain):
    conn, ids = plain
    in_z1 = [h["raw_turn_id"] for h in
             api.raw_latest_responses_query(conn, "latest", 10, ["Z1"], [])]
    # Distinct assistant_timestamps: newest first (multi, null_sub, code).
    assert in_z1 == [ids["multi"], ids["null_sub"], ids["code"]]
    in_z2 = [h["raw_turn_id"] for h in
             api.raw_latest_responses_query(conn, "latest", 10, ["Z2"], [])]
    assert in_z2 == [ids["notes"]]
