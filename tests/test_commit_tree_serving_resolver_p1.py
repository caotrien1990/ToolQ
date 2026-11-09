"""PKG3 resolver law (SERVING_DECISIONS SQ-1): winner law, labels, filters.

DB is a temp file built by ensure_schema (clm_lib.schema); production is
never touched. Subzone convention (verified in pkg1/2 code): a zone_index
line stores the FULL subzone "<base>+<track>", base = the root's own
subzone in watched_folders; no known suffix (NULL included) = main line.
Live = zone_index.deleted_at IS NULL.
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
from clm_lib.schema import ensure_schema  # noqa: E402

ZONE = "Z1"
BASE = "code"
DEAD = "2026-02-01T00:00:00+00:00"


def _add_root(conn: sqlite3.Connection, path: str, zone: str = ZONE,
              subzone: str | None = BASE) -> None:
    conn.execute(
        "INSERT INTO watched_folders(path, db_path, zone, subzone, added_at) "
        "VALUES(?,?,?,?,?)",
        (path, "fixture.db", zone, subzone, "2026-01-01T00:00:00+00:00"),
    )


def _add_raw(conn: sqlite3.Connection, path: str, zone: str = ZONE) -> int:
    cur = conn.execute(
        "INSERT INTO raw_turns(writer, session_id, project, source_path, "
        "source_line_start, source_line_end, turn_index, user_prompt, "
        "assistant_response, prompt_sha256, content_hash, redacted, status, "
        "created_at, zone, source_type) "
        "VALUES('A','sess','proj',?,0,0,0,'prompt','answer text','psha',?,"
        "0,'captured','2026-01-01T00:00:00+00:00',?,'file')",
        (path, hashlib.sha256(path.encode("utf-8")).hexdigest(), zone),
    )
    return int(cur.lastrowid or 0)


def _add_line(conn: sqlite3.Connection, raw_id: int, zone: str,
              subzone: str | None, ingested_at: str,
              deleted_at: str | None = None) -> int:
    cur = conn.execute(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at, "
        "deleted_at) VALUES(?,?,?,?,?)",
        (raw_id, zone, subzone, ingested_at, deleted_at),
    )
    return int(cur.lastrowid or 0)


def _hit(raw_id: int) -> dict[str, Any]:
    return {"id": raw_id, "raw_turn_id": raw_id, "score": 1.0, "source": "fts"}


def _winner(conn: sqlite3.Connection, raw_id: int) -> dict[str, Any]:
    lines = api.resolve_zone_lines(conn, [raw_id])[raw_id]["lines"]
    assert lines, "expected at least one live line"
    return lines[0]


@pytest.fixture
def env(tmp_path: Path):
    conn = sqlite3.connect(tmp_path / "resolver.db")
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    root = str(tmp_path / "rootA")
    _add_root(conn, root)
    conn.commit()
    yield conn, root
    conn.close()


# --- track convention -------------------------------------------------------


def test_split_track_convention():
    assert api.split_track("code") == ("code", "main")
    assert api.split_track(None) == (None, "main")
    assert api.split_track("") == (None, "main")
    assert api.split_track("code+legacy") == ("code", "legacy")
    assert api.split_track("code+draft") == ("code", "draft")
    assert api.split_track("code+pin-candidate") == ("code", "pin-candidate")
    assert api.split_track("code+quarantine") == ("code", "quarantine")
    # Unknown suffix is not a track: the whole text stays a main base.
    assert api.split_track("code+writer-x") == ("code+writer-x", "main")
    # The suffix is taken after the LAST '+'.
    assert api.split_track("a+b+draft") == ("a+b", "draft")


def test_allowed_tracks_for_contexts():
    assert api.allowed_tracks_for() == frozenset({"main", "legacy"})
    assert api.allowed_tracks_for(tracks=["draft"]) == frozenset(
        {"main", "legacy", "draft"})
    assert api.allowed_tracks_for(corpus_view="with_legacy") == frozenset(
        {"main", "legacy"})
    assert api.allowed_tracks_for(corpus_view="with_draft") == frozenset(
        {"main", "legacy", "draft"})
    assert api.allowed_tracks_for(corpus_view="pinned_only") == frozenset({"main"})
    assert api.allowed_tracks_for(corpus_view="candidate_only") == frozenset(
        {"pin-candidate"})


# --- winner law -------------------------------------------------------------


def test_main_beats_newer_candidate(env):
    conn, root = env
    rid = _add_raw(conn, root + "/a.txt")
    _add_line(conn, rid, ZONE, "code", "2026-01-01T00:00:00+00:00")
    _add_line(conn, rid, ZONE, "code+pin-candidate", "2026-01-09T00:00:00+00:00")
    conn.commit()
    winner = _winner(conn, rid)
    assert (winner["track"], winner["subzone"]) == ("main", "code")
    assert api.resolve_serving_tracks(conn, [rid]) == {rid: "main"}
    # The candidate line is still there for its own bench universe.
    assert api.resolve_serving_tracks(
        conn, [rid], corpus_view="candidate_only") == {rid: "pin-candidate"}


def test_main_beats_newer_quarantine_live(env):
    """A live quarantine line never kills the main line of the same raw."""
    conn, root = env
    rid = _add_raw(conn, root + "/a.txt")
    _add_line(conn, rid, ZONE, "code", "2026-01-01T00:00:00+00:00")
    _add_line(conn, rid, ZONE, "code+quarantine", "2026-01-09T00:00:00+00:00")
    conn.commit()
    assert _winner(conn, rid)["track"] == "main"
    assert api.resolve_serving_tracks(conn, [rid]) == {rid: "main"}


def test_main_beats_legacy_and_draft_for_label(env):
    conn, root = env
    legacy_raw = _add_raw(conn, root + "/legacy.txt")
    _add_line(conn, legacy_raw, ZONE, "code+legacy", "2026-01-09T00:00:00+00:00")
    _add_line(conn, legacy_raw, ZONE, "code", "2026-01-01T00:00:00+00:00")
    draft_raw = _add_raw(conn, root + "/draft.txt")
    _add_line(conn, draft_raw, ZONE, "code+draft", "2026-01-09T00:00:00+00:00")
    _add_line(conn, draft_raw, ZONE, "code", "2026-01-01T00:00:00+00:00")
    conn.commit()
    for rid in (legacy_raw, draft_raw):
        assert _winner(conn, rid)["subzone"] == "code"
        # The serving track is the winner's: main, even with draft opted in.
        assert api.resolve_serving_tracks(conn, [rid]) == {rid: "main"}
        assert api.resolve_serving_tracks(
            conn, [rid], tracks=["draft"]) == {rid: "main"}


def test_track_priority_legacy_over_draft_over_candidate_over_quarantine(env):
    conn, root = env
    rid = _add_raw(conn, root + "/a.txt")
    _add_line(conn, rid, ZONE, "code+quarantine", "2026-01-09T00:00:00+00:00")
    _add_line(conn, rid, ZONE, "code+pin-candidate", "2026-01-08T00:00:00+00:00")
    _add_line(conn, rid, ZONE, "code+draft", "2026-01-07T00:00:00+00:00")
    _add_line(conn, rid, ZONE, "code+legacy", "2026-01-06T00:00:00+00:00")
    conn.commit()
    tracks = [ln["track"] for ln in
              api.resolve_zone_lines(conn, [rid])[rid]["lines"]]
    assert tracks == ["legacy", "draft", "pin-candidate", "quarantine"]


def test_winner_retired_falls_to_next_line(env):
    conn, root = env
    to_legacy = _add_raw(conn, root + "/a.txt")
    _add_line(conn, to_legacy, ZONE, "code", "2026-01-09T00:00:00+00:00",
              deleted_at=DEAD)
    _add_line(conn, to_legacy, ZONE, "code+legacy", "2026-01-01T00:00:00+00:00")
    to_draft = _add_raw(conn, root + "/b.txt")
    _add_line(conn, to_draft, ZONE, "code", "2026-01-09T00:00:00+00:00",
              deleted_at=DEAD)
    _add_line(conn, to_draft, ZONE, "code+draft", "2026-01-01T00:00:00+00:00")
    conn.commit()
    assert _winner(conn, to_legacy)["track"] == "legacy"
    assert api.resolve_serving_tracks(conn, [to_legacy]) == {to_legacy: "legacy"}
    assert _winner(conn, to_draft)["track"] == "draft"
    # Draft is not in the default served set; it needs the opt-in.
    assert api.resolve_serving_tracks(conn, [to_draft]) == {to_draft: None}
    assert api.resolve_serving_tracks(
        conn, [to_draft], tracks=["draft"]) == {to_draft: "draft"}


def test_named_subzone_beats_null_within_main(env):
    conn, root = env
    rid = _add_raw(conn, root + "/a.txt")
    _add_line(conn, rid, ZONE, "code", "2026-01-01T00:00:00+00:00")
    _add_line(conn, rid, ZONE, None, "2026-01-09T00:00:00+00:00")
    conn.commit()
    winner = _winner(conn, rid)
    assert winner["subzone"] == "code"


def test_root_base_match_beats_foreign_base(env):
    conn, root = env
    rid = _add_raw(conn, root + "/a.txt")
    _add_line(conn, rid, ZONE, "other", "2026-01-09T00:00:00+00:00")
    _add_line(conn, rid, ZONE, "code", "2026-01-01T00:00:00+00:00")
    conn.commit()
    assert _winner(conn, rid)["subzone"] == "code"


def test_tie_break_ingested_desc_then_id_desc(env):
    conn, root = env
    by_time = _add_raw(conn, root + "/a.txt")
    _add_line(conn, by_time, "ZA", "code", "2026-01-01T00:00:00+00:00")
    _add_line(conn, by_time, "ZB", "code", "2026-01-09T00:00:00+00:00")
    by_id = _add_raw(conn, root + "/b.txt")
    _add_line(conn, by_id, "ZA", "code", "2026-01-05T00:00:00+00:00")
    _add_line(conn, by_id, "ZB", "code", "2026-01-05T00:00:00+00:00")
    conn.commit()
    # Same track, different ingested_at: the later ingest wins.
    assert _winner(conn, by_time)["zone"] == "ZB"
    # Same track AND same ingested_at: the higher line id wins.
    assert _winner(conn, by_id)["zone"] == "ZB"


def test_zone_order_breaks_tie_before_ingested(env):
    conn, root = env
    rid = _add_raw(conn, root + "/a.txt")
    _add_line(conn, rid, "ZA", "code", "2026-01-01T00:00:00+00:00")
    _add_line(conn, rid, "ZB", "code", "2026-01-09T00:00:00+00:00")
    conn.commit()
    assert _winner(conn, rid)["zone"] == "ZB"  # no order: ingested DESC
    ordered = api.resolve_zone_lines(conn, [rid], zone_order=["ZA", "ZB"])
    assert ordered[rid]["lines"][0]["zone"] == "ZA"


# --- dead / missing lines ---------------------------------------------------


def test_all_lines_dead_not_served_no_label_no_fallback(env):
    conn, root = env
    rid = _add_raw(conn, root + "/a.txt", zone="ZFALL")
    _add_line(conn, rid, ZONE, "code", "2026-01-01T00:00:00+00:00",
              deleted_at=DEAD)
    _add_line(conn, rid, ZONE, "code+draft", "2026-01-02T00:00:00+00:00",
              deleted_at=DEAD)
    conn.commit()
    entry = api.resolve_zone_lines(conn, [rid])[rid]
    assert entry["has_lines"] is True and entry["lines"] == []
    for kwargs in ({}, {"tracks": ["draft"]},
                   {"corpus_view": "candidate_only"},
                   {"corpus_view": "with_draft"}):
        assert api.resolve_serving_tracks(conn, [rid], **kwargs) == {rid: None}
    hits = api.add_zone_metadata(conn, [_hit(rid)])
    assert "zone" not in hits[0] and "subzone" not in hits[0]


def test_no_lines_fallback_to_raw_turns_zone(env):
    conn, root = env
    rid = _add_raw(conn, root + "/a.txt", zone="ZFALL")
    conn.commit()
    entry = api.resolve_zone_lines(conn, [rid])[rid]
    assert entry["has_lines"] is False and entry["lines"] == []
    assert api.resolve_serving_tracks(conn, [rid]) == {rid: "main"}
    # Bench universes defined over lines/pins exclude line-less raws.
    assert api.resolve_serving_tracks(
        conn, [rid], corpus_view="candidate_only") == {rid: None}
    assert api.resolve_serving_tracks(
        conn, [rid], corpus_view="pinned_only") == {rid: None}
    hits = api.add_zone_metadata(conn, [_hit(rid)])
    assert hits[0].get("zone") == "ZFALL" and "subzone" not in hits[0]


# --- metadata + filters over the shared fixture -----------------------------


@pytest.fixture
def mixed(tmp_path: Path):
    conn = sqlite3.connect(tmp_path / "mixed.db")
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    root = str(tmp_path / "rootA")
    _add_root(conn, root)
    ids: dict[str, int] = {}
    ids["main_cand"] = _add_raw(conn, root + "/mc.txt")
    _add_line(conn, ids["main_cand"], ZONE, "code", "2026-01-01T00:00:00+00:00")
    _add_line(conn, ids["main_cand"], ZONE, "code+pin-candidate",
              "2026-01-09T00:00:00+00:00")
    ids["main_legacy"] = _add_raw(conn, root + "/ml.txt")
    _add_line(conn, ids["main_legacy"], ZONE, "code", "2026-01-01T00:00:00+00:00")
    _add_line(conn, ids["main_legacy"], ZONE, "code+legacy",
              "2026-01-09T00:00:00+00:00")
    ids["draft_only"] = _add_raw(conn, root + "/d.txt")
    _add_line(conn, ids["draft_only"], ZONE, "code+draft",
              "2026-01-05T00:00:00+00:00")
    ids["main_quar"] = _add_raw(conn, root + "/mq.txt")
    _add_line(conn, ids["main_quar"], ZONE, "code", "2026-01-01T00:00:00+00:00")
    _add_line(conn, ids["main_quar"], ZONE, "code+quarantine",
              "2026-01-09T00:00:00+00:00")
    ids["all_dead"] = _add_raw(conn, root + "/dead.txt", zone="ZFALL")
    _add_line(conn, ids["all_dead"], ZONE, "code", "2026-01-01T00:00:00+00:00",
              deleted_at=DEAD)
    ids["no_line"] = _add_raw(conn, root + "/none.txt", zone="ZFALL")
    conn.commit()
    yield conn, ids
    conn.close()


def test_add_zone_metadata_labels(mixed):
    conn, ids = mixed
    hits = api.add_zone_metadata(conn, [_hit(r) for r in ids.values()])
    labels = {h["raw_turn_id"]: (h.get("zone"), h.get("subzone")) for h in hits}
    assert labels[ids["main_cand"]] == (ZONE, "code")
    assert labels[ids["main_legacy"]] == (ZONE, "code")
    assert labels[ids["draft_only"]] == (ZONE, "code+draft")
    assert labels[ids["main_quar"]] == (ZONE, "code")
    # Every line retired: no label and NO raw_turns.zone fallback.
    assert labels[ids["all_dead"]] == (None, None)
    # Never indexed: fallback is the raw's own zone, with no subzone.
    assert labels[ids["no_line"]] == ("ZFALL", None)


def test_filter_hits_by_zone_live_lines_only(mixed):
    conn, ids = mixed
    hits = [_hit(r) for r in ids.values()]
    kept = {h["raw_turn_id"] for h in api.filter_hits_by_zone(conn, hits, [ZONE])}
    # all_dead's only line is in ZONE but dead, so it cannot pass; no_line
    # has no zone_index line at all, so the zone_index filter cannot pass it.
    assert kept == {ids["main_cand"], ids["main_legacy"], ids["draft_only"],
                    ids["main_quar"]}
    by_sub = {h["raw_turn_id"] for h in
              api.filter_hits_by_zone(conn, hits, [], subzones=["code"])}
    assert by_sub == {ids["main_cand"], ids["main_legacy"], ids["main_quar"]}


def test_filter_hits_by_zone_track_context(mixed):
    conn, ids = mixed
    hits = [_hit(r) for r in ids.values()]
    default_ctx = {h["raw_turn_id"] for h in api.filter_hits_by_zone(
        conn, hits, [ZONE], tracks=[])}
    assert ids["draft_only"] not in default_ctx
    assert ids["main_cand"] in default_ctx
    draft_ctx = {h["raw_turn_id"] for h in api.filter_hits_by_zone(
        conn, hits, [ZONE], tracks=["draft"])}
    assert ids["draft_only"] in draft_ctx
    cand_ctx = {h["raw_turn_id"] for h in api.filter_hits_by_zone(
        conn, hits, [ZONE], corpus_view="candidate_only")}
    assert cand_ctx == {ids["main_cand"]}


def test_filter_hits_by_track_scope_helper(mixed):
    conn, ids = mixed
    hits = [_hit(r) for r in ids.values()] + [{"id": 0, "score": 0.5}]
    kept = {h.get("raw_turn_id") for h in api.filter_hits_by_track_scope(conn, hits)}
    # Default context {main, legacy}: draft-only and all-dead drop out; the
    # never-indexed raw keeps the fallback; a hit without raw_turn_id is
    # outside the track universe and passes through untouched.
    assert kept == {ids["main_cand"], ids["main_legacy"], ids["main_quar"],
                    ids["no_line"], None}
    kept_draft = {h.get("raw_turn_id") for h in
                  api.filter_hits_by_track_scope(conn, hits, tracks=["draft"])}
    assert ids["draft_only"] in kept_draft


# --- raw_latest EXISTS -------------------------------------------------------


def test_raw_latest_exists_requires_live_line(env):
    conn, root = env
    live = _add_raw(conn, root + "/live.txt")
    _add_line(conn, live, ZONE, "code", "2026-01-01T00:00:00+00:00")
    dead_only = _add_raw(conn, root + "/dead.txt")
    _add_line(conn, dead_only, ZONE, "code", "2026-01-01T00:00:00+00:00",
              deleted_at=DEAD)
    dead_here_live_there = _add_raw(conn, root + "/both.txt")
    _add_line(conn, dead_here_live_there, ZONE, "code",
              "2026-01-01T00:00:00+00:00", deleted_at=DEAD)
    _add_line(conn, dead_here_live_there, "Z2", "code",
              "2026-01-01T00:00:00+00:00")
    conn.commit()
    in_z1 = {h["raw_turn_id"] for h in
             api.raw_latest_responses_query(conn, "latest", 10, [ZONE], [])}
    assert in_z1 == {live}
    in_z2 = {h["raw_turn_id"] for h in
             api.raw_latest_responses_query(conn, "latest", 10, ["Z2"], [])}
    assert in_z2 == {dead_here_live_there}
