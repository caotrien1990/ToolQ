"""PKG3 scope layer (SERVING_DECISIONS SQ-2/SQ-4): parse, eligibility,
two-layer draft caps, pinned universe, degraded paths.

Eligibility is exercised at the function level through routes_read's own
helpers (_track_filter_hits / _track_final_page / _checkpoint_fts) -- the
exact functions both handlers and every degraded branch call -- because
the tree's routes tests bind api functions onto the routes module the
same way (see test_sixpoint_retrieval_fallback / test_audit16). The pool
layer of the cap lives inline in _hybrid_retrieve over _cap_draft_hits
with floor(_RERANK_TOPN/3); it is tested through that helper with a
synthetic fused hit list of pool size 30. DB is a temp file built by
ensure_schema; production is never touched.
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
from clm_lib import retrieval_deadline as wall  # noqa: E402
from clm_lib import routes_read as rr  # noqa: E402
from clm_lib.schema import ensure_schema  # noqa: E402

ZONE = "Z1"
DEAD = "2026-02-01T00:00:00+00:00"
DRAFT_SCOPE: dict[str, Any] = {"tracks": ["draft"], "corpus_view": None}
DEFAULT_SCOPE: dict[str, Any] = {"tracks": [], "corpus_view": None}


def _add_root(conn: sqlite3.Connection, path: str) -> None:
    conn.execute(
        "INSERT INTO watched_folders(path, db_path, zone, subzone, added_at) "
        "VALUES(?,?,?,?,?)",
        (path, "fixture.db", ZONE, "code", "2026-01-01T00:00:00+00:00"),
    )


def _add_raw(conn: sqlite3.Connection, path: str) -> int:
    cur = conn.execute(
        "INSERT INTO raw_turns(writer, session_id, project, source_path, "
        "source_line_start, source_line_end, turn_index, user_prompt, "
        "assistant_response, prompt_sha256, content_hash, redacted, status, "
        "created_at, zone, source_type) "
        "VALUES('A','sess','proj',?,0,0,0,'prompt','answer text','psha',?,"
        "0,'captured','2026-01-01T00:00:00+00:00',?,'file')",
        (path, hashlib.sha256(path.encode("utf-8")).hexdigest(), ZONE),
    )
    return int(cur.lastrowid or 0)


def _add_line(conn: sqlite3.Connection, raw_id: int, subzone: str | None,
              deleted_at: str | None = None) -> None:
    conn.execute(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at, "
        "deleted_at) VALUES(?,?,?,?,?)",
        (raw_id, ZONE, subzone, "2026-01-05T00:00:00+00:00", deleted_at),
    )


def _hit(raw_id: int, path: str = "") -> dict[str, Any]:
    hit: dict[str, Any] = {"id": raw_id, "raw_turn_id": raw_id,
                           "score": 1.0, "source": "fts"}
    if path:
        hit["source_path"] = path
    return hit


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    conn = sqlite3.connect(tmp_path / "scope.db")
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    root_a = str(tmp_path / "rootA")
    root_b = str(tmp_path / "rootB")
    _add_root(conn, root_a)
    _add_root(conn, root_b)
    ids: dict[str, int] = {}
    paths: dict[str, str] = {}

    def make(name: str, root: str, *subzones: str | None,
             dead: bool = False) -> None:
        path = root + "/" + name + ".txt"
        rid = _add_raw(conn, path)
        for sub in subzones:
            _add_line(conn, rid, sub, deleted_at=DEAD if dead else None)
        ids[name] = rid
        paths[name] = path

    make("main", root_a, "code")
    make("legacy", root_a, "code+legacy")
    make("draft", root_a, "code+draft")
    make("cand", root_a, "code+pin-candidate")
    make("quar", root_a, "code+quarantine")
    make("main_quar", root_a, "code", "code+quarantine")
    make("main_draft", root_a, "code", "code+draft")
    make("all_dead", root_a, "code", dead=True)
    make("other_main", root_b, "code")
    ids["no_line"] = _add_raw(conn, root_a + "/no_line.txt")
    paths["no_line"] = root_a + "/no_line.txt"
    conn.commit()
    # Bind the api resolver/filter onto the routes module, exactly the
    # late-bind the handlers perform via _bind_api_globals().
    monkeypatch.setattr(rr, "resolve_serving_tracks",
                        api.resolve_serving_tracks, raising=False)
    monkeypatch.setattr(rr, "filter_hits_by_zone",
                        api.filter_hits_by_zone, raising=False)
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "0")
    yield conn, ids, paths, root_a, root_b
    conn.close()


def _kept(conn: sqlite3.Connection, hits: list[dict[str, Any]],
          scope: dict[str, Any] | None) -> set[Any]:
    return {h.get("raw_turn_id") for h in rr._track_filter_hits(conn, hits, scope)}


# --- parse -------------------------------------------------------------------


def test_parse_tracks_draft_valid():
    assert rr._parse_track_scope({"tracks": ["draft"]}) == {
        "tracks": ["draft"], "corpus_view": None}
    assert rr._parse_track_scope({"tracks": "draft"}) == {
        "tracks": ["draft"], "corpus_view": None}
    assert rr._parse_track_scope({}) == {"tracks": [], "corpus_view": None}
    assert rr._parse_track_scope({"tracks": ["draft", "draft"]}) == {
        "tracks": ["draft"], "corpus_view": None}


@pytest.mark.parametrize("bad", ["quarantine", "pin-candidate", "candidate",
                                 "legacy", "main"])
def test_parse_tracks_non_draft_is_explicit_error(bad: str):
    with pytest.raises(ValueError, match="only 'draft'"):
        rr._parse_track_scope({"tracks": [bad]})


@pytest.mark.parametrize("view", ["with_legacy", "pinned_only", "with_draft"])
def test_parse_corpus_view_valid(view: str):
    assert rr._parse_track_scope({"corpus_view": view}) == {
        "tracks": [], "corpus_view": view}


def test_parse_corpus_view_candidate_only_needs_root_and_pin():
    with pytest.raises(ValueError, match="candidate_only requires"):
        rr._parse_track_scope({"corpus_view": "candidate_only"})
    with pytest.raises(ValueError, match="candidate_only requires"):
        rr._parse_track_scope({"corpus_view": "candidate_only", "root": "/r"})
    with pytest.raises(ValueError, match="candidate_only requires"):
        rr._parse_track_scope({"corpus_view": "candidate_only", "pin": "abc"})
    ok = rr._parse_track_scope(
        {"corpus_view": "candidate_only", "root": "/r", "pin": "abc"})
    assert ok == {"tracks": [], "corpus_view": "candidate_only"}


def test_parse_corpus_view_bogus_is_explicit_error():
    with pytest.raises(ValueError, match="invalid corpus_view"):
        rr._parse_track_scope({"corpus_view": "everything"})


# --- eligibility at the retrieve-function level ------------------------------


def test_eligibility_default_scope(env):
    conn, ids, _, _, _ = env
    hits = [_hit(r) for r in ids.values()] + [{"id": 0, "score": 0.5}]
    kept = _kept(conn, hits, DEFAULT_SCOPE)
    assert kept == {ids["main"], ids["legacy"], ids["main_quar"],
                    ids["main_draft"], ids["other_main"], ids["no_line"], None}


def test_eligibility_draft_opt_in(env):
    conn, ids, _, _, _ = env
    hits = [_hit(r) for r in ids.values()]
    kept = _kept(conn, hits, DRAFT_SCOPE)
    assert ids["draft"] in kept
    # Candidate/quarantine-only raws stay out even with the draft opt-in.
    assert ids["cand"] not in kept and ids["quar"] not in kept
    assert ids["all_dead"] not in kept


def test_eligibility_corpus_views(env):
    conn, ids, _, _, _ = env
    hits = [_hit(r) for r in ids.values()]
    with_draft = _kept(conn, hits, {"tracks": [], "corpus_view": "with_draft"})
    assert {ids["main"], ids["legacy"], ids["draft"]} <= with_draft
    assert ids["cand"] not in with_draft and ids["quar"] not in with_draft
    cand_only = _kept(conn, hits,
                      {"tracks": [], "corpus_view": "candidate_only"})
    assert cand_only == {ids["cand"]}
    with_legacy = _kept(conn, hits,
                        {"tracks": [], "corpus_view": "with_legacy"})
    assert ids["legacy"] in with_legacy and ids["draft"] not in with_legacy
    assert ids["no_line"] in with_legacy


def test_oversampling_scoped_candidate_limit(env, monkeypatch):
    conn, _, _, _, _ = env
    monkeypatch.delenv("CLM_CAND_DEPTH", raising=False)
    monkeypatch.delenv("CLM_QUERY_CANDIDATE_K", raising=False)
    assert rr._scoped_candidate_limit(conn, 5, [], [], None) == 50
    assert rr._scoped_candidate_limit(conn, 5, [], [], DEFAULT_SCOPE) == 50
    assert rr._scoped_candidate_limit(conn, 5, [], [], DRAFT_SCOPE) == 100
    assert rr._scoped_candidate_limit(
        conn, 5, [], [], {"tracks": [], "corpus_view": "with_draft"}) == 100
    monkeypatch.setenv("CLM_QUERY_CANDIDATE_K", "150")
    assert rr._scoped_candidate_limit(conn, 5, [], [], DRAFT_SCOPE) == 200


# --- two-layer caps ------------------------------------------------------------


def test_pool_layer_cap_floor(env):
    conn, ids, paths, root_a, _ = env
    # Synthetic fused list of pool size 30: 12 draft hits + 18 main hits.
    draft_ids = []
    for i in range(11):
        rid = _add_raw(conn, root_a + f"/pool_d{i}.txt")
        _add_line(conn, rid, "code+draft")
        draft_ids.append(rid)
    conn.commit()
    all_draft = [ids["draft"], *draft_ids]
    hits = []
    for i in range(18):
        hits.append(_hit(ids["main"], paths["main"]))
        if i < len(all_draft):
            hits.append(_hit(all_draft[i], root_a + "/pool.txt"))
    hits = hits[:30]
    assert len(hits) == 30
    serving_draft = rr._track_draft_ids(conn, hits, DRAFT_SCOPE)
    assert serving_draft == set(all_draft)
    capped = rr._cap_draft_hits(hits, serving_draft, 30 // 3)
    kept_draft = [h for h in capped
                  if int(h.get("raw_turn_id") or 0) in serving_draft]
    assert len(kept_draft) == 10  # floor(30/3)
    # Excess drafts drop from the tail: the first 10 in order survive.
    assert [h["raw_turn_id"] for h in kept_draft] == all_draft[:10]


def test_final_page_cap_and_demote(env):
    conn, ids, paths, root_a, _ = env
    shared = root_a + "/shared.txt"
    extra_drafts = []
    for i in range(3):
        rid = _add_raw(conn, root_a + f"/page_d{i}.txt")
        _add_line(conn, rid, "code+draft")
        extra_drafts.append(rid)
    conn.commit()
    draft_same_path = _hit(ids["draft"], shared)
    main_same_path = _hit(ids["main"], shared)
    hits = [draft_same_path, main_same_path] + [
        _hit(r, root_a + f"/page_d{i}.txt") for i, r in enumerate(extra_drafts)
    ] + [_hit(ids["legacy"], paths["legacy"]), _hit(ids["main_quar"],
                                                    paths["main_quar"]),
         _hit(ids["other_main"], paths["other_main"]),
         _hit(ids["main_draft"], paths["main_draft"])]
    assert len(hits) == 9
    page = rr._track_final_page(conn, hits, 9, DRAFT_SCOPE)
    draft_set = rr._track_draft_ids(conn, page, DRAFT_SCOPE)
    n_draft = sum(1 for h in page
                  if int(h.get("raw_turn_id") or 0) in draft_set)
    assert n_draft <= 9 // 3  # floor(top_k/3), excess cut with no backfill
    assert len(page) == 9 - (4 - n_draft)
    order = [h["raw_turn_id"] for h in page]
    # The draft of a path ranks after the main hit of the same path.
    assert order.index(ids["main"]) < order.index(ids["draft"])


def test_corpus_view_disables_final_page_caps(env):
    conn, ids, paths, root_a, _ = env
    shared = root_a + "/shared.txt"
    hits = [_hit(ids["draft"], shared), _hit(ids["main"], shared),
            _hit(ids["draft"], shared), _hit(ids["draft"], shared),
            _hit(ids["draft"], shared)]
    scope = {"tracks": [], "corpus_view": "with_draft"}
    page = rr._track_final_page(conn, list(hits), 5, scope)
    # Bench views measure: no cap (floor(5/3)=1 would cut 3) and no demote.
    assert [h["raw_turn_id"] for h in page] == [h["raw_turn_id"] for h in hits]


# --- pinned_only ----------------------------------------------------------------


def test_pinned_only_empty_without_active_pin(env):
    conn, ids, _, _, _ = env
    hits = [_hit(r) for r in ids.values()]
    kept = _kept(conn, hits, {"tracks": [], "corpus_view": "pinned_only"})
    assert kept == set()


def test_pinned_only_serves_only_main_under_active_root(env):
    conn, ids, _, root_a, _ = env
    conn.execute(
        "INSERT INTO ingest_pins(root, pin_commit, state, created_at) "
        "VALUES(?,?,?,?)", (root_a, "abc123", "active", "2026-01-01T00:00:00+00:00"))
    conn.commit()
    hits = [_hit(r) for r in ids.values()]
    kept = _kept(conn, hits, {"tracks": [], "corpus_view": "pinned_only"})
    # Only main-track raws physically under the pinned root; main_draft's
    # serving track is main (its main line wins), so it is in.
    assert kept == {ids["main"], ids["main_quar"], ids["main_draft"]}


# --- degraded paths ----------------------------------------------------------------


def test_checkpoint_fts_respects_scope(env, monkeypatch):
    conn, ids, _, _, _ = env
    saved: list[Any] = []
    monkeypatch.setattr(wall, "_CHECKPOINT",
                        lambda stage, trace, hits: saved.append(hits))
    hits = [_hit(r) for r in ids.values()]
    trace: dict[str, Any] = {"stage_ms": {}}
    out = rr._checkpoint_fts(conn, list(hits), [], [], 50, "raw.fts", trace,
                             query="", track_scope=DEFAULT_SCOPE)
    assert {h["raw_turn_id"] for h in out} == {
        ids["main"], ids["legacy"], ids["main_quar"], ids["main_draft"],
        ids["other_main"], ids["no_line"]}
    trace2: dict[str, Any] = {"stage_ms": {}}
    out_draft = rr._checkpoint_fts(conn, list(hits), [], [], 50, "raw.fts",
                                   trace2, query="", track_scope=DRAFT_SCOPE)
    kept_draft = {h["raw_turn_id"] for h in out_draft}
    assert ids["draft"] in kept_draft and ids["quar"] not in kept_draft
    assert ids["cand"] not in kept_draft


def test_fts_only_composition_respects_scope(env):
    """Mirror of the fts_only branch in handle_pre_search: the same
    _track_filter_hits + _track_final_page pair the handler runs."""
    conn, ids, paths, _, _ = env
    hits = [_hit(ids["quar"], paths["quar"]), _hit(ids["cand"], paths["cand"]),
            _hit(ids["draft"], paths["draft"]),
            _hit(ids["main"], paths["main"]),
            _hit(ids["draft"], paths["draft"]),
            _hit(ids["draft"], paths["draft"])]
    filtered = rr._track_filter_hits(conn, list(hits), DRAFT_SCOPE)
    page = rr._track_final_page(conn, filtered[:3], 3, DRAFT_SCOPE)
    kept = [h["raw_turn_id"] for h in page]
    assert ids["quar"] not in kept and ids["cand"] not in kept
    # top_k=3 -> floor(3/3)=1 draft at most in the final page.
    assert kept.count(ids["draft"]) <= 1
    assert ids["main"] in kept
