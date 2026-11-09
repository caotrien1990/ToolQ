"""Sprint 1B probe (Pha 1, hard gate): state isolation between ingest tracks.

Plan SOT: PLAN-FINAL Q1 (anchor point 8) + Pha 1 probe clause. Two tracks are
two ingest passes over the SAME root, SAME zone, SAME source_path, differing
ONLY by the subzone suffix that Q1 uses to separate tracks:
    track A (main)   -> subzone "code"
    track B (shadow) -> subzone "code+draft"  (any suffix track behaves alike)

The probe interleaves A and B on one sandbox DB / fixture dir and asserts that
state written by one track never appears in, overwrites, retires, or swallows
the other track's state. Every assertion encodes the ISOLATION the plan
requires; a failed assertion is a measured leak (or a missing seam), not a
test bug. Surfaces were derived from the current code, not from the plan:

  S1 zone_index membership      schema.py:101 PK(raw_turn_id, zone);
                                clm_folder_watcher.py:1028-1032, 1805-1809,
                                1848-1852 ON CONFLICT(raw_turn_id, zone)
                                DO UPDATE SET subzone=excluded.subzone
  S2 digest state cell          clm_folder_watcher.py:766-793
                                get_db_file_state(zone, root) -> {path: digest}
                                over ALL live chunks; no subzone anywhere
  S3 source_signature (vision)  schema.py:93 PK(source_path, zone);
                                clm_folder_watcher.py:841-866, 881-906
  S4 text signature cache       clm_lib/watcher_scan.py:16-43 reads/writes the
                                same source_signature table keyed by zone only
  S5 TextRotation cursor        clm_lib/watcher_scan.py:54-63
                                PK(root, zone) in watcher_text_rotation
  S6 removal detection          clm_folder_watcher.py:2495-2506 +
                                soft_delete_source 1704-1727 (path+zone only)
  S7 replace / retire stale     clm_folder_watcher.py:1730-1858 live set keyed
                                writer+path+zone; routes_write.py:169-196
                                _retire_stale_file_chunks scope zone only
  S8 row identity locus         clm_folder_watcher.py:909-927
                                _watch_file_identity(writer, path, digest,
                                idx, zone); routes_write.py:63-... 
                                _ingest_identity_hash(..., zone) -- no subzone;
                                raw_turns.content_hash UNIQUE (schema.py:94)
  S9 watched_folders registry   schema.py:103 PK(path); last_scanned_at
                                updated WHERE path=? (watcher 2544-2547)
  S10 session identity          clm_folder_watcher.py:984, 1766
                                session_id = watch-<md5(path)[:12]>
  S11 module-global counters    clm_folder_watcher.py:72-73 _RUN_T0 /
                                _VISION_FAILURES, 2843 _POLICY_SKIPS
                                (code-read only; no test -- process budget /
                                counters are run-scoped by design, but they are
                                NOT track-scoped either; see probe report)

PASS criteria per plan: every surface either isolates cleanly or is proven
stateless. Any leak, or any stateful surface with no seam to separate tracks,
is a probe FAIL and reopens Q1 before Pha 2.
"""

from __future__ import annotations

import hashlib
import importlib.util
import inspect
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

CONTENT_A = (
    "Alpha main track note. The garden report describes roses, rain, "
    "and the morning watering schedule for the east beds.\n"
)
CONTENT_B = (
    "Beta shadow track note. The harbour report describes tides, fog, "
    "and the evening ferry schedule for the north pier.\n"
)
CONTENT_A2 = (
    "Alpha main track revised. The garden report now describes tulips, "
    "hail, and a changed watering schedule for the west beds.\n"
)


def load_watcher():
    os.environ.setdefault("CLM_VISION_INGEST", "1")
    os.environ.setdefault("CLM_WATCHER_RUN_MAX_SEC", "1800")
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_state_isolation_p1", MODULE_PATH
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
    """One sandbox DB + one fixture folder; tracks differ only by subzone."""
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


def _zone_rows(conn, raw_turn_id: int):
    return conn.execute(
        "SELECT zone, subzone FROM zone_index WHERE raw_turn_id=? ORDER BY subzone",
        (raw_turn_id,),
    ).fetchall()


def _live_rows(conn, source_path: str):
    return conn.execute(
        "SELECT id, user_prompt, session_id FROM raw_turns "
        "WHERE source_path=? AND source_type='file' AND deleted_at IS NULL "
        "ORDER BY id",
        (source_path,),
    ).fetchall()


def _ingest(watcher, conn, path, subzone, content):
    n = watcher.ingest_file(conn, path, ZONE, subzone, "root", content=content)
    conn.commit()
    return n


# ---------------------------------------------------------------- S1 zone_index
def test_s1_zone_index_holds_both_tracks_for_same_row(sandbox):
    """Same path + same content in two tracks: Q1 model = ONE raw_turn with
    TWO zone_index rows (one per track)."""
    watcher, conn, _db, folder = sandbox
    src = _write(folder / "shared.md", CONTENT_A)
    _ingest(watcher, conn, src, TRACK_A, CONTENT_A)
    rows_a = _live_rows(conn, src)
    assert len(rows_a) == 1
    rid = rows_a[0][0]
    assert _zone_rows(conn, rid) == [(ZONE, TRACK_A)]

    _ingest(watcher, conn, src, TRACK_B, CONTENT_A)
    memberships = _zone_rows(conn, rid)
    assert memberships == [(ZONE, TRACK_A), (ZONE, TRACK_B)], (
        "track B overwrote track A's zone_index membership instead of adding "
        f"its own row: {memberships}"
    )


def test_s1b_second_track_ingest_does_not_relabel_first_track(sandbox):
    """Interleave A(content1) then B(content2): A's membership must survive."""
    watcher, conn, _db, folder = sandbox
    src = _write(folder / "relabel.md", CONTENT_A)
    _ingest(watcher, conn, src, TRACK_A, CONTENT_A)
    _ingest(watcher, conn, src, TRACK_B, CONTENT_B)
    served_a = conn.execute(
        "SELECT COUNT(*) FROM raw_turns r JOIN zone_index z "
        "ON z.raw_turn_id=r.id WHERE r.source_path=? AND z.subzone=? "
        "AND r.deleted_at IS NULL",
        (src, TRACK_A),
    ).fetchone()[0]
    assert served_a == 1, "no live row is labelled with track A's subzone anymore"


# ----------------------------------------------------------------- S2 digest cell
def test_s2_digest_state_is_not_shared_between_tracks(sandbox):
    """S2 locus (PLAN.md:36 + S2_DECISION section 4, delta C4): the
    digest-skip lookup lives on the rows themselves, via the zone_index
    line of the track being asked. get_db_file_state keeps its merged
    contract (Huong A); the per-track lookup is get_track_file_state.
    After A ingests v1 and B ingests v2 for the same path, the per-track
    lookup must still answer for each track alone."""
    watcher, conn, _db, folder = sandbox
    src = _write(folder / "digest.md", CONTENT_A)
    _ingest(watcher, conn, src, TRACK_A, CONTENT_A)
    _ingest(watcher, conn, src, TRACK_B, CONTENT_B)
    track_state_fn = getattr(watcher, "get_track_file_state", None)
    assert track_state_fn is not None, (
        "no per-track digest lookup (get_track_file_state) on the watcher: "
        "the S2 locus on the rows via the track's zone_index lines is missing"
    )
    digest_a = hashlib.sha256(CONTENT_A.encode("utf-8")).hexdigest()
    digest_b = hashlib.sha256(CONTENT_B.encode("utf-8")).hexdigest()
    state_a = track_state_fn(conn, zone=ZONE, root=str(folder), subzone=TRACK_A)
    assert state_a.get(src) == digest_a, (
        "track A digest no longer equals track A's content digest; "
        "it was polluted by track B (got %s)" % state_a.get(src)
    )
    state_b = track_state_fn(conn, zone=ZONE, root=str(folder), subzone=TRACK_B)
    assert state_b.get(src) == digest_b, (
        "track B digest does not equal track B's content digest "
        "(got %s)" % state_b.get(src)
    )
    merged = watcher.get_db_file_state(conn, zone=ZONE, root=str(folder))
    assert src in merged, (
        "merged oracle contract broken: get_db_file_state no longer "
        "returns the shared path at all"
    )


def test_s2b_state_apis_have_a_track_seam():
    """S2 locus only (delta C4): the per-track digest lookup must exist on
    clm_folder_watcher and accept a subzone/track selector, while
    get_db_file_state keeps its merged signature with NO track parameter
    (Huong A contract lock).

    The watch_folder check below is a STATIC seam assert on the source of
    watch_folder (inspect.getsource): its evidence value is lower than a
    behavioural test. Real behavioural coverage lives in test_s2 above
    and in the S2 section-6 suite
    (tests/test_commit_tree_s2_section6_p1.py)."""
    watcher = load_watcher()
    track_state_fn = getattr(watcher, "get_track_file_state", None)
    assert track_state_fn is not None, (
        "no per-track digest lookup (get_track_file_state) on the watcher"
    )
    params = inspect.signature(track_state_fn).parameters
    assert any("subzone" in name or "track" in name for name in params), (
        "get_track_file_state has no subzone/track parameter: "
        f"{sorted(params)}"
    )
    merged_params = inspect.signature(watcher.get_db_file_state).parameters
    assert not any(
        "subzone" in name or "track" in name for name in merged_params
    ), (
        "get_db_file_state gained a track parameter, breaking the "
        "Huong A merged-oracle contract"
    )
    source = inspect.getsource(watcher.watch_folder)
    assert "get_track_file_state" in source, (
        "watch_folder never calls the per-track digest lookup: "
        "the S2 seam is not wired into the scan loop"
    )


# ---------------------------------------------------------- S3 source_signature
def test_s3_source_signature_cell_is_not_shared(sandbox):
    """Vision source signatures are keyed (source_path, zone). Recording
    track B's signature must not evict track A's."""
    watcher, conn, _db, folder = sandbox
    src = _write(folder / "vision.png", CONTENT_A)
    watcher.record_source_signature(conn, src, ZONE, 111, 1000.0, "digest-a")
    conn.commit()
    watcher.record_source_signature(conn, src, ZONE, 222, 2000.0, "digest-b")
    conn.commit()
    count = conn.execute(
        "SELECT COUNT(*) FROM source_signature WHERE source_path=?", (src,)
    ).fetchone()[0]
    assert count == 2, (
        f"only {count} signature cell(s) exist for two tracks; the second "
        "track overwrote the first (PK is (source_path, zone), no subzone)"
    )


# ------------------------------------------------------------- S5 TextRotation
def test_s5_text_rotation_cursor_is_not_shared(sandbox):
    """TextRotation persists its snapshot/offset/quarantine under (root, zone).
    A rotation opened for track B must not inherit track A's snapshot."""
    watcher, conn, _db, folder = sandbox
    from clm_lib.watcher_scan import TextRotation

    inv_a = {str(folder / n): (10, 1000.0) for n in ("a1.md", "a2.md", "a3.md")}
    inv_b = {str(folder / n): (20, 2000.0) for n in ("b1.md", "b2.md", "b3.md")}
    rot_a = TextRotation(conn, str(folder), ZONE, inv_a)
    assert set(rot_a.selected) <= set(inv_a)
    rot_b = TextRotation(conn, str(folder), ZONE, inv_b)
    leaked = set(rot_b.selected) & set(inv_a)
    assert not leaked, f"track B rotation inherited track A state: {leaked}"
    assert set(rot_b.selected) <= set(inv_b)


# ------------------------------------------------------------------ S6 removal
def test_s6_removal_in_one_track_keeps_other_track_rows(sandbox):
    """watch_folder removal detection calls soft_delete_source(path, zone).
    Retiring track A's view of a path must not delete track B's rows."""
    watcher, conn, _db, folder = sandbox
    src = _write(folder / "removal.md", CONTENT_A)
    _ingest(watcher, conn, src, TRACK_A, CONTENT_A)
    _ingest(watcher, conn, src, TRACK_B, CONTENT_B)
    assert len(_live_rows(conn, src)) == 2
    watcher.soft_delete_source(conn, src, ZONE, subzone=TRACK_A)
    conn.commit()
    live = _live_rows(conn, src)
    assert len(live) == 1 and live[0][1] == CONTENT_B, (
        "removal scoped to one track deleted BOTH tracks' rows: "
        f"{len(live)} live row(s) remain"
    )


# ------------------------------------------------------------------ S7 replace
def test_s7_replace_in_one_track_keeps_other_track_rows(sandbox):
    """replace_file_atomic in track A must retire only A's stale chunks."""
    watcher, conn, _db, folder = sandbox
    src = _write(folder / "replace.md", CONTENT_A)
    _ingest(watcher, conn, src, TRACK_A, CONTENT_A)
    _ingest(watcher, conn, src, TRACK_B, CONTENT_B)
    assert len(_live_rows(conn, src)) == 2
    watcher.replace_file_atomic(conn, src, ZONE, TRACK_A, "root", CONTENT_A2)
    conn.commit()
    live_prompts = {row[1] for row in _live_rows(conn, src)}
    assert CONTENT_B in live_prompts, (
        "track A's replace retired track B's content; live prompts: "
        f"{sorted(live_prompts)}"
    )
    assert CONTENT_A2 in live_prompts


# ------------------------------------------------------- S9 watched_folders registry
def test_s9_two_tracks_can_register_the_same_root(sandbox):
    """Two tracks over one root need two watched_folders rows (or an
    equivalent registry seam). PK(path) forbids the second row today."""
    _watcher, conn, db_path, folder = sandbox
    root = str(folder)
    try:
        conn.execute(
            "INSERT INTO watched_folders(path, db_path, zone, subzone, "
            "recursive, added_at) VALUES(?,?,?,?,1,'now')",
            (root, str(db_path), ZONE, TRACK_A),
        )
        conn.execute(
            "INSERT INTO watched_folders(path, db_path, zone, subzone, "
            "recursive, added_at) VALUES(?,?,?,?,1,'now')",
            (root, str(db_path), ZONE, TRACK_B),
        )
        conn.commit()
    except sqlite3.IntegrityError as exc:
        pytest.fail(
            "second track cannot even register the same root: "
            f"watched_folders PK is path-only ({exc})"
        )
    count = conn.execute(
        "SELECT COUNT(*) FROM watched_folders WHERE path=?", (root,)
    ).fetchone()[0]
    assert count == 2


# --------------------------------------------------------------- S10 session id
def test_s10_session_identity_differs_between_tracks(sandbox):
    """Rows ingested by two tracks for one path must not share one session
    identity (session is provenance; watch-<md5(path)> merges the tracks)."""
    watcher, conn, _db, folder = sandbox
    src = _write(folder / "session.md", CONTENT_A)
    _ingest(watcher, conn, src, TRACK_A, CONTENT_A)
    _ingest(watcher, conn, src, TRACK_B, CONTENT_B)
    sessions = {row[2] for row in _live_rows(conn, src)}
    assert len(sessions) == 2, (
        f"both tracks write under the same session_id(s): {sessions}"
    )


# ------------------------------------------- end-to-end: watch_folder interleave
def _run_folder(watcher, conn, db_path, folder, subzone):
    watcher._RUN_T0 = time.monotonic()
    row = (str(folder), str(db_path), ZONE, subzone, 1, None, None, None)
    return watcher.watch_folder(conn, row, False, main_db_path=watcher.Path(str(db_path)))


def _served_by_subzone(conn, subzone):
    return {
        row[0]
        for row in conn.execute(
            "SELECT r.user_prompt FROM raw_turns r JOIN zone_index z "
            "ON z.raw_turn_id=r.id WHERE z.subzone=? AND r.deleted_at IS NULL",
            (subzone,),
        )
    }


def test_e2e_shadow_scan_of_unchanged_file_is_not_swallowed(sandbox):
    """Plan Q1 feared case, direction 1: main track ingests a file; a shadow
    scan of the SAME unchanged file must still attach its own membership
    (explicit attach step), not be eaten by the main track's digest-skip."""
    watcher, conn, db_path, folder = sandbox
    src = _write(folder / "e2e_same.md", CONTENT_A)
    stats_a = _run_folder(watcher, conn, db_path, folder, TRACK_A)
    assert stats_a["inserted"] >= 1
    assert _served_by_subzone(conn, TRACK_A) == {CONTENT_A}
    _run_folder(watcher, conn, db_path, folder, TRACK_B)
    assert _served_by_subzone(conn, TRACK_B) == {CONTENT_A}, (
        "shadow track has no membership for the unchanged file: its ingest "
        "was swallowed by the main track's digest state"
    )
    assert _served_by_subzone(conn, TRACK_A) == {CONTENT_A}


def test_e2e_shadow_scan_of_changed_file_keeps_main_track_content(sandbox):
    """Direction 2: shadow track scans a CHANGED file; the main track must
    keep serving its own (older) content afterwards."""
    watcher, conn, db_path, folder = sandbox
    src = _write(folder / "e2e_changed.md", CONTENT_A)
    _run_folder(watcher, conn, db_path, folder, TRACK_A)
    assert _served_by_subzone(conn, TRACK_A) == {CONTENT_A}
    _write(Path(src), CONTENT_B)
    _run_folder(watcher, conn, db_path, folder, TRACK_B)
    assert _served_by_subzone(conn, TRACK_B) == {CONTENT_B}
    assert _served_by_subzone(conn, TRACK_A) == {CONTENT_A}, (
        "main track's content was retired/overwritten by the shadow scan; "
        f"main now serves: {_served_by_subzone(conn, TRACK_A)}"
    )


# ------------------------------------------------------- clean / stateless checks
def test_clean_pure_content_functions_are_stateless(watcher):
    """_content_digest / chunk_text are pure: interleaving tracks cannot
    change their results (a genuinely track-free surface)."""
    d_a1 = watcher._content_digest(CONTENT_A)
    chunks_b = watcher.chunk_text(CONTENT_B)
    d_a2 = watcher._content_digest(CONTENT_A)
    assert d_a1 == d_a2 == hashlib.sha256(CONTENT_A.encode("utf-8")).hexdigest()
    assert chunks_b and chunks_b[0][0] == CONTENT_B


def test_clean_distinct_paths_do_not_interfere(sandbox):
    """Sanity: isolation DOES hold when tracks use different source paths --
    the leaks above are specifically about the shared-path track design."""
    watcher, conn, _db, folder = sandbox
    src_a = _write(folder / "only_a.md", CONTENT_A)
    src_b = _write(folder / "only_b.md", CONTENT_B)
    _ingest(watcher, conn, src_a, TRACK_A, CONTENT_A)
    _ingest(watcher, conn, src_b, TRACK_B, CONTENT_B)
    assert [r[1] for r in _live_rows(conn, src_a)] == [CONTENT_A]
    assert [r[1] for r in _live_rows(conn, src_b)] == [CONTENT_B]
