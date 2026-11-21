"""P1FIX Sprint 2 (SC-3): quarantine tombstones are terminal at the re-distill boundary.

Plan: STAGE2_PLAN.md section "Sprint 2". The reuse choke point
(_reuse_existing_point / _reuse_existing_chunk in bin/clm_librarian_distill.py)
must refuse to un-delete a row tombstoned by actor quarantine_p1fix, raise the
typed QuarantinedReuseBlocked, and the per-point loop must count the block,
retain the facts, record them DEFERRED after the savepoint settles, and
continue to the next point.

Fixture: scratch SQLite DBs only (tmp_path). The schema is the minimal subset
the exercised paths touch; distilled_points deliberately has NO qwen columns,
so has_qwen_gate_columns() returns False and the simpler non-qwen INSERT
branch runs. The 10 tests are the plan-named set. Real-test line: the revive
test drives the REAL revive_derived + the REAL _distill_turns (no stubbed
caller); fault injection is confined to the two tests that name it, and each
injection is documented at the test.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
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
    return _load("clm_librarian_distill_s02_test", BIN / "clm_librarian_distill.py")


@pytest.fixture(scope="module")
def watcher():
    return _load("clm_folder_watcher_s02_test", BIN / "clm_folder_watcher.py")


# ------------------------------------------------------------------ fixtures

TOMBSTONE_AT = "2026-11-18T00:00:00+00:00"
QT_ACTOR = "quarantine_p1fix"
QT_REASON = "p1fix_nul_quarantine"


def prose(n):
    """Distinct 40-80 char single-spaced prose lines (one point per line)."""
    return f"The working group reviewed item {n} of the rollout checklist today."


def make_db(path, with_filter_events=True):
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
        """
    )
    if with_filter_events:
        conn.execute(
            """
            CREATE TABLE filter_events (
                event_id TEXT PRIMARY KEY, action TEXT, actor TEXT,
                reason TEXT, query TEXT, match_json TEXT, affected_json TEXT,
                affected_count INTEGER, created_at TEXT
            )
            """
        )
    conn.commit()
    return conn


_POINT_DEFAULTS = dict(
    subject="general",
    subtopic="general",
    point_type="fact",
    confidence=0.8,
    evidence_snippet="evidence",
    verify_status="ok",
    rag_indexed=1,
    created_at="2026-11-18T00:00:00+00:00",
    observation_count=1,
    session_ids="[]",
    last_seen="2026-11-18T00:00:00+00:00",
    tags="[]",
    mood=None,
    priority=None,
    deleted_at=None,
    deleted_by=None,
    deleted_reason=None,
)


def insert_point_row(conn, row_id, turn_id, text, **over):
    cols = dict(_POINT_DEFAULTS)
    cols.update(over)
    cols["id"] = row_id
    cols["raw_turn_id"] = turn_id
    cols["point"] = text
    names = ", ".join(cols)
    qs = ", ".join("?" for _ in cols)
    conn.execute(
        f"INSERT INTO distilled_points({names}) VALUES({qs})", tuple(cols.values())
    )
    return row_id


_CHUNK_DEFAULTS = dict(
    writer="claude",
    session_id="s1",
    project="p1",
    subject="general",
    subtopic="general",
    tags_json="[]",
    aliases_json="[]",
    source_path="/tmp/x.jsonl",
    source_line_start=1,
    source_line_end=1,
    token_estimate=10,
    created_at="2026-11-18T00:00:00+00:00",
    deleted_at=None,
    deleted_by=None,
    deleted_reason=None,
)


def insert_chunk_row(conn, row_id, point_id, turn_id, text, **over):
    cols = dict(_CHUNK_DEFAULTS)
    cols.update(over)
    cols["id"] = row_id
    cols["point_id"] = point_id
    cols["raw_turn_id"] = turn_id
    cols["chunk_text"] = text
    names = ", ".join(cols)
    qs = ", ".join("?" for _ in cols)
    conn.execute(f"INSERT INTO rag_chunks({names}) VALUES({qs})", tuple(cols.values()))
    return row_id


def insert_fts_row(conn, chunk_id, text):
    conn.execute(
        "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags)"
        " VALUES(?,?,?,?,?)",
        (chunk_id, text, "general", "general", ""),
    )


def insert_turn_row(conn, turn_id):
    conn.execute(
        "INSERT INTO raw_turns(id, writer, session_id, project, source_path,"
        " source_line_start, source_line_end, assistant_timestamp, user_prompt,"
        " assistant_response, source_type, status)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            turn_id,
            "claude",
            "s1",
            "p1",
            "/tmp/turn.jsonl",
            1,
            1,
            "2026-11-18T00:00:00+00:00",
            "What is the plan for the rollout?",
            "body",
            "",
            "captured",
        ),
    )


def row_bytes(conn, table, row_id):
    return conn.execute(f"SELECT * FROM {table} WHERE id=?", (row_id,)).fetchone()


def make_turn(dist, turn_id, body, source_path="/tmp/turn.jsonl"):
    return dist.RawTurn(
        id=turn_id,
        writer="claude",
        session_id="s1",
        project="p1",
        source_path=source_path,
        source_line_start=1,
        source_line_end=1,
        assistant_timestamp="2026-11-18T00:00:00+00:00",
        user_prompt="What is the plan for the rollout?",
        assistant_response=body,
        source_type="",
    )


def make_point(dist, text):
    # Point fields (dataclass): subject, subtopic, point, confidence,
    # evidence_snippet, tags, token_estimate. No point_type field.
    return dist.Point(
        subject="general",
        subtopic="general",
        point=text,
        confidence=0.8,
        evidence_snippet="evidence",
        tags=[],
        token_estimate=10,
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


def make_args(max_points=10):
    return argparse.Namespace(dry_run=False, max_points_per_turn=max_points)


# --------------------------------------------------------------------- tests


def test_reuse_refuses_quarantine_tombstone(tmp_path, dist, capsys):
    conn = make_db(tmp_path / "t.db")
    insert_turn_row(conn, 1)
    text = prose(1)
    pid = insert_point_row(
        conn,
        101,
        1,
        text,
        deleted_at=TOMBSTONE_AT,
        deleted_by=QT_ACTOR,
        deleted_reason=QT_REASON,
    )
    conn.commit()
    before = row_bytes(conn, "distilled_points", pid)
    turn = make_turn(dist, 1, text)
    point = make_point(dist, text)
    with pytest.raises(dist.QuarantinedReuseBlocked) as ei:
        dist._reuse_existing_point(conn, turn, point)
    assert ei.value.kind == "point"
    assert ei.value.row_id == pid
    assert ei.value.actor == QT_ACTOR
    assert ei.value.reason == QT_REASON
    assert row_bytes(conn, "distilled_points", pid) == before
    # The real insert_point path raises identically (no catch at :930/:1071).
    with pytest.raises(dist.QuarantinedReuseBlocked) as ei2:
        dist.insert_point(conn, turn, point)
    assert ei2.value.kind == "point"
    assert ei2.value.row_id == pid
    assert row_bytes(conn, "distilled_points", pid) == before
    # Exact-reason tombstone logs nothing.
    assert "quarantine_reuse_anomaly" not in capsys.readouterr().err
    # Reason mismatch: loud anomaly on stderr, STILL refused.
    conn.execute(
        "UPDATE distilled_points SET deleted_reason='typo_reason' WHERE id=?", (pid,)
    )
    conn.commit()
    with pytest.raises(dist.QuarantinedReuseBlocked) as ei3:
        dist._reuse_existing_point(conn, turn, point)
    assert ei3.value.reason == "typo_reason"
    assert "quarantine_reuse_anomaly" in capsys.readouterr().err
    after = row_bytes(conn, "distilled_points", pid)
    assert after == before[:19] + ("typo_reason",)
    conn.close()


def test_reuse_refuses_quarantine_chunk(tmp_path, dist):
    conn = make_db(tmp_path / "t.db")
    insert_turn_row(conn, 1)
    text = prose(2)
    pid = insert_point_row(conn, 201, 1, text)  # live point row
    cid = insert_chunk_row(
        conn,
        301,
        pid,
        1,
        "chunk body",
        deleted_at=TOMBSTONE_AT,
        deleted_by=QT_ACTOR,
        deleted_reason=QT_REASON,
    )
    conn.commit()
    before = row_bytes(conn, "rag_chunks", cid)
    with pytest.raises(dist.QuarantinedReuseBlocked) as ei:
        dist._reuse_existing_chunk(conn, pid, "chunk body")
    assert ei.value.kind == "chunk"
    assert ei.value.row_id == cid
    assert ei.value.actor == QT_ACTOR
    assert ei.value.reason == QT_REASON
    assert row_bytes(conn, "rag_chunks", cid) == before
    # BEFORE-BEGIN placement: no transaction is left open by the refusal.
    assert not conn.in_transaction
    # The real index_chunk path raises identically (point live + indexable).
    turn = make_turn(dist, 1, text)
    point = make_point(dist, text)
    with pytest.raises(dist.QuarantinedReuseBlocked):
        dist.index_chunk(conn, turn, pid, point)
    assert row_bytes(conn, "rag_chunks", cid) == before
    conn.close()


def test_reuse_preserves_folder_watcher_semantics(tmp_path, dist):
    conn = make_db(tmp_path / "t.db")
    insert_turn_row(conn, 1)
    # Watcher-tombstoned point: revived + F1 metadata refreshed.
    wtext = prose(3)
    wpid = insert_point_row(
        conn,
        401,
        1,
        wtext,
        deleted_at=TOMBSTONE_AT,
        deleted_by="folder_watcher",
        deleted_reason="source_file_removed",
        confidence=0.1,
        tags='["stale"]',
        evidence_snippet="stale evidence",
        subject="stale subject",
    )
    conn.commit()
    turn = make_turn(dist, 1, wtext)
    point = make_point(dist, wtext)  # confidence 0.8, tags [], subject general
    assert dist._reuse_existing_point(conn, turn, point) == wpid
    after = row_bytes(conn, "distilled_points", wpid)
    assert after[17] is None and after[18] is None and after[19] is None
    assert after[6] == pytest.approx(0.8)  # confidence refreshed (F1)
    assert after[14] == "[]"  # tags refreshed (F1)
    assert after[7] == "evidence"  # evidence refreshed (F1)
    assert after[2] == "general"  # subject refreshed (F1)
    # Watcher-tombstoned chunk: revived + FTS mirror restored + rag_indexed=1.
    ctext = prose(4)
    cpid = insert_point_row(conn, 402, 1, ctext, rag_indexed=0)
    ccid = insert_chunk_row(
        conn,
        501,
        cpid,
        1,
        "old chunk body",
        deleted_at=TOMBSTONE_AT,
        deleted_by="folder_watcher",
        deleted_reason="source_file_removed",
    )
    conn.commit()
    assert dist._reuse_existing_chunk(conn, cpid, "new chunk body") is True
    crow = row_bytes(conn, "rag_chunks", ccid)
    assert crow[16] is None and crow[17] is None and crow[18] is None
    assert crow[8] == "new chunk body"  # chunk_text refreshed
    fts = conn.execute(
        "SELECT COUNT(*) FROM rag_chunks_fts WHERE rowid=?", (ccid,)
    ).fetchone()[0]
    assert fts == 1
    assert (
        conn.execute(
            "SELECT rag_indexed FROM distilled_points WHERE id=?", (cpid,)
        ).fetchone()[0]
        == 1
    )
    # Live point row: returned byte-identically (zero writes).
    ltext = prose(5)
    lpid = insert_point_row(conn, 403, 1, ltext)
    conn.commit()
    live_before = row_bytes(conn, "distilled_points", lpid)
    assert dist._reuse_existing_point(conn, turn, make_point(dist, ltext)) == lpid
    assert row_bytes(conn, "distilled_points", lpid) == live_before
    conn.close()


def test_reuse_integrity_error_path_blocked(tmp_path, dist, monkeypatch):
    """Race simulation ONLY: the first _reuse_existing_point call is forced to
    return None (as if the tombstone row were not visible yet), so insert_point
    attempts the INSERT, hits the UNIQUE index, and the recovery call hits the
    real guard. The guard, the INSERT, and the recovery call are real; only the
    first lookup's result is simulated."""
    conn = make_db(tmp_path / "t.db")
    insert_turn_row(conn, 1)
    text = prose(6)
    pid = insert_point_row(
        conn,
        601,
        1,
        text,
        deleted_at=TOMBSTONE_AT,
        deleted_by=QT_ACTOR,
        deleted_reason=QT_REASON,
    )
    conn.commit()
    before = row_bytes(conn, "distilled_points", pid)
    real_reuse = dist._reuse_existing_point
    calls = {"n": 0}

    def counting_reuse(c, t, p):
        calls["n"] += 1
        if calls["n"] == 1:
            return None  # simulated race: tombstone not yet visible
        return real_reuse(c, t, p)

    monkeypatch.setattr(dist, "_reuse_existing_point", counting_reuse)
    turn = make_turn(dist, 1, text)
    with pytest.raises(dist.QuarantinedReuseBlocked) as ei:
        dist.insert_point(conn, turn, make_point(dist, text))
    assert ei.value.kind == "point" and ei.value.row_id == pid
    # Exactly 2 lookups: the forced miss + the recovery call. No INSERT loop.
    assert calls["n"] == 2
    conn.rollback()
    assert row_bytes(conn, "distilled_points", pid) == before
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE id=?", (pid,)
        ).fetchone()[0]
        == 1
    )
    conn.close()


def test_revive_safety_end_to_end(tmp_path, dist, watcher):
    """Benchmark: ~30-row fixture, REAL revive_derived + REAL _distill_turns
    with include_distilled semantics (already-distilled turns passed directly
    to _distill_turns, the strongest re-distill). Quarantine rows stay
    byte-identical; folder_watcher rows revive; live rows stay single; the
    orphan turn gets fresh points. Elapsed < 60s."""
    conn = make_db(tmp_path / "t.db")
    t0 = time.monotonic()
    # Turns 1-2: quarantine-only (3 points each). Turn 3: 3 watcher points.
    # Turn 4: 3 live points. Turn 5: orphan (fresh lines, no rows).
    qt_texts = {1: [prose(11), prose(12), prose(13)], 2: [prose(14), prose(15), prose(16)]}
    w_texts = [prose(21), prose(22), prose(23)]
    live_texts = [prose(31), prose(32), prose(33)]
    fresh_texts = [prose(41), prose(42)]
    qt_point_ids = []
    qt_chunk_ids = []
    pid_seq = 1000
    cid_seq = 2000
    for turn_id in (1, 2, 3, 4, 5):
        insert_turn_row(conn, turn_id)
    for turn_id, texts in qt_texts.items():
        for text in texts:
            pid_seq += 1
            cid_seq += 1
            insert_point_row(
                conn,
                pid_seq,
                turn_id,
                text,
                deleted_at=TOMBSTONE_AT,
                deleted_by=QT_ACTOR,
                deleted_reason=QT_REASON,
            )
            insert_chunk_row(
                conn,
                cid_seq,
                pid_seq,
                turn_id,
                "quarantine chunk body",
                deleted_at=TOMBSTONE_AT,
                deleted_by=QT_ACTOR,
                deleted_reason=QT_REASON,
            )
            qt_point_ids.append(pid_seq)
            qt_chunk_ids.append(cid_seq)
    w_point_ids = []
    w_chunk_ids = []
    for text in w_texts:
        pid_seq += 1
        cid_seq += 1
        insert_point_row(
            conn,
            pid_seq,
            3,
            text,
            deleted_at=TOMBSTONE_AT,
            deleted_by="folder_watcher",
            deleted_reason="source_file_removed",
        )
        insert_chunk_row(
            conn,
            cid_seq,
            pid_seq,
            3,
            "watcher chunk body",
            deleted_at=TOMBSTONE_AT,
            deleted_by="folder_watcher",
            deleted_reason="source_file_removed",
        )
        w_point_ids.append(pid_seq)
        w_chunk_ids.append(cid_seq)
    live_point_ids = []
    live_chunk_ids = []
    for text in live_texts:
        pid_seq += 1
        cid_seq += 1
        insert_point_row(conn, pid_seq, 4, text)
        insert_chunk_row(conn, cid_seq, pid_seq, 4, "live chunk body")
        insert_fts_row(conn, cid_seq, "live chunk body")
        live_point_ids.append(pid_seq)
        live_chunk_ids.append(cid_seq)
    conn.commit()
    qt_point_before = {pid: row_bytes(conn, "distilled_points", pid) for pid in qt_point_ids}
    qt_chunk_before = {cid: row_bytes(conn, "rag_chunks", cid) for cid in qt_chunk_ids}

    # Step 1: the real revive path, per turn.
    for turn_id in (1, 2, 3, 4, 5):
        watcher.revive_derived(conn, turn_id)
    conn.commit()
    # Watcher rows revived; quarantine rows untouched by revive.
    for pid in w_point_ids:
        assert row_bytes(conn, "distilled_points", pid)[17] is None
    for cid in w_chunk_ids:
        assert row_bytes(conn, "rag_chunks", cid)[16] is None
        assert (
            conn.execute(
                "SELECT COUNT(*) FROM rag_chunks_fts WHERE rowid=?", (cid,)
            ).fetchone()[0]
            == 1
        )
    for pid in qt_point_ids:
        assert row_bytes(conn, "distilled_points", pid) == qt_point_before[pid]
    for cid in qt_chunk_ids:
        assert row_bytes(conn, "rag_chunks", cid) == qt_chunk_before[cid]

    # Step 2: the real re-distill of every turn.
    turns = [
        make_turn(dist, 1, "\n".join(qt_texts[1])),
        make_turn(dist, 2, "\n".join(qt_texts[2])),
        make_turn(dist, 3, "\n".join(w_texts)),
        make_turn(dist, 4, "\n".join(live_texts)),
        make_turn(dist, 5, "\n".join(fresh_texts)),
    ]
    stats = make_stats()
    dist._distill_turns(conn, make_args(10), turns, stats)

    # Quarantine rows byte-identical after the full re-distill; no FTS revival.
    for pid in qt_point_ids:
        assert row_bytes(conn, "distilled_points", pid) == qt_point_before[pid]
    for cid in qt_chunk_ids:
        assert row_bytes(conn, "rag_chunks", cid) == qt_chunk_before[cid]
        assert (
            conn.execute(
                "SELECT COUNT(*) FROM rag_chunks_fts WHERE rowid=?", (cid,)
            ).fetchone()[0]
            == 0
        )
    # Live + watcher rows: single, live, indexed.
    for text in live_texts + w_texts:
        assert (
            conn.execute(
                "SELECT COUNT(*) FROM distilled_points WHERE point=?", (text,)
            ).fetchone()[0]
            == 1
        )
    # Orphan turn got fresh points.
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE raw_turn_id=5"
        ).fetchone()[0]
        == 2
    )
    # Counters + records.
    assert stats["quarantine_blocked"] == 6
    assert stats["turns_quarantine_blocked"] == 2
    assert stats["skipped"] == 2
    assert stats["points_created"] == 8
    # Fresh points are born verify_status='suspect' (insert_point default),
    # which point_is_indexable holds from indexing: they count as deferred,
    # not indexed. Pre-existing hold semantics, untouched by S2.
    assert stats["chunks_indexed"] == 6
    assert stats["points_deferred"] == 2
    assert stats["points_rejected"] == 0
    recs = conn.execute(
        "SELECT event_id FROM filter_events WHERE action='quarantine_reuse_blocked'"
    ).fetchall()
    assert len(recs) == 6
    assert len({r[0] for r in recs}) == 6
    # Per-turn statuses.
    statuses = {
        r[0]: r[1]
        for r in conn.execute("SELECT id, status FROM raw_turns").fetchall()
    }
    assert statuses[1] == "skipped"
    assert statuses[2] == "skipped"
    assert statuses[3] == "distilled"
    assert statuses[4] == "distilled"
    assert statuses[5] == "distilled"
    assert time.monotonic() - t0 < 60
    conn.close()


def test_blocked_only_turn_skipped(tmp_path, dist, monkeypatch):
    conn = make_db(tmp_path / "t.db")
    # Turn A: all-blocked (2 quarantine points).
    a_texts = [prose(51), prose(52)]
    for i, text in enumerate(a_texts):
        insert_point_row(
            conn,
            1101 + i,
            1,
            text,
            deleted_at=TOMBSTONE_AT,
            deleted_by=QT_ACTOR,
            deleted_reason=QT_REASON,
        )
    # Turn B: mixed — 1 permanent_skip point + 1 blocked point.
    # S3 (C7) closed the real NUL-candidate path: no extraction yields a
    # NUL-bearing point anymore, so the disposition logic (blocked arm +
    # permanent_skip block) is exercised with a stubbed distill_turn for
    # turn 2 ONLY (same honesty standard as the order stub in test 9:
    # the loop, guard, recording, and disposition paths are real).
    b_blocked = prose(53)
    insert_point_row(
        conn,
        1103,
        2,
        b_blocked,
        deleted_at=TOMBSTONE_AT,
        deleted_by=QT_ACTOR,
        deleted_reason=QT_REASON,
    )
    insert_turn_row(conn, 1)
    insert_turn_row(conn, 2)
    conn.commit()
    nul_line = (
        "A corrupted draft line carrying a hidden control byte \x00 inside prose text."
    )
    real_distill_turn = dist.distill_turn

    def fake_distill_turn(turn, max_points):
        if turn.id == 2:
            return [make_point(dist, b_blocked), make_point(dist, nul_line)]
        return real_distill_turn(turn, max_points)

    monkeypatch.setattr(dist, "distill_turn", fake_distill_turn)
    turns = [
        make_turn(dist, 1, "\n".join(a_texts)),
        make_turn(dist, 2, "\n".join([nul_line, b_blocked])),
    ]
    stats = make_stats()
    dist._distill_turns(conn, make_args(10), turns, stats)
    # Both turns 'skipped' via the blocked-only arm — never 'unindexable'.
    statuses = {
        r[0]: r[1]
        for r in conn.execute("SELECT id, status FROM raw_turns").fetchall()
    }
    assert statuses[1] == "skipped"
    assert statuses[2] == "skipped"
    assert stats["skipped"] == 2
    assert stats["turns_quarantine_blocked"] == 2
    assert stats["points_unindexable"] == 1
    assert stats["turns_unindexable"] == 1
    assert stats["points_created"] == 0
    assert stats["quarantine_blocked"] == 3
    total = conn.execute("SELECT COUNT(*) FROM filter_events").fetchone()[0]
    qt = conn.execute(
        "SELECT COUNT(*) FROM filter_events WHERE action='quarantine_reuse_blocked'"
    ).fetchone()[0]
    assert qt == 3
    assert total == 4  # 3 quarantine records + 1 unindexable record
    conn.close()


def test_quarantine_blocked_record_distinct(tmp_path, dist):
    conn = make_db(tmp_path / "t.db")
    texts = [prose(61), prose(62)]
    for i, text in enumerate(texts):
        insert_point_row(
            conn,
            1201 + i,
            1,
            text,
            deleted_at=TOMBSTONE_AT,
            deleted_by=QT_ACTOR,
            deleted_reason=QT_REASON,
        )
    insert_turn_row(conn, 1)
    conn.commit()
    stats = make_stats()
    dist._distill_turns(
        conn, make_args(10), [make_turn(dist, 1, "\n".join(texts))], stats
    )
    rows = conn.execute(
        "SELECT event_id, action, actor, reason, query, match_json,"
        " affected_json, affected_count FROM filter_events"
    ).fetchall()
    assert len(rows) == 2
    by_id = {}
    for row in rows:
        by_id[json.loads(row[5])["point_or_chunk_id"]] = row
    assert set(by_id) == {1201, 1202}
    for pid in (1201, 1202):
        event_id, action, actor, reason, query, match_json, affected_json, affected_count = by_id[pid]
        expected = "quarantine_reuse_blocked-" + hashlib.sha256(
            f"quarantine_blocked:1:point:{pid}".encode("utf-8")
        ).hexdigest()[:32]
        assert event_id == expected
        assert action == "quarantine_reuse_blocked"
        assert actor == "distill"
        assert reason == "p1fix_nul_quarantine"
        assert query == "/tmp/turn.jsonl"
        assert json.loads(match_json) == {
            "raw_turn_id": 1,
            "path": "/tmp/turn.jsonl",
            "kind": "point",
            "point_or_chunk_id": pid,
            "reason": "p1fix_nul_quarantine",
        }
        assert json.loads(affected_json) == [pid]
        assert affected_count == 1
    conn.close()


def test_catch_arm_continues_next_point(tmp_path, dist):
    conn = make_db(tmp_path / "t.db")
    blocked_texts = [prose(71), prose(72)]
    fresh_text = prose(73)
    for i, text in enumerate(blocked_texts):
        insert_point_row(
            conn,
            1301 + i,
            1,
            text,
            deleted_at=TOMBSTONE_AT,
            deleted_by=QT_ACTOR,
            deleted_reason=QT_REASON,
        )
    insert_turn_row(conn, 1)
    conn.commit()
    body = "\n".join([blocked_texts[0], fresh_text, blocked_texts[1]])
    stats = make_stats()
    dist._distill_turns(conn, make_args(10), [make_turn(dist, 1, body)], stats)
    # Order-independent outcome: the fresh point is created, both blocks
    # counted + recorded, the run completes, the turn is 'distilled'.
    assert stats["points_created"] == 1
    assert stats["quarantine_blocked"] == 2
    assert stats["skipped"] == 0
    assert (
        conn.execute("SELECT status FROM raw_turns WHERE id=1").fetchone()[0]
        == "distilled"
    )
    fresh = conn.execute(
        "SELECT id, deleted_at FROM distilled_points WHERE point=?", (fresh_text,)
    ).fetchone()
    assert fresh is not None and fresh[1] is None
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM filter_events"
            " WHERE action='quarantine_reuse_blocked'"
        ).fetchone()[0]
        == 2
    )
    conn.close()


def test_deferred_records_survive_savepoint_rollback(tmp_path, dist, monkeypatch):
    """Fault injection ONLY in this test: insert_point is wrapped to force a
    transient failure (return None) for one chosen point, AFTER a real block
    has occurred. distill_turn is stubbed ONLY to fix point order (blocked
    first, transient second) — the savepoint, rollback, deferred recording,
    and commit paths are real."""
    conn = make_db(tmp_path / "t.db")
    blocked_text = prose(81)
    transient_text = prose(82)
    pid = insert_point_row(
        conn,
        1401,
        1,
        blocked_text,
        deleted_at=TOMBSTONE_AT,
        deleted_by=QT_ACTOR,
        deleted_reason=QT_REASON,
    )
    insert_turn_row(conn, 1)
    conn.commit()
    before = row_bytes(conn, "distilled_points", pid)
    real_insert = dist.insert_point

    def fake_distill_turn(turn, max_points):
        return [make_point(dist, blocked_text), make_point(dist, transient_text)]

    def transient_insert(c, t, p):
        if p.point == transient_text:
            return None
        return real_insert(c, t, p)

    monkeypatch.setattr(dist, "distill_turn", fake_distill_turn)
    monkeypatch.setattr(dist, "insert_point", transient_insert)
    stats = make_stats()
    dist._distill_turns(conn, make_args(10), [make_turn(dist, 1, "unused")], stats)
    # Transient path: turn stays 'captured', retryable; the deferred record
    # SURVIVED the ROLLBACK TO (it was written after the settle).
    assert (
        conn.execute("SELECT status FROM raw_turns WHERE id=1").fetchone()[0]
        == "captured"
    )
    assert stats["retryable_turns"] == 1
    assert stats["quarantine_blocked"] == 1
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM filter_events"
            " WHERE action='quarantine_reuse_blocked'"
        ).fetchone()[0]
        == 1
    )
    assert row_bytes(conn, "distilled_points", pid) == before
    conn.close()

    # Generic-exception boundary (DEC-C1): the record is NOT written, the
    # outer rollback erases everything, and the GUARD still held.
    conn2 = make_db(tmp_path / "t2.db")
    pid2 = insert_point_row(
        conn2,
        1402,
        1,
        blocked_text,
        deleted_at=TOMBSTONE_AT,
        deleted_by=QT_ACTOR,
        deleted_reason=QT_REASON,
    )
    insert_turn_row(conn2, 1)
    conn2.commit()
    before2 = row_bytes(conn2, "distilled_points", pid2)
    boom_text = prose(83)

    def fake_distill_turn2(turn, max_points):
        return [make_point(dist, blocked_text), make_point(dist, boom_text)]

    def boom_insert(c, t, p):
        if p.point == boom_text:
            raise RuntimeError("boom")
        return real_insert(c, t, p)

    monkeypatch.setattr(dist, "distill_turn", fake_distill_turn2)
    monkeypatch.setattr(dist, "insert_point", boom_insert)
    with pytest.raises(RuntimeError, match="boom"):
        dist._distill_turns(
            conn2, make_args(10), [make_turn(dist, 1, "unused")], make_stats()
        )
    conn2.rollback()  # simulates _close_failed_run's outer-transaction rollback
    assert conn2.execute("SELECT COUNT(*) FROM filter_events").fetchone()[0] == 0
    assert row_bytes(conn2, "distilled_points", pid2) == before2
    conn2.close()


def test_blocked_recorder_failure_never_raises(tmp_path, dist):
    """Scratch DB WITHOUT filter_events: the recorder's INSERT raises
    OperationalError, swallowed by the sibling NEVER-RAISE pattern. The run
    completes, stats are counted, the turn is 'skipped'."""
    conn = make_db(tmp_path / "t.db", with_filter_events=False)
    text = prose(91)
    insert_point_row(
        conn,
        1501,
        1,
        text,
        deleted_at=TOMBSTONE_AT,
        deleted_by=QT_ACTOR,
        deleted_reason=QT_REASON,
    )
    insert_turn_row(conn, 1)
    conn.commit()
    stats = make_stats()
    dist._distill_turns(conn, make_args(10), [make_turn(dist, 1, text)], stats)
    assert stats["quarantine_blocked"] == 1
    assert (
        conn.execute("SELECT status FROM raw_turns WHERE id=1").fetchone()[0]
        == "skipped"
    )
    conn.close()
