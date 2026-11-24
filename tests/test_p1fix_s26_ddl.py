"""S26: DDL CHECK backstop + shape-gated rebuild + insert_point discrimination.

Plan: S26_PLAN_OPE_20261124.md (STAGE2_PLAN.md Sprint 26 excerpt, muse1).
Tests NEVER touch the live DB: tmp_path / in-memory + the captured live-schema
fixture (tests/fixtures/s26_live_schema.sql, pre-migration shape). The 11 tests
below are exactly the plan's test list. DEC-D13/D15/E12/F8, E1 coupling.
FK gate amendment (Anh-approved 24/11, decision A exempt): "no NEW violations";
620 pre-existing tombstoned orphan chunks are exempt (test #10 covers both).
"""
import re
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT, ROOT / "bin", ROOT / "qsleep" / "bin"):
    sys.path.insert(0, str(_p))

from clm_lib.schema import (  # noqa: E402
    ensure_schema, migrate_text_integrity_checks, DDL_CHECK_COLUMNS,
    s26_check_clauses, s26_check_columns, validate_row_text_integrity,
    RAW_TURNS_GRANDFATHER_IDS, S26_TABLES, _S26_LIVE_DDL, _s26_insert_checks,
    _s26_census, _S26_EXPECTED_CENSUS, TABLE_SQL, SCHEMA_VERSION,
)

FIXTURE = ROOT / "tests" / "fixtures" / "s26_live_schema.sql"
NOW = datetime.now(timezone.utc).isoformat()
NUL = "\x00"
IDS_35 = list(range(1699254, 1699287)) + [1692476, 1692639]
IDS_24 = list(range(1564415, 1564439))


def _norm(sql):
    s = " ".join((sql or "").split())
    # SQLite ALTER TABLE RENAME re-quotes the table-name token
    # (CREATE TABLE "distilled_points"); normalize that cosmetic artifact so
    # the migrated DDL compares equal to the reconciled declaration.
    return re.sub(r'^CREATE TABLE "([^"]+)"', r"CREATE TABLE \1", s)


def _mk_turn(conn, tid, prompt="p", response="r", writer="codex", deleted=None):
    conn.execute(
        "INSERT INTO raw_turns(id,writer,session_id,project,source_path,source_line_start,"
        "source_line_end,turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,"
        "content_hash,created_at,deleted_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (tid, writer, "s", "proj", "/x", 0, 0, 0, prompt, response, "sha", "sha",
         "chash_%d" % tid, NOW, deleted))


def _mk_point(conn, pid, tid, point="pt", subject="subj", confidence=0.7,
              deleted=None, snippet="ev", subtopic="sub"):
    conn.execute(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,subtopic,point,confidence,"
        "evidence_snippet,verify_status,created_at,deleted_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
        (pid, tid, subject, subtopic, point, confidence, snippet, "pending", NOW, deleted))


def _mk_chunk(conn, cid, pid, tid, text="txt", subject="subj", deleted=None, subtopic="sub"):
    conn.execute(
        "INSERT INTO rag_chunks(id,point_id,raw_turn_id,writer,session_id,project,subject,"
        "subtopic,chunk_text,tags_json,source_path,source_line_start,source_line_end,"
        "token_estimate,created_at,deleted_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (cid, pid, tid, "codex", "s", "proj", subject, subtopic, text, "[]", "/x",
         0, 0, 1, NOW, deleted))


def _seed_census(conn):
    """Seed a FK-clean DB matching the accepted live census 0/0/109."""
    for tid in RAW_TURNS_GRANDFATHER_IDS:
        _mk_turn(conn, tid, prompt="legacy" + NUL + "turn")
    for i in range(5):
        _mk_turn(conn, 900001 + i)
        _mk_point(conn, 900010 + i, 900001 + i)
        _mk_chunk(conn, 900020 + i, 900010 + i, 900001 + i)
        conn.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) VALUES(?,?,?,?,?)",
                     (900020 + i, "txt", "subj", "sub", "[]"))
    conn.execute("INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at)"
                 " VALUES(900020,900010,x'00',1,'m',?)", (NOW,))
    conn.execute("INSERT OR REPLACE INTO semantic_snapshot_epoch(id,identity,revision) VALUES(1,'s26test',100)")


def _build_live_db(path):
    conn = sqlite3.connect(str(path), isolation_level=None)
    conn.executescript(FIXTURE.read_text(encoding="utf-8"))
    _seed_census(conn)
    return conn


@pytest.fixture
def constrained(tmp_path):
    conn = sqlite3.connect(str(tmp_path / "c.db"))
    ensure_schema(conn)
    conn.commit()
    conn.execute("PRAGMA foreign_keys=OFF")  # isolate CHECK behavior (CHECKs fire regardless)
    yield conn
    conn.close()


@pytest.fixture
def live_db(tmp_path):
    conn = _build_live_db(tmp_path / "live.db")
    yield conn
    conn.close()


# 1 -------------------------------------------------------------------------
def test_check_rejects_nul_point(constrained):
    _mk_turn(constrained, 900001)
    with pytest.raises(sqlite3.IntegrityError) as ei:
        _mk_point(constrained, 900002, 900001, point="bad" + NUL + "pt")
    assert "CHECK constraint failed" in str(ei.value)


# 2 -------------------------------------------------------------------------
def test_check_rejects_nul_chunk(constrained):
    _mk_turn(constrained, 900001)
    _mk_point(constrained, 900002, 900001)
    with pytest.raises(sqlite3.IntegrityError) as ei:
        _mk_chunk(constrained, 900003, 900002, 900001, text="bad" + NUL)
    assert "CHECK constraint failed" in str(ei.value)


# 3 -------------------------------------------------------------------------
def test_check_allows_tombstoned_rows(constrained):
    conn = constrained
    _mk_turn(conn, 900001, prompt="bad" + NUL, deleted=NOW)
    _mk_point(conn, 900002, 900001, point="bad" + NUL, deleted=NOW)
    _mk_chunk(conn, 900003, 900002, 900001, text="bad" + NUL, deleted=NOW)
    assert conn.execute("SELECT count(*) FROM raw_turns WHERE id=900001").fetchone()[0] == 1
    assert conn.execute("SELECT count(*) FROM distilled_points WHERE id=900002").fetchone()[0] == 1
    assert conn.execute("SELECT count(*) FROM rag_chunks WHERE id=900003").fetchone()[0] == 1


# 4 -------------------------------------------------------------------------
def test_check_grandfathers_35_ids(constrained):
    conn = constrained
    _mk_turn(conn, 900001)
    for pid in IDS_35:
        _mk_point(conn, pid, 900001, point=("legacy%d" % pid) + NUL)  # live + grandfathered -> allowed
    assert conn.execute("SELECT count(*) FROM distilled_points").fetchone()[0] == len(IDS_35)
    with pytest.raises(sqlite3.IntegrityError):
        _mk_point(conn, 900002, 900001, point="bad" + NUL)  # not grandfathered


# 5 -------------------------------------------------------------------------
def test_check_grandfathers_raw_turns_111(constrained):
    conn = constrained
    for tid in RAW_TURNS_GRANDFATHER_IDS:
        _mk_turn(conn, tid, prompt="legacy" + NUL)
    assert len(RAW_TURNS_GRANDFATHER_IDS) == 109
    assert conn.execute("SELECT count(*) FROM raw_turns").fetchone()[0] == 109
    with pytest.raises(sqlite3.IntegrityError):
        _mk_turn(conn, 999999, prompt="bad" + NUL)  # NEW NUL turn -> abort
    census = _s26_census(conn)
    assert census["rt_grandfather_ids"] == list(RAW_TURNS_GRANDFATHER_IDS)
    assert census["rt_nul"] == 109


# 6 -------------------------------------------------------------------------
def test_migration_shape_gated(live_db, tmp_path):
    conn = live_db
    for t in S26_TABLES:
        sql = conn.execute("SELECT sql FROM sqlite_master WHERE name=?", (t,)).fetchone()[0]
        assert "char(0)" not in sql  # pre-shape: unconstrained
    stats = migrate_text_integrity_checks(conn)
    assert stats["migrated"] is True
    for t in S26_TABLES:
        sql = conn.execute("SELECT sql FROM sqlite_master WHERE name=?", (t,)).fetchone()[0]
        assert "char(0)" in sql  # post-shape: constrained
    again = migrate_text_integrity_checks(conn)
    assert again["migrated"] is False and again["reason"] == "already_constrained"
    # FAIL CLOSED: a NEW violating turn aborts the migration, DB unchanged.
    bad = _build_live_db(tmp_path / "bad.db")
    _mk_turn(bad, 999999, prompt="new" + NUL)  # not grandfathered, live
    with pytest.raises(RuntimeError, match="census mismatch"):
        migrate_text_integrity_checks(bad)
    for t in S26_TABLES:
        sql = bad.execute("SELECT sql FROM sqlite_master WHERE name=?", (t,)).fetchone()[0]
        assert "char(0)" not in sql  # unchanged after abort
    bad.close()


# 7 -------------------------------------------------------------------------
def test_insert_point_distinguishes_check_from_conflict(tmp_path):
    from clm_librarian_distill import insert_point, RawTurn, Point
    conn = sqlite3.connect(str(tmp_path / "ip.db"))
    ensure_schema(conn)
    conn.commit()  # FK ON
    _mk_turn(conn, 900001)
    conn.commit()

    def turn(tid=900001):
        return RawTurn(id=tid, writer="codex", session_id="s", project="proj",
                       source_path="/x", source_line_start=0, source_line_end=0,
                       assistant_timestamp=NOW, user_prompt="p", assistant_response="r")

    def pt(point="pt", subject="subj", confidence=0.7):
        return Point(subject=subject, subtopic="sub", point=point, confidence=confidence,
                     evidence_snippet="ev", tags=[], token_estimate=1)

    # UNIQUE arm -> recover (returns the existing id, never raises)
    pid1 = insert_point(conn, turn(), pt(point="dup")); conn.commit()
    pid2 = insert_point(conn, turn(), pt(point="dup")); conn.commit()
    assert pid1 == pid2 and pid1 is not None
    # CHECK arm -> loud raise
    with pytest.raises(sqlite3.IntegrityError) as ei:
        insert_point(conn, turn(), pt(point="bad" + NUL))
    assert "CHECK constraint failed" in str(ei.value)
    conn.rollback()
    # NOT NULL arm -> loud raise
    with pytest.raises(sqlite3.IntegrityError) as ei:
        insert_point(conn, turn(), pt(subject=None))  # pyright: ignore[reportArgumentType] intentional None
    assert "NOT NULL constraint failed" in str(ei.value)
    conn.rollback()
    # FOREIGN KEY arm -> loud raise, EXACT form (no colon, DEC-F8)
    with pytest.raises(sqlite3.IntegrityError) as ei:
        insert_point(conn, turn(999999), pt(point="fk"))
    assert str(ei.value) == "FOREIGN KEY constraint failed"
    conn.rollback()
    conn.close()


# 8 -------------------------------------------------------------------------
def test_live_ddl_matches_declaration(live_db):
    conn = live_db
    ph = ",".join("?" for _ in S26_TABLES)
    idx_before = sorted(r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name IN (%s)" % ph, S26_TABLES))
    assist_before = conn.execute("SELECT count(*) FROM distilled_points WHERE assist_score IS NOT NULL").fetchone()[0]
    migrate_text_integrity_checks(conn)
    for t in S26_TABLES:
        live_sql = conn.execute("SELECT sql FROM sqlite_master WHERE name=?", (t,)).fetchone()[0]
        expected = _s26_insert_checks(_S26_LIVE_DDL[t], t)
        assert _norm(live_sql) == _norm(expected)  # live == reconciled declaration
        assert ("CREATE TABLE IF NOT EXISTS " + t) in TABLE_SQL or ('CREATE TABLE IF NOT EXISTS "%s"' % t) in TABLE_SQL
        for clause in s26_check_clauses(t):  # generated CHECK set present verbatim
            assert clause in live_sql
    # pre-existing enum CHECKs preserved verbatim (DEC-G7)
    dp = conn.execute("SELECT sql FROM sqlite_master WHERE name='distilled_points'").fetchone()[0]
    assert "CHECK(qwen_verify_status IS NULL OR qwen_verify_status IN ('semantic_verified','needs_review','rejected','quarantine'))" in dp
    assert "CHECK(vector_eligible IN (0,1))" in dp
    rt = conn.execute("SELECT sql FROM sqlite_master WHERE name='raw_turns'").fetchone()[0]
    assert "CHECK(writer IN ('claude','codex','A'))" in rt
    # index list == pre-rebuild (18 named + 2 autoindexes follow UNIQUE)
    idx_after = sorted(r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name IN (%s)" % ph, S26_TABLES))
    assert idx_after == idx_before
    auto = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'sqlite_autoindex_%'")}
    assert "sqlite_autoindex_raw_turns_1" in auto and "sqlite_autoindex_rag_chunks_1" in auto
    # assist_score preserved with its non-null count (DEC-C33)
    assist_after = conn.execute("SELECT count(*) FROM distilled_points WHERE assist_score IS NOT NULL").fetchone()[0]
    assert assist_after == assist_before
    assert "assist_score REAL" in dp and "point_subtype" in dp


# 9 -------------------------------------------------------------------------
def test_rollback_restore_passes_check(constrained):
    conn = constrained
    _mk_turn(conn, 900001)
    for pid in IDS_35:  # S25 restore: tombstoned NUL points, grandfathered
        _mk_point(conn, pid, 900001, point=("restored%d" % pid) + NUL, deleted=NOW)
    for i, cid in enumerate(IDS_24):  # tombstoned NUL chunks, grandfathered
        _mk_chunk(conn, cid, IDS_35[i], 900001, text="restored" + NUL, deleted=NOW)
    assert conn.execute("SELECT count(*) FROM distilled_points").fetchone()[0] == len(IDS_35)
    assert conn.execute("SELECT count(*) FROM rag_chunks").fetchone()[0] == len(IDS_24)
    # Python validator (E1) agrees: restored rows are exempt
    assert validate_row_text_integrity("distilled_points",
        {"id": IDS_35[0], "deleted_at": NOW, "point": "x" + NUL, "subject": "s",
         "subtopic": None, "evidence_snippet": None, "confidence": 0.5}) == []


# 10 ------------------------------------------------------------------------
def test_post_migration_fk_check_empty(live_db, tmp_path):
    # Clean fixture: FK check empty after migration (plan's original case).
    conn = live_db
    stats = migrate_text_integrity_checks(conn)
    assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
    assert stats["foreign_key_check"] == "unchanged"
    assert stats["fk_preexisting_violations"] == 0
    # Approved exempt case (Anh 24/11, decision A): pre-existing tombstoned
    # orphan chunks (dangling point_id/raw_turn_id, parents purged) survive the
    # id-preserving rebuild; gate = "no NEW violations", set UNCHANGED, never
    # auto-cleaned. Live shape: 620 chunks x 2 dangling FKs = 1240 rows.
    ex = _build_live_db(tmp_path / "exempt.db")
    _mk_chunk(ex, 910001, 999991, 999992, deleted=NOW)  # tombstoned orphan
    before = sorted(ex.execute("PRAGMA foreign_key_check").fetchall())
    assert len(before) == 2  # one chunk, two dangling FKs
    st = migrate_text_integrity_checks(ex)
    after = sorted(ex.execute("PRAGMA foreign_key_check").fetchall())
    assert after == before  # exempt set preserved verbatim
    assert st["foreign_key_check"] == "unchanged"
    assert st["fk_preexisting_violations"] == 2
    assert ex.execute("SELECT count(*) FROM rag_chunks WHERE id=910001").fetchone()[0] == 1
    ex.close()


# 11 ------------------------------------------------------------------------
def test_triggers_and_epochs_post_migration(live_db):
    conn = live_db
    trig_before = sorted(r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'"))
    epoch_before = conn.execute("SELECT id,revision FROM semantic_snapshot_epoch ORDER BY id").fetchall()
    vecrev_before = conn.execute("SELECT count(*) FROM semantic_vector_revision").fetchone()[0]
    digest_before = conn.execute("SELECT count(*) FROM watcher_verified_digest").fetchone()[0]
    migrate_text_integrity_checks(conn)
    trig_after = sorted(r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'"))
    assert trig_after == trig_before and len(trig_after) == 23
    assert "watcher_digest_insert" in trig_after and "watcher_digest_delete" in trig_after
    assert conn.execute("SELECT id,revision FROM semantic_snapshot_epoch ORDER BY id").fetchall() == epoch_before
    assert conn.execute("SELECT count(*) FROM semantic_vector_revision").fetchone()[0] == vecrev_before
    assert conn.execute("SELECT count(*) FROM watcher_verified_digest").fetchone()[0] == digest_before
