from __future__ import annotations

import importlib.util
import os
import sqlite3
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "bin" / "clm_folder_watcher.py"


def load_watcher():
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_regression_test", MODULE_PATH
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def create_db(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE raw_turns (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            writer TEXT,
            session_id TEXT,
            project TEXT,
            source_path TEXT,
            source_line_start INTEGER,
            source_line_end INTEGER,
            source_user_id TEXT,
            source_assistant_id TEXT,
            turn_index INTEGER,
            user_timestamp TEXT,
            assistant_timestamp TEXT,
            user_prompt TEXT,
            assistant_response TEXT,
            prompt_sha256 TEXT,
            response_sha256 TEXT,
            content_hash TEXT NOT NULL UNIQUE,
            redacted INTEGER,
            status TEXT,
            created_at TEXT,
            zone TEXT,
            source_type TEXT,
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT
        );
        CREATE TABLE distilled_points (
            -- FixQ-2624 (ISSUE-05): soft_delete_subtree resets rag_indexed in the
            -- same transaction; without the column the production path raises
            -- "no such column: rag_indexed".
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, rag_indexed INTEGER DEFAULT 0,
            deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT
        );
        CREATE TABLE rag_chunks (
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, deleted_at TEXT,
            deleted_by TEXT, deleted_reason TEXT,
            chunk_text TEXT, subject TEXT, subtopic TEXT,
            tags_json TEXT, aliases_json TEXT
        );
        CREATE TABLE vector_chunks (
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, deleted_at TEXT,
            deleted_by TEXT, deleted_reason TEXT
        );
        CREATE TABLE vector_chunks_v2 (
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, deleted_at TEXT,
            deleted_by TEXT, deleted_reason TEXT
        );
        CREATE TABLE vector_chunks_semantic (
            id INTEGER PRIMARY KEY, chunk_id INTEGER, deleted_at TEXT,
            deleted_by TEXT, deleted_reason TEXT
        );
        CREATE TABLE zone_index (
            raw_turn_id INTEGER NOT NULL, zone TEXT NOT NULL, subzone TEXT,
            ingested_at TEXT NOT NULL, PRIMARY KEY(raw_turn_id, zone)
        );
        CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(
            chunk_text, subject, subtopic, tags
        );
        CREATE TABLE watched_folders (
            path TEXT PRIMARY KEY, db_path TEXT NOT NULL, zone TEXT NOT NULL,
            subzone TEXT, recursive INTEGER NOT NULL DEFAULT 1,
            auto_delete_after_hours INTEGER, added_at TEXT NOT NULL,
            last_scanned_at TEXT
        );
        """
    )
    conn.commit()
    # Pha 1 order (S2_DECISION section 5 C1): production migrates the
    # schema BEFORE any ingest. This fixture used to hand out the OLD
    # zone_index shape and let tests ingest against it, which the new
    # writers (upsert target (raw_turn_id, zone, subzone) WHERE
    # deleted_at IS NULL) cannot write to. Run the same migration
    # production runs before the connection is handed out.
    load_watcher().ensure_schema(conn)
    conn.commit()
    return conn


def watch(watcher, conn: sqlite3.Connection, db_path: Path, root: Path):
    row = (
        str(root), str(db_path), "Z1", "docs", 1, None,
        "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:00+00:00",
    )
    return watcher.watch_folder(conn, row, False, main_db_path=db_path)


def live_rows(conn: sqlite3.Connection, path: Path):
    return conn.execute(
        "SELECT id, turn_index, user_prompt, content_hash FROM raw_turns "
        "WHERE source_path=? AND zone='Z1' AND deleted_at IS NULL "
        "ORDER BY turn_index, id",
        (str(path),),
    ).fetchall()


@pytest.fixture
def watcher_db(tmp_path: Path):
    watcher = load_watcher()
    db_path = tmp_path / "watcher.db"
    conn = create_db(db_path)
    try:
        yield watcher, conn, db_path
    finally:
        conn.close()


@pytest.fixture(autouse=True)
def _settled_files_for_guard(monkeypatch: pytest.MonkeyPatch):
    # WHY: these tests write files and watch them in the same tick; the
    # fresh-mtime read guard would defer every file to the next cycle and
    # every assertion below would pass/fail vacuously. Guard behavior itself
    # is covered in test_watcher_read_guards.py.
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
def test_inventory_over_500_detects_true_removal(tmp_path: Path, watcher_db):
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    paths = [root / f"{index:04}.txt" for index in range(501)]
    for path in paths:
        path.write_text(f"file {path.stem}", encoding="utf-8")

    first = watch(watcher, conn, db_path, root)
    assert first["errors"] == []
    assert first["inserted"] == 501

    paths[-1].unlink()
    second = watch(watcher, conn, db_path, root)
    assert second["errors"] == []
    assert second["deleted"] == 1
    assert len(list(watcher.walk_files(root))) == 500
    assert live_rows(conn, paths[-1]) == []


def test_touched_unchanged_multichunk_file_is_not_replaced(tmp_path: Path, watcher_db):
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    path = root / "large.txt"
    content = "".join(f"line {index:05} payload\n" for index in range(1500))
    path.write_text(content, encoding="utf-8")
    assert watch(watcher, conn, db_path, root)["inserted"] > 1
    before = [(row["id"], row["content_hash"]) for row in live_rows(conn, path)]

    stat = path.stat()
    os.utime(path, (stat.st_atime, stat.st_mtime + 60))
    result = watch(watcher, conn, db_path, root)

    assert result["errors"] == []
    assert result["inserted"] == 0
    assert [(row["id"], row["content_hash"]) for row in live_rows(conn, path)] == before


def test_unicode_unchanged_file_is_not_replaced(tmp_path: Path, watcher_db):
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    path = root / "unicode.txt"
    path.write_text(("Tiếng Việt 日本語 café\n" * 900), encoding="utf-8")
    watch(watcher, conn, db_path, root)
    before = [row["id"] for row in live_rows(conn, path)]

    result = watch(watcher, conn, db_path, root)

    assert result["errors"] == []
    assert result["inserted"] == 0
    assert [row["id"] for row in live_rows(conn, path)] == before


def test_partial_edit_replaces_all_chunks_with_exact_content(tmp_path: Path, watcher_db):
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    path = root / "partial.txt"
    original = "".join(f"row {index:05}: original\n" for index in range(1200))
    path.write_text(original, encoding="utf-8")
    watch(watcher, conn, db_path, root)
    old_ids = {row["id"] for row in live_rows(conn, path)}

    changed = original.replace("row 00600: original", "row 00600: modified", 1)
    path.write_text(changed, encoding="utf-8")
    result = watch(watcher, conn, db_path, root)
    rows = live_rows(conn, path)

    assert result["errors"] == []
    new_ids = {row["id"] for row in rows}
    # Fix-1 (2026-08-20) made this incremental: a one-line edit re-inserts ONLY
    # the chunk whose content changed, instead of re-inserting all of them (the
    # old contract, `inserted == len(rows)`, forced QNight to re-distill the whole
    # file). The exactness guarantee is unchanged and asserted below.
    assert result["inserted"] == 1
    assert len(old_ids - new_ids) == 1
    assert len(old_ids & new_ids) == len(rows) - 1
    assert "".join(row["user_prompt"] for row in rows) == changed
    assert "row 00600: modified" in "".join(row["user_prompt"] for row in rows)
    assert "row 00600: original" not in "".join(row["user_prompt"] for row in rows)
    assert new_ids - old_ids


def test_identical_recreation_revives_rows_and_zone_index(tmp_path: Path, watcher_db):
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    path = root / "recreated.txt"
    content = "same content"
    path.write_text(content, encoding="utf-8")
    watch(watcher, conn, db_path, root)
    original_id = live_rows(conn, path)[0]["id"]

    path.unlink()
    removed = watch(watcher, conn, db_path, root)
    assert removed["deleted"] == 1
    assert conn.execute(
        "SELECT COUNT(*) FROM zone_index WHERE raw_turn_id=?", (original_id,)
    ).fetchone()[0] == 0

    path.write_text(content, encoding="utf-8")
    recreated = watch(watcher, conn, db_path, root)

    rows = live_rows(conn, path)
    assert recreated["errors"] == []
    assert recreated["inserted"] == 1
    assert [row["id"] for row in rows] == [original_id]
    zone_row = conn.execute(
        "SELECT zone, subzone FROM zone_index WHERE raw_turn_id=?", (original_id,)
    ).fetchone()
    assert tuple(zone_row) == ("Z1", "docs")


def test_changed_file_soft_deletes_downstream_indexes(tmp_path: Path, watcher_db):
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    path = root / "linked.txt"
    path.write_text("old content", encoding="utf-8")
    watch(watcher, conn, db_path, root)
    old_id = live_rows(conn, path)[0]["id"]
    conn.execute("INSERT INTO distilled_points(id, raw_turn_id) VALUES(100, ?)", (old_id,))
    conn.execute("INSERT INTO rag_chunks(id, raw_turn_id) VALUES(200, ?)", (old_id,))
    conn.execute("INSERT INTO vector_chunks(id, raw_turn_id) VALUES(300, ?)", (old_id,))
    conn.execute("INSERT INTO vector_chunks_v2(id, raw_turn_id) VALUES(400, ?)", (old_id,))
    conn.execute("INSERT INTO vector_chunks_semantic(id, chunk_id) VALUES(500, 200)")
    conn.execute("INSERT INTO rag_chunks_fts(rowid, chunk_text) VALUES(200, 'old')")
    conn.commit()

    path.write_text("new content", encoding="utf-8")
    result = watch(watcher, conn, db_path, root)

    assert result["errors"] == []
    assert old_id not in {row["id"] for row in live_rows(conn, path)}
    # Fix-1/Fix-2 (2026-08-20): the retired chunk is soft-deleted with reason
    # "chunk changed", and hard_purge_dead() purges that reason in the SAME scan -
    # the replacement is already ingested, so the tombstone has nothing left to
    # protect. So the raw_turn may be either soft-deleted OR fully purged; what
    # must hold either way is that NOTHING downstream is still live, and that a
    # purged parent takes its derived rows with it (no un-revivable orphans).
    rt = conn.execute("SELECT deleted_at FROM raw_turns WHERE id=?", (old_id,)).fetchone()
    purged = rt is None
    if not purged:
        assert rt[0] is not None
    for table, row_id in (
        ("distilled_points", 100),
        ("rag_chunks", 200),
        ("vector_chunks", 300),
        ("vector_chunks_v2", 400),
        ("vector_chunks_semantic", 500),
    ):
        row = conn.execute(
            f"SELECT deleted_at FROM {table} WHERE id=?", (row_id,)
        ).fetchone()
        if purged:
            assert row is None, table
        else:
            assert row is not None and row[0] is not None, table
    assert conn.execute("SELECT COUNT(*) FROM rag_chunks_fts WHERE rowid=200").fetchone()[0] == 0


def test_missing_source_repair_is_bounded_and_file_only(tmp_path: Path, watcher_db):
    watcher, conn, _db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    live_path = root / "live.txt"
    live_path.write_text("still present", encoding="utf-8")
    missing_path = root / "missing.txt"
    conn.execute(
        "INSERT INTO raw_turns(id, source_path, zone, source_type, content_hash, created_at) "
        "VALUES(10, ?, 'Z1', 'file', 'missing-file', 'now')",
        (str(missing_path),),
    )
    conn.execute(
        "INSERT INTO raw_turns(id, source_path, zone, source_type, content_hash, created_at) "
        "VALUES(11, ?, 'Z1', 'chat', 'same-path-chat', 'now')",
        (str(missing_path),),
    )
    conn.execute(
        "INSERT INTO raw_turns(id, source_path, zone, source_type, content_hash, created_at) "
        "VALUES(12, ?, 'Z1', 'file', 'live-file', 'now')",
        (str(live_path),),
    )
    conn.commit()

    dry = watcher.repair_missing_source_files(conn, limit=100, dry_run=True)
    assert dry["ok"] is True
    assert dry["missing_count"] == 1
    assert dry["applied"] is False
    assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=10").fetchone()[0] is None

    applied = watcher.repair_missing_source_files(conn, limit=100, dry_run=False)
    assert applied["applied"] is True
    assert applied["soft_deleted_raw_turns"] == 1
    assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=10").fetchone()[0] is not None
    assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=11").fetchone()[0] is None
    assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=12").fetchone()[0] is None



def test_missing_source_repair_apply_uses_full_bounded_candidate_set(tmp_path: Path, watcher_db):
    watcher, conn, _db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    rows = [
        (1000 + idx, str(root / f"missing-{idx}.txt"), f"missing-{idx}")
        for idx in range(125)
    ]
    conn.executemany(
        "INSERT INTO raw_turns(id, source_path, zone, source_type, content_hash, created_at) "
        "VALUES(?, ?, 'Z1', 'file', ?, 'now')",
        rows,
    )
    conn.commit()

    dry = watcher.repair_missing_source_files(conn, limit=125, dry_run=True)
    assert dry["missing_count"] == 125
    assert len(dry["missing"]) == 100

    applied = watcher.repair_missing_source_files(conn, limit=125, dry_run=False)

    assert applied["applied"] is True
    assert applied["missing_count"] == 125
    assert len(applied["missing"]) == 125
    assert applied["soft_deleted_raw_turns"] == 125
    assert conn.execute(
        "SELECT COUNT(*) FROM raw_turns WHERE source_type='file' AND deleted_at IS NULL"
    ).fetchone()[0] == 0


def test_mid_replacement_failure_keeps_old_rows_and_rolls_back_outer_transaction(
    tmp_path: Path, watcher_db, monkeypatch: pytest.MonkeyPatch
):
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    path = root / "failure.txt"
    path.write_text("old content", encoding="utf-8")
    watch(watcher, conn, db_path, root)
    before = [(row["id"], row["user_prompt"]) for row in live_rows(conn, path)]
    path.write_text("new content", encoding="utf-8")

    # Fix-1 (2026-08-20) made replace_file_atomic incremental: it no longer
    # wipes-then-calls-ingest_file, so patching ingest_file injected nothing and
    # this test passed vacuously. Inject on the LIVE path instead, and keep the
    # original intent that the name states - fail AFTER the delete has happened,
    # so the savepoint has real mutations to roll back.
    original_retire = watcher.soft_delete_subtree

    def fail_after_delete(*args, **kwargs):
        original_retire(*args, **kwargs)
        raise RuntimeError("injected replacement failure")

    monkeypatch.setattr(watcher, "soft_delete_subtree", fail_after_delete)
    result = watch(watcher, conn, db_path, root)
    monkeypatch.setattr(watcher, "soft_delete_subtree", original_retire)

    # File-local rollback preserves old rows and now identifies the failed source.
    assert len(result["errors"]) == 1
    assert result["errors"][0].endswith("RuntimeError: injected replacement failure")
    assert result["file_errors"] == 1
    assert [(row["id"], row["user_prompt"]) for row in live_rows(conn, path)] == before
    assert conn.execute(
        "SELECT COUNT(*) FROM raw_turns WHERE source_path=? AND deleted_at IS NOT NULL",
        (str(path),),
    ).fetchone()[0] == 0


def test_ttl_does_not_delete_rows_for_files_still_present(tmp_path: Path, watcher_db):
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    path = root / "persistent.txt"
    path.write_text("persistent source", encoding="utf-8")
    watch(watcher, conn, db_path, root)
    row_id = live_rows(conn, path)[0]["id"]
    conn.execute(
        "UPDATE raw_turns SET created_at='2020-01-01T00:00:00+00:00' WHERE id=?",
        (row_id,),
    )
    conn.commit()

    purged = watcher.apply_ttl(conn, "Z1", str(root), 2, {str(path)})

    assert purged == 0
    assert conn.execute(
        "SELECT deleted_at FROM raw_turns WHERE id=?", (row_id,)
    ).fetchone()[0] is None


def test_ttl_deletes_expired_rows_only_after_source_is_missing(tmp_path: Path, watcher_db):
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    path = root / "expired.txt"
    path.write_text("expired source", encoding="utf-8")
    watch(watcher, conn, db_path, root)
    row_id = live_rows(conn, path)[0]["id"]
    conn.execute(
        "UPDATE raw_turns SET created_at='2020-01-01T00:00:00+00:00' WHERE id=?",
        (row_id,),
    )
    conn.commit()
    path.unlink()

    purged = watcher.apply_ttl(conn, "Z1", str(root), 2, set())

    assert purged == 1
    row = conn.execute(
        "SELECT deleted_at, deleted_reason FROM raw_turns WHERE id=?", (row_id,)
    ).fetchone()
    assert row["deleted_at"] is not None


def test_incomplete_inventory_never_deletes_existing_rows(
    tmp_path: Path, watcher_db, monkeypatch: pytest.MonkeyPatch
):
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    path = root / "keep.txt"
    path.write_text("keep me", encoding="utf-8")
    watch(watcher, conn, db_path, root)
    original_id = live_rows(conn, path)[0]["id"]

    # Fix-AAE them kwarg filtered_out; stub phai nhan de mot TypeError khong
    # bi bien thanh "scan error" gia va lam test do vi ly do sai.
    def incomplete_walk(_root, recursive=True, scan_errors=None, filtered_out=None, *, cursor=None):
        assert scan_errors is not None
        scan_errors.append("injected stat error; inventory incomplete")
        return iter(())

    monkeypatch.setattr(watcher, "walk_files", incomplete_walk)
    result = watch(watcher, conn, db_path, root)

    assert result["deleted"] == 0
    assert result["ttl_purged"] == 0
    assert result["errors"] == ["injected stat error; inventory incomplete"]
    assert [row["id"] for row in live_rows(conn, path)] == [original_id]


def test_hard_purge_dead_paginates_per_branch_cursor(watcher_db, tmp_path, monkeypatch):
    # WHY (FW v15 SS7): hard_purge_dead used to materialise the whole dead-id set
    # (two unbounded SELECTs + sorted(set(dead))) and delete it in ONE savepoint.
    # It is now a cursor/LIMIT walk: each of the two deleted_reason branches carries
    # its OWN cursor key ('hard_purge_dead:<branch>'), saved AFTER that chunk's
    # commit, and reset to 0 once the branch drains. The cursor is the only thing
    # that makes a bounded purge resumable, so all three behaviours are pinned here.
    #
    # EVIDENCE (2026-11-22, my own purge probe -- NOT the live task, which still
    # runs pre-v15 code with no cursor machinery at all): the first run of the
    # chunked walk died on 'ValueError: not enough values to unpack' inside the
    # branch loop (4 targets against 3-tuples), the driver caught it, labelled the
    # step and moved on, and the purge cursor that run wrote held ONLY 'reconcile:*'
    # keys. A silent half-purge. pyright found the same defect statically; this test
    # is the runtime gate that it cannot come back unnoticed.
    watcher, conn, db_path = watcher_db
    for i in range(5):
        conn.execute(
            "INSERT INTO raw_turns(content_hash, status, deleted_at, deleted_reason, created_at) "
            "VALUES(?,?,?,?,?)",
            ("h%d" % i, "deleted", "2026-01-01T00:00:00+00:00",
             "chunk changed", "2026-01-01T00:00:00+00:00"))
    conn.commit()
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 5

    monkeypatch.setattr(watcher, "_PURGE_CHUNK", 2)  # force more than one page
    monkeypatch.setattr(watcher, "_PURGE_CHUNK", 2)  # force more than one page
    # _save_purge_cursor writes through _HERE / purge_cursor.json; redirect it to the
    # test's own tmp dir (same isolation test_fw_job_dispatch.py:128 does) so a unit
    # test cannot overwrite the live purge cursor.
    monkeypatch.setattr(watcher, "_HERE", tmp_path / "isolated")
    (tmp_path / "isolated").mkdir()
    saved: list = []
    watcher._PURGE_CURSOR["hard_purge_dead:changed"] = 2  # resume after id 2
    real_save = watcher._save_purge_cursor
    try:
        def capture(step: str, last_id: int) -> None:
            saved.append((step, last_id))
            real_save(step, last_id)
        monkeypatch.setattr(watcher, "_save_purge_cursor", capture)
        out = watcher.hard_purge_dead(conn)
    finally:
        watcher._PURGE_CURSOR.pop("hard_purge_dead:changed", None)
        watcher._PURGE_CURSOR.pop("hard_purge_dead:grace", None)

    # two pages of 2 + 1 rows, then the drain reset; the grace branch sees no
    # matching row so it only ever writes its reset.
    assert saved == [("hard_purge_dead:changed", 4), ("hard_purge_dead:changed", 5),
                     ("hard_purge_dead:changed", 0), ("hard_purge_dead:grace", 0)], saved
    assert out.get("raw_turns") == 3, out          # ids 3, 4, 5 -- the cursor held
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 2
    assert out.get("total") == 3, out
    assert "stopped_early" not in out and not out.get("errors"), out
