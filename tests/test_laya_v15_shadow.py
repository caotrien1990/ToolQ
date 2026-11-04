"""A proposal is valid for one complete, currently landed file in one zone."""
import os
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from clm_lib import ingest_paths
from test_folder_watcher_regressions import create_db


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setattr(ingest_paths, "HOME", tmp_path)
    from clm_laya_v15_shadow import ShadowLedger
    folder = tmp_path / "docs"
    folder.mkdir()
    source = create_db(tmp_path / "source.sqlite3")
    try:
        with ShadowLedger(tmp_path / "laya_v15_shadow.sqlite3", [tmp_path / "source.sqlite3"]) as ledger:
            yield folder, source, ledger
    finally:
        source.close()


def land(conn, path, text, zone="Z1"):
    import clm_folder_watcher as watcher
    watcher.ingest_file(conn, str(path), zone, None, "shadow_test", content=text)
    conn.commit()


def reader(conn):
    database = conn.execute("PRAGMA database_list").fetchone()[2]
    return closing(sqlite3.connect(Path(database).as_uri() + "?mode=ro", uri=True))


def test_proposer_only_sees_new_complete_landed_versions(setup):
    from clm_laya_v15_shadow import scan_folder, score_one
    root, source, ledger = setup
    old, new = root / "old.txt", root / "new.txt"
    old.write_text("old", encoding="utf-8")
    with reader(source) as db:
        scan_folder(db, root, "Z1", True, ledger, baseline=True)
        land(source, old, "old")
        new.write_bytes(b"\xef\xbb\xbfhello\r\nworld")
        scan_folder(db, root, "Z1", True, ledger)
        assert ledger.report(root, "Z1") == {"BASELINE": 1, "DISCOVERED": 1}
        land(source, new, "hello\nworld", "Z2")
        scan_folder(db, root, "Z1", True, ledger)
        assert ledger.next_item(root, "Z1") is None
        land(source, new, "hello\nworld")
        scan_folder(db, root, "Z1", True, ledger)
        assert ledger.report(root, "Z1") == {"BASELINE": 1, "ELIGIBLE": 1}

        def propose(text):
            assert text == "hello\nworld"
            assert not db.in_transaction and not ledger.conn.in_transaction
            return {"status": "PROPOSE_DECLINE", "authority": "proposer_only", "chunks": 1}

        assert score_one(db, root, "Z1", ledger, propose, lambda: None) == "PROPOSE_DECLINE"
        assert new.exists() and source.execute("SELECT count(*) FROM raw_turns WHERE deleted_at IS NULL").fetchone()[0] == 3
        assert score_one(db, root, "Z1", ledger, propose, lambda: None) == "IDLE"
        new.write_text("different", encoding="utf-8")
        scan_folder(db, root, "Z1", True, ledger)
        assert ledger.report(root, "Z1")["DISCOVERED"] == 1
        new.write_bytes(b"hello\nworld")
        scan_folder(db, root, "Z1", True, ledger)
        assert ledger.next_item(root, "Z1") is None


def test_never_scores_stale_missing_or_interactively_blocked_files(setup):
    from clm_laya_v15_shadow import scan_folder, score_one
    root, source, ledger = setup
    with reader(source) as db:
        scan_folder(db, root, "Z1", True, ledger, baseline=True)
        new = root / "new.txt"
        new.write_text("example", encoding="utf-8")
        land(source, new, "example")
        scan_folder(db, root, "Z1", True, ledger)
        def never(_):
            pytest.fail('stale or busy data reached inference')
        assert score_one(db, root, "Z1", ledger, never, lambda: "QNIGHT_ACTIVE") == "QNIGHT_ACTIVE"
        source.execute("UPDATE raw_turns SET deleted_at='retired'")
        source.commit()
        assert score_one(db, root, "Z1", ledger, never, lambda: None) == "DISCOVERED"
        assert ledger.next_item(root, "Z1") is None


def test_fresh_file_waits_and_contract_gate_does_not_propose(setup, monkeypatch):
    from clm_laya_v15_shadow import scan_folder
    root, source, ledger = setup
    with reader(source) as db:
        scan_folder(db, root, "Z1", True, ledger, baseline=True)
        new = root / "doc.txt"
        new.write_text("finding", encoding="utf-8")
        land(source, new, "finding")
        monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "60")
        scan_folder(db, root, "Z1", True, ledger)
        assert ledger.report(root, "Z1") == {"DISCOVERED": 1}
        os.utime(new, (1, 1))
        monkeypatch.setenv("CLM_INPUT_CONTRACT", "1")
        scan_folder(db, root, "Z1", True, ledger)
        assert ledger.next_item(root, "Z1") is None


def test_baseline_is_required_and_never_overwrites_another_database(setup, tmp_path):
    from clm_laya_v15_shadow import ShadowLedger, scan_folder
    root, source, ledger = setup
    with reader(source) as db, pytest.raises(ValueError, match="BASELINE_REQUIRED"):
        scan_folder(db, root, "Z1", True, ledger)
    path = tmp_path / "elsewhere" / "laya_v15_shadow.sqlite3"
    path.parent.mkdir()
    with closing(sqlite3.connect(path)) as other:
        other.execute("CREATE TABLE other_data(id)")
    with pytest.raises(ValueError, match="FOREIGN_DATABASE"):
        ShadowLedger(path, [])
    with pytest.raises(ValueError, match="SOURCE_DATABASE"):
        ShadowLedger(path, [path])
    with closing(sqlite3.connect(path)) as other:
        assert other.execute("SELECT name FROM sqlite_schema").fetchall() == [("other_data",)]


def test_unicode_path_is_preserved_and_deferred_file_does_not_starve_next(setup):
    from clm_laya_v15_shadow import scan_folder, score_one
    root, source, ledger = setup
    with reader(source) as db:
        scan_folder(db, root, "Z1", True, ledger, baseline=True)
        first = root / "ĐIỂM.txt"
        first.write_text("first file", encoding="utf-8")
        land(source, first, "first file")
        scan_folder(db, root, "Z1", True, ledger)
        result = score_one(db, root, "Z1", ledger, lambda _: {"status": "DEFER"}, lambda: None)
        assert result == "DEFER"
        second = root / "next.txt"
        second.write_text("second file", encoding="utf-8")
        land(source, second, "second file")
        scan_folder(db, root, "Z1", True, ledger)

        def keep(text):
            assert text == "second file"
            return {"status": "KEEP", "authority": "proposer_only"}

        assert score_one(db, root, "Z1", ledger, keep, lambda: None) == "KEEP"


def test_whole_file_changes_during_proposal_never_publish(setup):
    from clm_laya_v15_shadow import scan_folder, score_one
    root, source, ledger = setup
    with reader(source) as db:
        scan_folder(db, root, "Z1", True, ledger, baseline=True)
        path = root / "file.txt"
        path.write_text("first", encoding="utf-8")
        land(source, path, "first")
        scan_folder(db, root, "Z1", True, ledger)

        def score(text):
            path.write_text("second", encoding="utf-8")
            return {"status": "PROPOSE_DECLINE", "authority": "proposer_only"}

        assert score_one(db, root, "Z1", ledger, score, lambda: None) == "CHANGED_DURING_PROPOSAL"
        assert ledger.report(root, "Z1") == {"DISCOVERED": 1}


def test_identical_sanitized_digest_does_not_transfer_a_proposal_to_different_bytes(setup):
    from clm_laya_v15_shadow import scan_folder, score_one
    root, source, ledger = setup
    with reader(source) as db:
        scan_folder(db, root, "Z1", True, ledger, baseline=True)
        path = root / "file.txt"
        path.write_bytes(b"hello\r\n")
        land(source, path, "hello\n")
        scan_folder(db, root, "Z1", True, ledger)
        decline = {"status": "PROPOSE_DECLINE", "authority": "proposer_only"}
        assert score_one(db, root, "Z1", ledger, lambda _: decline, lambda: None) == "PROPOSE_DECLINE"
        path.write_bytes(b"hello\n")
        scan_folder(db, root, "Z1", True, ledger)
        assert ledger.report(root, "Z1") == {"SEEN_VERSION_DIFFERENT_BYTES": 1}


def test_vision_only_tracks_signature_and_never_calls_model(setup, monkeypatch):
    from clm_laya_v15_shadow import scan_folder
    import clm_folder_watcher as watcher
    root, source, ledger = setup
    monkeypatch.setattr(watcher, "VISION_INGEST_ENABLED", True)
    monkeypatch.setenv("CLM_SOURCE_SIGNATURE", "1")
    with reader(source) as db:
        scan_folder(db, root, "Z1", True, ledger, baseline=True)
        image = root / "example.png"
        image.write_bytes(b"file bytes do not authorize a text verdict")
        land(source, image, "a prior image description")
        st = image.stat()
        watcher.ensure_schema(source)
        watcher.record_source_signature(source, str(image), 'Z1', st.st_size, st.st_mtime)
        source.commit()
        scan_folder(db, root, "Z1", True, ledger)
        assert ledger.report(root, "Z1") == {"ELIGIBLE_VISION": 1}
        assert ledger.next_item(root, "Z1") is None


def test_folder_scan_reads_zone_membership_once_and_fetches_payloads_by_id(setup):
    from clm_laya_v15_shadow import scan_folder
    root, source, ledger = setup
    with reader(source) as db:
        scan_folder(db, root, "Z1", True, ledger, baseline=True)
        for i in range(12):
            p = root / f"{i}.txt"
            p.write_text(str(i), encoding="utf-8")
            land(source, p, str(i))
        statements = []
        db.set_trace_callback(statements.append)
        assert scan_folder(db, root, "Z1", True, ledger) == {"ELIGIBLE": 12}
        reads = [" ".join(s.lower().split()) for s in statements if "from raw_turns" in s.lower()]
        assert sum("id in (" not in s for s in reads) == 1
        assert all("user_prompt" not in s or "id in (" in s for s in reads)


def test_incomplete_inventory_cannot_supply_proposals(setup, monkeypatch):
    import clm_folder_watcher as watcher
    from clm_laya_v15_shadow import scan_folder
    root, source, ledger = setup
    with reader(source) as db:
        scan_folder(db, root, "Z1", True, ledger, baseline=True)
        path = root / "file.txt"
        path.write_text("content", encoding="utf-8")
        land(source, path, "content")
        scan_folder(db, root, "Z1", True, ledger)
        assert ledger.next_item(root, "Z1") is not None

        def broken(root, recursive, scan_errors):
            scan_errors.append("denied child directory")
            return iter(())

        monkeypatch.setattr(watcher, "walk_files", broken)
        with pytest.raises(ValueError, match="INCOMPLETE_INVENTORY"):
            scan_folder(db, root, "Z1", True, ledger)
        assert ledger.next_item(root, "Z1") is None


def test_cli_census_and_report_keep_source_database_unchanged(setup, tmp_path, capsys):
    import hashlib
    from clm_laya_v15_shadow import main
    root, source, ledger = setup
    catalog = Path(source.execute("PRAGMA database_list").fetchone()[2])
    source.execute("INSERT INTO watched_folders(path,db_path,zone,added_at) VALUES(?,?,?,?)",
                   (str(root),str(catalog),"Z1","2026-01-01"))
    source.commit()
    digest = hashlib.sha256(catalog.read_bytes()).hexdigest()
    side = tmp_path / "cli"
    side.mkdir()
    args = ["--catalog",str(catalog),"--folder",str(root),"--zone","Z1",
            "--ledger",str(side / "laya_v15_shadow.sqlite3")]
    assert main(["baseline",*args]) == 0
    assert main(["observe",*args]) == 0
    assert main(["report",*args]) == 0
    assert hashlib.sha256(catalog.read_bytes()).hexdigest() == digest
    assert len(capsys.readouterr().out.splitlines()) == 3
