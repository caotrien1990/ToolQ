from __future__ import annotations

import argparse
import importlib.util
import sqlite3
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "bin" / "clm_zone_index_repair.py"


def load_module():
    spec = importlib.util.spec_from_file_location("clm_zone_index_repair_tested", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def create_fixture(path: Path, *, include_unknown: bool = True) -> None:
    with sqlite3.connect(path) as conn:
        conn.executescript(
            """
            CREATE TABLE raw_turns (
                id INTEGER PRIMARY KEY,
                writer TEXT NOT NULL,
                zone TEXT,
                created_at TEXT,
                deleted_at TEXT
            );
            CREATE TABLE zone_index (
                raw_turn_id INTEGER NOT NULL,
                zone TEXT NOT NULL,
                subzone TEXT,
                ingested_at TEXT NOT NULL,
                PRIMARY KEY(raw_turn_id, zone)
            );
            CREATE TABLE zones (name TEXT PRIMARY KEY);
            INSERT INTO zones VALUES ('Z1'), ('Z2');
            INSERT INTO raw_turns VALUES
                (1, 'claude', 'Z1', '2026-07-01', NULL),
                (2, 'codex',  'Z1', '2026-07-02', NULL),
                (3, 'zcode',  'Z1', '2026-07-03', NULL),
                (4, 'other',  'Z2', '2026-07-04', NULL),
                (5, 'claude', 'Z1', '2026-07-05', '2026-07-10');
            INSERT INTO zone_index VALUES
                (1, 'Z1', 'claude', '2026-07-01'),
                (3, 'Z1', NULL, 'old'),
                (3, 'Z2', NULL, 'old'),
                (4, 'Z1', NULL, 'old'),
                (5, 'Z1', NULL, 'old'),
                (99, 'Z1', NULL, 'old');
            """
        )
        if include_unknown:
            conn.execute("INSERT INTO raw_turns VALUES(6, 'other', 'ZX', '2026-07-06', NULL)")
            conn.execute("INSERT INTO zone_index VALUES(6, 'ZX', NULL, 'old')")


def args(db: Path, backup_dir: Path, *, apply: bool) -> argparse.Namespace:
    return argparse.Namespace(db=db, apply=apply, backup_dir=backup_dir)


def snapshot(path: Path) -> list[tuple]:
    with sqlite3.connect(path) as conn:
        return conn.execute(
            "SELECT raw_turn_id, zone, subzone, ingested_at FROM zone_index ORDER BY raw_turn_id, zone"
        ).fetchall()


def test_audit_detects_all_conditions_with_counts_samples_and_dry_run_is_read_only(tmp_path: Path) -> None:
    module = load_module()
    db = tmp_path / "fixture.db"
    create_fixture(db)
    before = snapshot(db)

    result = module.run(args(db, tmp_path / "backups", apply=False))

    assert snapshot(db) == before
    assert result["ok"] is False
    assert result["before"] == {
        "missing": {"count": 1, "sample_ids": [2]},
        "multiple": {"count": 1, "sample_ids": [3]},
        "mismatch": {"count": 2, "sample_ids": [3, 4]},
        "orphan": {"count": 1, "sample_ids": [99]},
        "deleted_residue": {"count": 1, "sample_ids": [5]},
        "unknown_zone": {"count": 1, "sample_ids": [6]},
    }
    assert not (tmp_path / "backups").exists()


def test_apply_cleans_residue_repairs_known_zones_without_remapping_unknown_and_checks_backup(tmp_path: Path) -> None:
    module = load_module()
    db = tmp_path / "fixture.db"
    backup_dir = tmp_path / "backups"
    create_fixture(db)
    before = snapshot(db)

    result = module.run(args(db, backup_dir, apply=True))

    backup = Path(result["backup"])
    assert backup.is_file()
    assert snapshot(backup) == before
    with sqlite3.connect(backup) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    assert result["orphan_removed"] == 1
    assert result["deleted_residue_removed"] == 1
    assert result["rebuilt"] == 3
    assert result["ok"] is False
    assert result["after"]["unknown_zone"] == {"count": 1, "sample_ids": [6]}
    assert sum(item["count"] for name, item in result["after"].items() if name != "unknown_zone") == 0
    with sqlite3.connect(db) as conn:
        assert conn.execute(
            "SELECT raw_turn_id, zone, subzone FROM zone_index ORDER BY raw_turn_id, zone"
        ).fetchall() == [
            (1, "Z1", "claude"),
            (2, "Z1", "codex"),
            (3, "Z1", "zcode"),
            (4, "Z2", None),
            (6, "ZX", None),
        ]


def test_injected_failure_rolls_back_cleanup_and_rebuild(tmp_path: Path) -> None:
    module = load_module()
    db = tmp_path / "fixture.db"
    create_fixture(db)
    before = snapshot(db)

    def fail(stage: str, conn: sqlite3.Connection) -> None:
        assert conn.in_transaction is True
        if stage == "after_rebuild":
            raise RuntimeError("injected failure")

    with pytest.raises(RuntimeError, match="injected failure"):
        module.run(args(db, tmp_path / "backups", apply=True), fault_injector=fail)

    assert snapshot(db) == before
    backups = list((tmp_path / "backups").glob("*.bak"))
    assert len(backups) == 1
    assert snapshot(backups[0]) == before


def test_repair_is_idempotent(tmp_path: Path) -> None:
    module = load_module()
    db = tmp_path / "fixture.db"
    backup_dir = tmp_path / "backups"
    create_fixture(db, include_unknown=False)

    first = module.run(args(db, backup_dir, apply=True))
    after_first = snapshot(db)
    second = module.run(args(db, backup_dir, apply=True))

    assert first["ok"] is True
    assert second["ok"] is True
    assert second["orphan_removed"] == 0
    assert second["deleted_residue_removed"] == 0
    assert second["rebuilt"] == 0
    assert snapshot(db) == after_first
    assert len(list(backup_dir.glob("*.bak"))) == 2
