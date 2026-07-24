from __future__ import annotations

import argparse
import importlib.util
import json
import sqlite3
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "bin" / "clm_zone_migration.py"


def load_module():
    spec = importlib.util.spec_from_file_location("clm_zone_migration_tested", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def create_fixture(path: Path) -> None:
    with sqlite3.connect(path) as con:
        con.executescript(
            """
            CREATE TABLE raw_turns (
                id INTEGER PRIMARY KEY,
                writer TEXT NOT NULL,
                project TEXT,
                source_path TEXT NOT NULL,
                created_at TEXT NOT NULL,
                zone TEXT,
                deleted_at TEXT
            );
            CREATE TABLE zone_index (
                raw_turn_id INTEGER NOT NULL,
                zone TEXT NOT NULL,
                subzone TEXT,
                ingested_at TEXT NOT NULL,
                PRIMARY KEY(raw_turn_id, zone)
            );
            CREATE TABLE zones (
                name TEXT PRIMARY KEY,
                description TEXT,
                subzones_json TEXT NOT NULL DEFAULT '[]',
                auto_update INTEGER NOT NULL DEFAULT 0,
                rank INTEGER NOT NULL DEFAULT 9,
                created_at TEXT NOT NULL
            );
            INSERT INTO zones(name, subzones_json, created_at) VALUES
                ('Z1', '[]', '2026-07-01'),
                ('Z2', '[]', '2026-07-01'),
                ('Z3', '[]', '2026-07-01'),
                ('Z4', '["clau_mem"]', '2026-07-01');
            INSERT INTO raw_turns VALUES
                (1, 'claude', 'p1', 'D:/sessions/a.jsonl', '2026-07-01', 'Z3', NULL),
                (2, 'claude', 'p1', 'D:/sessions/deleted.jsonl', '2026-07-02', 'Z3', '2026-07-10'),
                (3, 'A', 'p1', 'D:/source/layer.md', '2026-07-03', 'Z3', NULL),
                (4, 'codex', 'p2', 'D:/other/c.jsonl', '2026-07-04', 'Z3', NULL),
                (5, 'claude', 'p1', 'D:/sessions/already.jsonl', '2026-07-05', 'Z1', NULL);
            INSERT INTO zone_index VALUES
                (1, 'Z3', NULL, '2026-07-01'),
                (2, 'Z3', NULL, '2026-07-02'),
                (3, 'Z3', NULL, '2026-07-03'),
                (4, 'Z3', NULL, '2026-07-04'),
                (5, 'Z1', 'sessions', '2026-07-05');
            """
        )


def write_manifest(path: Path, rules: list[dict]) -> None:
    path.write_text(
        json.dumps(
            {
                "schema_version": "toolq-zone-migration.v1",
                "migration_id": "fixture-migration",
                "sample_limit": 5,
                "rules": rules,
            }
        ),
        encoding="utf-8",
    )


def args(db: Path, manifest: Path, *, dry_run: bool, apply: bool, backup: str | None = None):
    return argparse.Namespace(db=str(db), manifest=str(manifest), dry_run=dry_run, apply=apply, backup=backup)


def snapshot(db: Path) -> tuple[list[tuple], list[tuple], list[tuple]]:
    with sqlite3.connect(db) as con:
        raw = con.execute("SELECT id, zone, deleted_at FROM raw_turns ORDER BY id").fetchall()
        index = con.execute("SELECT raw_turn_id, zone, subzone, ingested_at FROM zone_index ORDER BY raw_turn_id, zone").fetchall()
        zones = con.execute("SELECT name, subzones_json FROM zones ORDER BY name").fetchall()
    return raw, index, zones


def session_rule() -> dict:
    return {
        "id": "sessions-to-z1",
        "filters": {
            "source_prefixes": ["D:/sessions/"],
            "writers": ["claude"],
            "projects": ["p1"],
            "current_zones": ["Z3", "Z1"],
        },
        "destination": {"zone": "Z1", "subzone": "sessions"},
    }


def test_dry_run_is_read_only_and_reports_counts_samples_and_provenance(tmp_path: Path) -> None:
    module = load_module()
    db = tmp_path / "fixture.db"
    manifest = tmp_path / "manifest.json"
    create_fixture(db)
    write_manifest(manifest, [session_rule()])
    before = snapshot(db)

    result = module.run(args(db, manifest, dry_run=True, apply=False))

    assert snapshot(db) == before
    assert result["ok"] is True
    assert result["mode"] == "dry_run"
    assert result["schema_version"] == "toolq-zone-migration-audit.v1"
    assert result["provenance"]["manifest_sha256"]
    assert result["summary"] == {
        "rules": 1,
        "unique_matched": 2,
        "would_change": 1,
        "already_current": 1,
        "soft_deleted_skipped": 1,
        "conflicts": 0,
        "raw_turns_updated": 0,
        "zone_index_synced": 0,
        "subzones_registered": 0,
    }
    assert [sample["id"] for sample in result["results"][0]["samples"]] == [1, 5]
    assert result["backup"] == {"created": False, "path": None}


def test_apply_syncs_raw_and_index_registers_subzone_backs_up_and_is_idempotent(tmp_path: Path) -> None:
    module = load_module()
    db = tmp_path / "fixture.db"
    manifest = tmp_path / "manifest.json"
    backup = tmp_path / "before.db"
    create_fixture(db)
    write_manifest(manifest, [session_rule()])
    before = snapshot(db)

    first = module.run(args(db, manifest, dry_run=False, apply=True, backup=str(backup)))

    assert backup.is_file()
    assert snapshot(backup) == before
    assert first["summary"]["raw_turns_updated"] == 1
    assert first["summary"]["zone_index_synced"] == 1
    assert first["summary"]["subzones_registered"] == 1
    with sqlite3.connect(db) as con:
        assert con.execute("SELECT zone FROM raw_turns WHERE id=1").fetchone()[0] == "Z1"
        assert con.execute("SELECT zone, subzone FROM zone_index WHERE raw_turn_id=1").fetchall() == [("Z1", "sessions")]
        assert json.loads(con.execute("SELECT subzones_json FROM zones WHERE name='Z1'").fetchone()[0]) == ["sessions"]

    second = module.run(args(db, manifest, dry_run=False, apply=True))

    assert second["summary"]["would_change"] == 0
    assert second["summary"]["already_current"] == 2
    assert second["summary"]["raw_turns_updated"] == 0
    assert second["summary"]["zone_index_synced"] == 0
    assert second["summary"]["subzones_registered"] == 0


def test_all_explicit_filter_types_are_intersected(tmp_path: Path) -> None:
    module = load_module()
    db = tmp_path / "fixture.db"
    manifest = tmp_path / "manifest.json"
    create_fixture(db)
    rule = {
        "id": "one-reviewed-row",
        "filters": {
            "explicit_ids": [1, 3, 4],
            "source_prefixes": ["D:/sessions/"],
            "writers": ["claude"],
            "projects": ["p1"],
            "current_zones": ["Z3"],
        },
        "destination": {"zone": "Z1", "subzone": "reviewed"},
    }
    write_manifest(manifest, [rule])

    result = module.run(args(db, manifest, dry_run=True, apply=False))

    assert result["summary"]["unique_matched"] == 1
    assert result["results"][0]["samples"][0]["id"] == 1


def test_fault_after_raw_update_rolls_back_raw_index_and_subzone(tmp_path: Path) -> None:
    module = load_module()
    db = tmp_path / "fixture.db"
    manifest = tmp_path / "manifest.json"
    create_fixture(db)
    write_manifest(manifest, [session_rule()])
    before = snapshot(db)

    def fail(stage: str, _con: sqlite3.Connection) -> None:
        if stage == "after_raw_update":
            raise RuntimeError("injected failure")

    with pytest.raises(RuntimeError, match="injected failure"):
        module.run(args(db, manifest, dry_run=False, apply=True), fault_injector=fail)

    assert snapshot(db) == before


def test_manifest_rejects_blanket_rule_and_apply_rejects_conflicts(tmp_path: Path) -> None:
    module = load_module()
    with pytest.raises(module.ManifestError, match="explicit selector"):
        module.validate_manifest(
            {
                "schema_version": "toolq-zone-migration.v1",
                "migration_id": "bad",
                "rules": [{"id": "blanket", "filters": {}, "destination": {"zone": "Z1"}}],
            }
        )

    db = tmp_path / "fixture.db"
    manifest = tmp_path / "manifest.json"
    create_fixture(db)
    write_manifest(
        manifest,
        [
            {"id": "a", "filters": {"explicit_ids": [1]}, "destination": {"zone": "Z1"}},
            {"id": "b", "filters": {"explicit_ids": [1]}, "destination": {"zone": "Z2"}},
        ],
    )
    before = snapshot(db)

    with pytest.raises(RuntimeError, match="conflicting_assignments"):
        module.run(args(db, manifest, dry_run=False, apply=True))

    assert snapshot(db) == before
