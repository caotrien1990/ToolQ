"""B27c: rescue load-bearing data pinned unguarded by tracked code/tests.

WHY: a clean git clone of master must not depend on the throwaway campaign
dirs _iso_campaign/ or Council_Style_Clone/. The tracked eval00 harness read
two eval JSONs from _iso_campaign/st11_isolated/ with an unguarded read_text;
two untracked tests read a scratch routes_read.py and a UI clone the same way.
The root fix moves ONLY the minimal files actually read into tests/fixtures/
and points the readers at them. These tests pin that the readers now use the
tracked fixtures and that the fixture data satisfies the frozen contract.
"""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
FIX = ROOT / "tests" / "fixtures"


def _read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def test_eval00_harness_reads_tracked_fixtures_not_iso_campaign():
    src = _read("scripts/eval00_clone_harness.py")
    # The harness must source its two eval JSONs from the tracked fixtures path.
    assert "tests/fixtures/eval00/real_golden_queries_v2_labeled.json" in src
    assert "tests/fixtures/eval00/benchmark_v1_seed_split.json" in src
    # ... and never from the throwaway campaign dir again.
    assert "_iso_campaign" not in src


def test_eval00_fixture_data_satisfies_frozen_contract():
    labels = json.loads((FIX / "eval00" / "real_golden_queries_v2_labeled.json").read_text(encoding="utf-8-sig"))
    ids = [row["id"] for row in labels]
    assert len(ids) == 500 and len(set(ids)) == 500
    split = json.loads((FIX / "eval00" / "benchmark_v1_seed_split.json").read_text(encoding="utf-8-sig"))
    assert split["seed"] == 42


def test_eval00_harness_freeze_manifest_runs_on_repo_root(tmp_path):
    spec = importlib.util.spec_from_file_location("b27c_eval00", ROOT / "scripts" / "eval00_clone_harness.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    out = tmp_path / "m.json"
    evidence = mod.freeze_manifest(ROOT, out)
    manifest = evidence["manifest"]
    assert manifest["denominator"] == 500
    assert manifest["alive"] == 380 and manifest["dead"] == 120
    # Both eval00 inputs must resolve under the tracked fixtures path.
    assert any("tests" in k and "eval00" in k for k in manifest["inputs"])


def test_route_deadline_test_reads_tracked_fixture_not_iso_campaign():
    src = _read("tests/test_p1m2_route_deadline.py")
    assert "tests/fixtures/fix277_routes_read.py" in src
    assert "_iso_campaign" not in src


def test_fix277_fixture_is_a_bounded_routes_read():
    # The frozen candidate the deadline test compares against must still expose
    # the bounded (wrapped) public handlers the test asserts on.
    src = (FIX / "fix277_routes_read.py").read_text(encoding="utf-8")
    # Exact signature: a rename to handle_query_removed( must not satisfy this.
    assert "def handle_query(body:" in src
    assert "def handle_pre_search(body:" in src



def test_qjobs_pause_test_reads_tracked_clone_fixture_not_scratch_dir():
    src = _read("tests/test_qjobs_pause_source.py")
    assert "tests" in src and "fixtures" in src and "toolq_council_clone.html" in src
    assert "Council_Style_Clone" not in src


def test_clone_fixture_carries_ui_pause_contract():
    clone = (FIX / "toolq_council_clone.html").read_text(encoding="utf-8")
    assert "TQ.api.post('/qjobs/pause',{source:'ui_pause'}" in clone
    assert "TQ.api.post('/qjobs/pause',{})" not in clone
