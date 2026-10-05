"""EVAL00 frozen denominator and clone child ownership gates."""
import importlib.util
import json
import os
from pathlib import Path
import pytest
REPO=next(p for p in Path(__file__).resolve().parents if (p/"pyproject.toml").exists())
SOURCE=Path(os.environ.get("TOOLQ_EVAL_SOURCE",str(REPO)))
spec=importlib.util.spec_from_file_location("eval00_tested",SOURCE/"scripts/eval00_clone_harness.py")
assert spec and spec.loader
h=importlib.util.module_from_spec(spec)
spec.loader.exec_module(h)

def test_manifest_preserves_500_and_refuses_overwrite(tmp_path):
    # Deterministic synthetic stand-in for the untracked _iso_campaign data: 500
    # unique labelled query ids and the matching 380/120 stats block. freeze_manifest
    # only reads the three files below and hashes their bytes; the path under root
    # (metrics/, _iso_campaign/st11_isolated/) is what goes into the manifest, so
    # building the fixture inside tmp_path keeps the test machine-independent.
    labels = [{"id": f"q{i:04d}", "qtype": "paraphrase", "alive": i < 380} for i in range(500)]
    stats = {"source_table": "real_golden_queries", "total_rows": 500,
             "alive_rows": 380, "dead_rows": 120, "alive_pct": 76.0}
    split = {"seed": 42, "train": [row["id"] for row in labels[:250]],
             "dev": [row["id"] for row in labels[250:375]],
             "test": [row["id"] for row in labels[375:]]}
    iso = tmp_path / "_iso_campaign" / "st11_isolated"
    iso.mkdir(parents=True)
    (iso / "real_golden_queries_v2_labeled.json").write_text(
        json.dumps(labels), encoding="utf-8")
    (iso / "benchmark_v1_seed_split.json").write_text(
        json.dumps(split), encoding="utf-8")
    metrics = tmp_path / "metrics"
    metrics.mkdir()
    (metrics / "benchmark_v1_stats.json").write_text(
        json.dumps(stats), encoding="utf-8")
    path = tmp_path / "manifest.json"
    evidence = h.freeze_manifest(tmp_path, path)
    assert evidence["manifest"]["denominator"] == 500
    assert len(set(evidence["manifest"]["query_ids"])) == 500
    assert evidence["manifest"]["alive"] == 380
    assert evidence["manifest"]["dead"] == 120
    before = path.read_bytes()
    with pytest.raises(FileExistsError):
        h.freeze_manifest(tmp_path, path)
    assert path.read_bytes() == before

def test_crash_entry_rejects_foreign_owner_before_db_open(tmp_path,monkeypatch):
    db=tmp_path/"crash.db"
    (tmp_path/".eval-owner.json").write_text(json.dumps({"owner":"A","db":str(db)}),encoding="utf-8")
    def forbidden(*a,**k):
        raise AssertionError("must reject before connecting")
    monkeypatch.setattr(h,"connect",forbidden)
    with pytest.raises(ValueError,match="OWNER_MISMATCH"):
        h.crash_child(db,tmp_path/"owned-child.json","B")
    assert not db.exists()

def test_batch_contract_rejects_unbounded_inputs(tmp_path):
    with pytest.raises(ValueError,match="BATCH_CONTRACT"):
        h.insert_benchmark(tmp_path,100000,10000,1024,42)
