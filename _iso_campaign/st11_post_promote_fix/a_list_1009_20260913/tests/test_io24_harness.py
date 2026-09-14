import json

import pytest
from io24_harness import benchmark


def test_owned_synthetic_io_has_bounded_size_and_truthful_cache(tmp_path):
    (tmp_path / ".io24-owner.json").write_text(json.dumps({
        "purpose": "io24-synthetic", "root": str(tmp_path.resolve())}))
    result = benchmark(tmp_path, samples=32, blocks=16, seed=42)
    assert result["status"] == "measured"
    assert result["samples_count"] == 32 and result["bytes_written"] == 65536
    assert 0 <= result["p50_ms"] <= result["p95_ms"] <= result["p99_ms"]
    assert result["gate_io24"] == "NOT_VERIFIED" and not result["canonical_db_touched"]
    assert "not flushed" in result["cache_method"]
    assert not (tmp_path / "librarian.db").exists()


@pytest.mark.parametrize("kwargs", [{"samples": 1001}, {"blocks": 1025},
    {"budget_seconds": float("nan")}, {"budget_seconds": 31}, {"block_bytes": 1000000}])
def test_reject_unbounded_before_creating_artifacts(tmp_path, kwargs):
    with pytest.raises(ValueError, match="BUDGET_INVALID"):
        benchmark(tmp_path, **kwargs)
    assert list(tmp_path.iterdir()) == []


def test_foreign_directory_cannot_be_used(tmp_path):
    (tmp_path / ".io24-owner.json").write_text(json.dumps({"purpose": "foreign"}))
    with pytest.raises(ValueError, match="OWNER_MISMATCH"):
        benchmark(tmp_path)
    assert list(tmp_path.glob("*.bin")) == []

def test_directory_with_canonical_db_is_rejected_without_open(tmp_path):
    (tmp_path / "librarian.db").write_bytes(b"sentinel-not-a-database")
    with pytest.raises(ValueError, match="CANONICAL_DIRECTORY_FORBIDDEN"):
        benchmark(tmp_path)
    assert (tmp_path / "librarian.db").read_bytes() == b"sentinel-not-a-database"
    assert not list(tmp_path.glob("*.bin"))


def test_oversized_marker_rejected_before_artifact(tmp_path):
    (tmp_path / ".io24-owner.json").write_text("x" * 4097)
    with pytest.raises(ValueError, match="OWNER_MARKER_INVALID"):
        benchmark(tmp_path)
    assert not list(tmp_path.glob("*.bin"))
