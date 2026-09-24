"""Unit tests for RRF fusion (P2 wire)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
from clm_semantic_embed import rrf_fuse

def test_rrf_basic_two_lists():
    list1 = [{"id": 1, "score": 0.9}, {"id": 2, "score": 0.5}]
    list2 = [{"id": 1, "score": 0.8}, {"id": 3, "score": 0.7}]
    fused = rrf_fuse(list1, list2, k=60, top_k=10)
    ids = [h["id"] for h in fused]
    assert ids[0] == 1, f"Expected id=1 first, got {ids}"
    assert len(fused) == 3
    assert fused[0]["score"] > fused[1]["score"]
    print("PASS: test_rrf_basic_two_lists")

def test_rrf_single_list_preserves_order():
    hits = [{"id": 10, "score": 0.5}, {"id": 20, "score": 0.9}, {"id": 30, "score": 0.1}]
    fused = rrf_fuse(hits, k=60, top_k=10)
    ids = [h["id"] for h in fused]
    assert ids == [20, 10, 30], f"Expected [20, 10, 30], got {ids}"
    print("PASS: test_rrf_single_list_preserves_order")

def test_rrf_empty_lists():
    assert rrf_fuse([], [], k=60, top_k=5) == []
    print("PASS: test_rrf_empty_lists")

def test_rrf_top_k_cap():
    hits = [{"id": i, "score": float(i)} for i in range(10)]
    fused = rrf_fuse(hits, k=60, top_k=2)
    assert len(fused) == 2
    print("PASS: test_rrf_top_k_cap")

def test_rrf_four_lists():
    schema = [{"id": 1, "score": 0.3, "source": "schema"}]
    fts    = [{"id": 1, "score": 0.5, "source": "fts"}, {"id": 2, "score": 0.8, "source": "fts"}]
    vec    = [{"id": 2, "score": 0.6, "source": "vector"}]
    sem    = [{"id": 1, "score": 0.9, "source": "semantic"}, {"id": 3, "score": 0.7, "source": "semantic"}]
    fused = rrf_fuse(schema, fts, vec, sem, k=60, top_k=10)
    ids = [h["id"] for h in fused]
    assert ids[0] == 1, f"id=1 in 3 lists should rank first, got {ids}"
    print("PASS: test_rrf_four_lists")

def test_rrf_preserves_hit_fields():
    hits = [{"id": 5, "score": 0.5, "subject": "test", "source": "fts", "mood": "neutral"}]
    fused = rrf_fuse(hits, k=60, top_k=5)
    assert fused[0]["subject"] == "test"
    assert fused[0]["source"] == "fts"
    assert fused[0]["mood"] == "neutral"
    print("PASS: test_rrf_preserves_hit_fields")

if __name__ == "__main__":
    test_rrf_basic_two_lists()
    test_rrf_single_list_preserves_order()
    test_rrf_empty_lists()
    test_rrf_top_k_cap()
    test_rrf_four_lists()
    test_rrf_preserves_hit_fields()
    print("\nAll RRF unit tests PASSED")
