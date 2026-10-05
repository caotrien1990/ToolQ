import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "qsleep" / "bin"))
sys.path.insert(0, str(ROOT / "bin"))
import bge_reranker_server as rr
from clm_semantic_embed import _record_embed_stats, embed_stats_snapshot


def test_reranker_stats_accumulate_and_average():
    rr._stats.update(requests=0, pairs=0, errors=0, latency_ms_total=0.0, last_at=None)
    rr._record_rerank_stats(10, 200.0, False)
    rr._record_rerank_stats(10, 400.0, False)
    rr._record_rerank_stats(5, 0.0, True)
    snap = rr._stats_snapshot()
    assert snap["requests"] == 3
    assert snap["pairs"] == 20
    assert snap["errors"] == 1
    assert snap["avg_latency_ms"] == 300.0
    assert snap["uptime_s"] >= 0
    assert snap["model"] == rr.MODEL_ID


def test_embed_stats_accumulate_and_average():
    from clm_semantic_embed import _EMBED_STATS
    _EMBED_STATS.update(requests=0, segments=0, errors=0, latency_ms_total=0.0, last_at=None)
    _record_embed_stats(3, 150.0, False)
    _record_embed_stats(1, 50.0, False)
    _record_embed_stats(1, 0.0, True)
    snap = embed_stats_snapshot()
    assert snap["requests"] == 3
    assert snap["segments"] == 4
    assert snap["errors"] == 1
    assert snap["avg_latency_ms"] == 100.0


def test_panel_throughput_wiring_present():
    html = (ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html").read_text(encoding="utf-8")
    assert "updateTps(r)" in html
    assert "tpsPush" in html
    assert "tpsDraw" in html
    assert "reranker_stats" in html or "pairs_per_s" in html
    assert "live embed/rerank throughput" in html
    assert "live throughput: waiting for first embed sample" in html