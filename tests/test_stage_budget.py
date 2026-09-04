"""Isolated tests for 3.4 S0/S1/S2 staged budget."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

from clm_lib import stage_budget as sb  # noqa: E402


def test_flag_default_off(monkeypatch):
    monkeypatch.delenv("CLM_STAGE_BUDGET", raising=False)
    assert sb.stage_budget_enabled() is False


def test_s0_s1_s2_caps():
    s0 = sb.get_budget("S0")
    assert (s0.total_s, s0.pre_search_s, s0.rerank_s, s0.llm_s) == (30.0, 10.0, 5.0, 15.0)
    s1 = sb.get_budget("S1")
    assert (s1.total_s, s1.pre_search_s, s1.rerank_s, s1.llm_s) == (20.0, 5.0, 3.0, 12.0)
    s2 = sb.get_budget("S2")
    assert (s2.total_s, s2.pre_search_s, s2.rerank_s, s2.llm_s) == (15.0, 3.0, 2.0, 10.0)
    assert s0.pre_search_s + s0.rerank_s + s0.llm_s == s0.total_s
    assert s1.pre_search_s + s1.rerank_s + s1.llm_s == s1.total_s
    assert s2.pre_search_s + s2.rerank_s + s2.llm_s == s2.total_s


def test_downgrade_floor_s0():
    assert sb.downgrade("S2") == "S1"
    assert sb.downgrade("S1") == "S0"
    assert sb.downgrade("S0") == "S0"
    assert sb.upgrade_allowed("S0", 0.5) is False
    assert sb.upgrade_allowed("S0", 1.0) is True


def test_degraded_payload():
    out = sb.degraded_payload(sb.get_budget("S0"), "pre_search", {"hits": []})
    assert out["degraded"] is True
    assert out["cut_layer"] == "pre_search"
    assert out["stage"] == "S0"
