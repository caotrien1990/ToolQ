"""3.4 Staged retrieve budget S0/S1/S2 (PLAN V17).

S0 (default, ANN not ready): 30s = pre_search 10 + rerank 5 + LLM 15
S1 (p95<5s for 3 days):     20s = pre_search 5  + rerank 3 + LLM 12
S2 (p95<3s for 3 days):     15s = pre_search 3  + rerank 2 + LLM 10
Stage change is runtime state — does NOT bump retrieval_policy_version.
Flag CLM_STAGE_BUDGET=0 keeps the existing 12s wall-clock path.
"""
from __future__ import annotations

import os
from dataclasses import asdict, dataclass

STAGES = ("S0", "S1", "S2")


@dataclass(frozen=True)
class StageBudget:
    stage: str
    total_s: float
    pre_search_s: float
    rerank_s: float
    llm_s: float

    def as_dict(self) -> dict[str, object]:
        return asdict(self)

    def cap_for(self, layer: str) -> float:
        return {
            "pre_search": self.pre_search_s,
            "rerank": self.rerank_s,
            "llm": self.llm_s,
            "total": self.total_s,
        }[layer]


_TABLE = {
    "S0": StageBudget("S0", 30.0, 10.0, 5.0, 15.0),
    "S1": StageBudget("S1", 20.0, 5.0, 3.0, 12.0),
    "S2": StageBudget("S2", 15.0, 3.0, 2.0, 10.0),
}


def stage_budget_enabled() -> bool:
    return os.environ.get("CLM_STAGE_BUDGET", "0").strip() == "1"


def resolve_stage(raw: str | None = None) -> str:
    value = (raw if raw is not None else os.environ.get("CLM_RETRIEVE_STAGE", "S0")).strip().upper()
    return value if value in _TABLE else "S0"


def get_budget(stage: str | None = None) -> StageBudget:
    return _TABLE[resolve_stage(stage)]


def downgrade(stage: str) -> str:
    return {"S2": "S1", "S1": "S0", "S0": "S0"}.get(resolve_stage(stage), "S0")


def upgrade_allowed(stage: str, stable_days: float) -> bool:
    """Hysteresis: must be stable >=1 day before UP."""
    return float(stable_days) >= 1.0 and resolve_stage(stage) in STAGES


def leftover_for_layer(budget: StageBudget, layer: str, elapsed_s: float) -> float:
    cap = budget.cap_for(layer)
    return max(0.0, cap - float(elapsed_s))


def degraded_payload(budget: StageBudget, cut_layer: str, partial: dict) -> dict:
    return {
        "ok": True,
        "degraded": True,
        "cut_layer": cut_layer,
        "stage": budget.stage,
        "budget": budget.as_dict(),
        "partial": partial,
    }
