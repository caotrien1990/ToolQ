"""WHY: only repeated actual two-hour kicks consume the manual-review ceiling."""
from pathlib import Path
import importlib.util
import json

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def runner(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "qsleep/bin"))
    spec = importlib.util.spec_from_file_location("v15c_retry_runner", ROOT / "qsleep/bin/clm_qnight_runner.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_three_real_kicks_escalate_despite_unrelated_attempts(runner, tmp_path):
    log = tmp_path / "failed.jsonl"
    runner._defer_group(log, [1, 2], "connection_refused")
    runner._defer_group(log, [1, 2], "gateway_503")
    for number in range(1, 4):
        runner._defer_group(log, [2, 1], "kick_timeout_kill_failed:child")
        row = json.loads(log.read_text().splitlines()[-1])
        assert row["attempt_count"] == number + 2
        assert row["kick_timeout_count"] == number
        assert bool(row.get("manual_review")) == (number == 3)
        assert "quarantined" not in row
    assert runner._kick_timeout_entries(log) == {frozenset((1, 2)): 3}


def test_invalid_precedence_and_exact_group_identity(runner, tmp_path):
    log = tmp_path / "failed.jsonl"
    for reason, ids in [
        ("invalid_json kick_timeout", [1, 2]),
        ("kick_timeout", [1, 3]),
        ("kick_timeout_kill_failed:failed", [2, 1]),
    ]:
        runner._defer_group(log, ids, reason)
    assert runner._kick_timeout_entries(log) == {frozenset((1, 3)): 1, frozenset((1, 2)): 1}


def test_review_groups_only_block_matching_whole_group(runner, tmp_path, monkeypatch):
    log = tmp_path / "qsleep/ledger/qsleep_failed_groups.jsonl"
    log.parent.mkdir(parents=True)
    for _ in range(3):
        runner._defer_group(log, [1, 2], "kick_timeout")
    raw = [{"id": i, "zone": "Z", "source_type": "file"} for i in (1, 2, 3, 4)]
    # Exact raw membership is the manual review identity. A different grouping
    # must remain eligible; individual rows are not quarantined by this ceiling.
    monkeypatch.setattr(runner, "_eligible_qsleep_rows", lambda *a, **k: raw)
    monkeypatch.setattr(runner, "_score_qsleep_row", lambda row, **k: 1)
    out = runner._select_qsleep_groups(str(tmp_path/"sample.db"), max_groups=5, group_size=2)
    assert [group["raw_ids"] for group in out["groups"]] == [[3, 4]]
    changed = runner._select_qsleep_groups(str(tmp_path/"sample.db"), max_groups=5, group_size=3)
    assert changed["groups"][0]["raw_ids"] == [1, 2, 3]
