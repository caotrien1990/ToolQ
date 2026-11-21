"""WHY: UTC adjustments must not shorten or extend readiness/port-release fences."""
from pathlib import Path
import pytest

ROOT = Path(__file__).resolve().parents[1]

@pytest.mark.parametrize("relative,clock,count", [
    ("bin/clm_librarian_api_runner.ps1", "recoveryClock", 2),
    ("bin/clm_librarian_api_runner.ps1", "gracefulClock", 2),
    ("bin/clm_librarian_api_runner.ps1", "releaseClock", 2),
    ("bin/clm_librarian_api_runner.ps1", "startupClock", 2),
    ("bin/Q_S_health_gate.ps1", "readinessClock", 2),
])
def test_runtime_fences_are_stopwatch_based(relative, clock, count):
    source = (ROOT / relative).read_text(encoding="utf-8-sig")
    assert "$" + clock + " = [Diagnostics.Stopwatch]::StartNew()" in source
    assert source.count("$" + clock) == count
    assert "$" + clock + ".Elapsed.TotalSeconds" in source


@pytest.mark.parametrize("wall_rate", [-1000, 1000])
def test_launcher_release_fence_survives_utc_change(tmp_path, wall_rate):
    from test_room_0309_launcher import run_launcher, effects
    result, spawns, _ = run_launcher(tmp_path, "never-exits", wall_rate=wall_rate)
    assert result.returncode == 4, result.stderr + result.stdout
    assert not spawns
    kills = effects(tmp_path, "kills.jsonl")
    reads = [row for row in effects(tmp_path, "port_reads.jsonl") if row["after_kill"]]
    assert 60 <= reads[-1]["at"] - kills[0]["at"] <= 62
