"""WHY: new wall-clock durations must fail until each changed UTC use is reviewed."""
import json
from pathlib import Path

import pytest
from p26_clock_policy import inventory, signatures, wall_sites

ROOT = Path(__file__).resolve().parents[1]


def test_all_owned_wall_clock_sites_match_reviewed_inventory():
    policy = json.loads((Path(__file__).parent / "fixtures/p26_wall_clock_allowlist.json").read_text(encoding="utf-8"))
    assert policy["status"] == "reviewed"
    assert all(row["reason"] and row["category"] in {"record", "persistent_or_external_epoch"}
               for row in policy["sites"])
    actual, expected = signatures(inventory(ROOT)), signatures(policy["sites"])
    assert actual == expected, {"new_or_changed": list((actual - expected).elements()),
                                "removed_or_changed": list((expected - actual).elements())}


@pytest.mark.parametrize("clock", ["time.time()", "clock.time()", "now()", "dt.now()", "datetime.datetime.now()"])
def test_enforcement_rejects_new_duration_in_existing_record_scope(clock):
    imports = "import time\nimport time as clock\nfrom time import time as now\nfrom datetime import datetime as dt\nimport datetime\n"
    allowed = imports + "def f():\n    stamp = time.time()\n    return {'created_at': stamp}\n"
    bad = imports + "def f():\n    stamp = time.time()\n    elapsed = " + clock + " - stamp\n    return {'created_at': stamp, 'duration': elapsed}\n"
    old = {r[:3] for r in wall_sites(allowed)}
    new = {r[:3] for r in wall_sites(bad)}
    assert new - old, "A new wall-clock duration bypassed the reviewed scope fingerprint"
