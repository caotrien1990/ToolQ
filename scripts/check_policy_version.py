"""3.11 pre-commit: retrieval_policy.json must exist and carry an integer version.

Bootstrap: if the file is missing, create {"version": 1} and exit 0.
Does not apply schema to live librarian.db.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
POLICY = ROOT / "bin" / "clm_lib" / "retrieval_policy.json"


def main() -> int:
    if not POLICY.exists():
        try:
            POLICY.write_text(
                json.dumps({"version": 1, "channel_weight_set": {}, "rerank_model_version": "", "negation_rules": {}, "zone_mapping": {}}, indent=2)
                + "\n",
                encoding="utf-8",
            )
        except OSError as exc:
            print(f"FAIL: cannot create {POLICY}: {exc}", file=sys.stderr)
            return 1
        print(f"BOOTSTRAP created {POLICY} version=1")
        return 0
    try:
        data = json.loads(POLICY.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"FAIL: cannot read {POLICY}: {exc}", file=sys.stderr)
        return 1
    version = data.get("version")
    if not isinstance(version, int) or version < 1:
        print("FAIL: retrieval_policy.json version must be int >= 1", file=sys.stderr)
        return 1
    print(f"OK retrieval_policy_version={version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
