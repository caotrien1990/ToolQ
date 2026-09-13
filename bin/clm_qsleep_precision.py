"""Bounded R7 candidate queue worker. No inference or automatic apply."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from clm_lib.qs_precision import run_candidate_page


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--queue", required=True)
    parser.add_argument("--limit", type=int, default=512)
    args = parser.parse_args(argv)
    try:
        result = run_candidate_page(Path(args.db), Path(args.queue), limit=args.limit)
    except Exception as exc:
        result = {"ok": False, "candidate_only": True, "error": str(exc),
                  "error_type": type(exc).__name__}
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
