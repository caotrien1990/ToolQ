# -*- coding: utf-8 -*-
"""probe_suite.py — Phase 0 Task 0.3: Real-test probe suite (10 cases)

Runs 10 probe queries against the live librarian API (:8082) and outputs
JSON comparison. Each probe tests a specific retrieval scenario.

Usage:
    python scripts/probe_suite.py [--out probes.json] [--timeout S]
"""

import argparse
import json
import sys
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone

LIBRARIAN_URL = "http://127.0.0.1:8082"

# 10 probe cases covering different retrieval scenarios
PROBES = [
    {
        "id": "P01",
        "name": "simple Vietnamese query",
        "endpoint": "/pre_search",
        "payload": {"q": "ToolQ xử lý dữ liệu như thế nào?", "top_k": 5},
        "expect": "should return results about ToolQ data processing",
    },
    {
        "id": "P02",
        "name": "negation code search",
        "endpoint": "/pre_search",
        "payload": {"q": "không dùng cloud cho distill pipeline", "top_k": 5},
        "expect": "should find cloud guard / local backend references",
    },
    {
        "id": "P03",
        "name": "CLM_GRAPH term",
        "endpoint": "/pre_search",
        "payload": {"q": "CLM_GRAPH_PRESEARCH", "top_k": 5},
        "expect": "should find graph-related memory points",
    },
    {
        "id": "P04",
        "name": "code symbol search",
        "endpoint": "/pre_search",
        "payload": {"q": "resolve_backend function cloud guard", "top_k": 5},
        "expect": "should find backend_guard.py references",
    },
    {
        "id": "P05",
        "name": "ambiguous short query",
        "endpoint": "/pre_search",
        "payload": {"q": "bug fix", "top_k": 5},
        "expect": "should handle ambiguity gracefully",
    },
    {
        "id": "P06",
        "name": "English query",
        "endpoint": "/pre_search",
        "payload": {"q": "How does the admission guard work?", "top_k": 5},
        "expect": "should find admission.py references",
    },
    {
        "id": "P07",
        "name": "full query pipeline",
        "endpoint": "/query",
        "payload": {"question": "Hệ thống admission guard giới hạn bao nhiêu kết nối đồng thời?", "top_k": 5},
        "expect": "should return answer about max_active=2",
    },
    {
        "id": "P08",
        "name": "ask with context",
        "endpoint": "/ask",
        "payload": {"question": "Tóm tắt các phase của chiến dịch FIX_TOOLQ_2508", "top_k": 5},
        "expect": "should return structured phase summary",
    },
    {
        "id": "P09",
        "name": "empty query edge case",
        "endpoint": "/pre_search",
        "payload": {"q": "", "top_k": 5},
        "expect": "should handle empty query without crash",
    },
    {
        "id": "P10",
        "name": "high top_k query",
        "endpoint": "/pre_search",
        "payload": {"q": "vector search sqlite-vec", "top_k": 20},
        "expect": "should return up to 20 results without timeout",
    },
]


def run_probe(probe, timeout=30):
    """Execute a single probe and return results."""
    url = LIBRARIAN_URL + probe["endpoint"]
    payload = json.dumps(probe["payload"]).encode("utf-8")

    result = {
        "id": probe["id"],
        "name": probe["name"],
        "endpoint": probe["endpoint"],
        "expect": probe["expect"],
    }

    start = time.monotonic()
    try:
        req = urllib.request.Request(
            url, data=payload, method="POST",
            headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            elapsed_ms = round((time.monotonic() - start) * 1000, 1)
            result["status"] = resp.status
            result["elapsed_ms"] = elapsed_ms
            try:
                data = json.loads(body)
                result["ok"] = data.get("ok", True)
                # Count results
                results_list = data.get("results", data.get("candidates", []))
                result["result_count"] = len(results_list) if isinstance(results_list, list) else 0
                result["body_keys"] = list(data.keys())[:10]
            except json.JSONDecodeError:
                result["ok"] = False
                result["body_preview"] = body[:200]
    except urllib.error.HTTPError as e:
        elapsed_ms = round((time.monotonic() - start) * 1000, 1)
        result["status"] = e.code
        result["elapsed_ms"] = elapsed_ms
        result["ok"] = False
        result["error"] = str(e)[:200]
    except Exception as e:
        elapsed_ms = round((time.monotonic() - start) * 1000, 1)
        result["status"] = None
        result["elapsed_ms"] = elapsed_ms
        result["ok"] = False
        result["error"] = str(e)[:200]

    return result


def main():
    parser = argparse.ArgumentParser(description="Run 10-probe test suite")
    parser.add_argument("--out", default="metrics/probes.json", help="Output JSON path")
    parser.add_argument("--timeout", type=int, default=30, help="Per-probe timeout (seconds)")
    args = parser.parse_args()

    print(f"Running {len(PROBES)} probes against {LIBRARIAN_URL}...")
    results = []
    for probe in PROBES:
        print(f"  {probe['id']}: {probe['name']}...", end=" ", flush=True)
        r = run_probe(probe, args.timeout)
        status = "OK" if r.get("ok") else f"FAIL({r.get('status', '?')})"
        print(f"{status} ({r['elapsed_ms']}ms, {r.get('result_count', '?')} results)")
        results.append(r)

    passed = sum(1 for r in results if r.get("ok"))
    failed = len(results) - passed

    output = {
        "ts_utc": datetime.now(timezone.utc).isoformat(),
        "librarian_url": LIBRARIAN_URL,
        "total": len(results),
        "passed": passed,
        "failed": failed,
        "probes": results,
    }

    out_path = args.out
    import os
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2, ensure_ascii=False)

    print(f"\nResults: {passed}/{len(results)} passed, {failed} failed")
    print(f"Written to {out_path}")

    sys.exit(0 if failed == 0 else 1)


if __name__ == "__main__":
    main()
