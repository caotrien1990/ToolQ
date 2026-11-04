"""Measure frozen final file gold under background load. This is not a deployment gate."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import importlib
import json
import os
from pathlib import Path

from clm_lib.laya_v15 import PinnedV15, verify_file


GOLD_PINS = {
    "v1": "aac6e5bc330c6e531558c25fa9f7d4e83d4775efa082b0ff4212529c807a448c",
    "v2": "6f51f520580c876b11e21830892cd93ff026490059c7ff0cc9a04935ed4d1113",
}
INPUT_SHA = "3c91f9f42e98793eeb1b72de19dd0943c35b0b33993e4909ff472f727affb246"


def jsonl(path):
    # File iteration splits LF; str.splitlines would split valid U+2028 inside JSON text.
    with path.open(encoding="utf-8-sig") as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def whole_files(base, dataset="v2"):
    """Join final agent-adjudicated labels to pinned complete input by dataset/file_id."""
    if dataset not in GOLD_PINS:
        raise ValueError("UNKNOWN_GOLD_DATASET")
    rows = list(jsonl(verify_file(base / f"gold_final_{dataset}.jsonl", GOLD_PINS[dataset])))
    labels = {row["file_id"]: row for row in rows}
    if len(labels) != len(rows):
        raise ValueError("DUPLICATE_GOLD_ID")
    inputs = {}
    for row in jsonl(verify_file(base / "infer_input_final.jsonl", INPUT_SHA)):
        if row["set"] != dataset:
            continue
        key = row["file_id"]
        if key in inputs:
            raise ValueError("DUPLICATE_INPUT_ID")
        inputs[key] = row
    if set(inputs) != set(labels):
        raise ValueError("GOLD_INPUT_COVERAGE_MISMATCH")
    for row in rows:
        item = inputs[row["file_id"]]
        text = item["text"]
        if (row["label"] not in ("SAVE", "DECLINE") or row["source"] not in ("agreed", "adjudicated")
                or item["gold_label"] != row["label"] or item["pool"] != row["pool"]
                or item["text_sha256"] != row["sha256"]
                or hashlib.sha256(text.encode("utf-8")).hexdigest() != row["sha256"]):
            raise ValueError(f"GOLD_INPUT_MISMATCH:{row['file_id']}")
        yield row, text


def summarize(base, dataset="v2"):
    counts, sources = Counter(), Counter()
    hashes = {"SAVE": set(), "DECLINE": set()}
    binding_pool = "T2" if dataset == "v2" else "T"
    binding_count = 0
    for row, _ in whole_files(base, dataset):
        counts[row["label"]] += 1
        sources[row["source"]] += 1
        hashes[row["label"]].add(row["sha256"])
        binding_count += row["label"] == "DECLINE" and row["pool"] == binding_pool
    # All-frame measurement support is distinct from the original new-trash recall gate.
    # Four T2 cases describe a finite census; they cannot establish population recall.
    return {"dataset": dataset, "files": sum(counts.values()), "counts": dict(counts),
            "label_sources": dict(sources), "save_hashes": len(hashes["SAVE"]),
            "decline_hashes": len(hashes["DECLINE"]),
            "sample_support_ready": len(hashes["SAVE"]) >= 450 and len(hashes["DECLINE"]) >= 200,
            "binding_stratum": {"pool": binding_pool, "decline_files": binding_count,
                "minimum_for_population_estimate": 200, "adequate_for_population_estimate": binding_count >= 200},
            "deployment_ready": False,
            "deployment_reason": "Whole-file shadow, reaudit, consumer and restoration gates remain separate."}


def configure_background():
    """Limit only this offline measurement process; do not touch services or scheduling."""
    psutil = importlib.import_module("psutil")
    priority = psutil.BELOW_NORMAL_PRIORITY_CLASS if os.name == "nt" else 10
    psutil.Process().nice(priority)
    torch = importlib.import_module("torch")
    torch.set_num_threads(2)
    return {"priority": "below_normal" if os.name == "nt" else "nice_10", "threads": 2}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold", required=True, type=Path, help="GOLD_FINAL directory")
    parser.add_argument("--set", choices=("v1", "v2"), default="v2", dest="dataset")
    parser.add_argument("--evaluate", action="store_true")
    parser.add_argument("--limit", type=int, help="smoke only; not complete quality evidence")
    args = parser.parse_args(argv)
    if args.limit is not None and args.limit < 1:
        parser.error("limit must be positive")
    census = summarize(args.gold, args.dataset)
    print(json.dumps({"gold": census, "gold_sha256": GOLD_PINS[args.dataset],
                      "input_sha256": INPUT_SHA, "class_labels": ["SAVE", "DECLINE"]}), flush=True)
    if not args.evaluate:
        return 0
    print(json.dumps({"background": configure_background()}), flush=True)
    root = Path(__file__).resolve().parents[1]
    proposer = PinnedV15(root / "config" / "laya_v15_bundle.json", root)
    results = Counter()
    done = deferred = 0
    for item, text in whole_files(args.gold, args.dataset):
        if args.limit is not None and done >= args.limit:
            break
        outcome = proposer.propose(text)
        verdict = outcome["status"]
        deferred += verdict not in ("KEEP", "PROPOSE_DECLINE")
        results[(item["pool"], item["label"], verdict)] += 1
        done += 1
        print(json.dumps({"set": args.dataset, "file_id": item["file_id"], "sha256": item["sha256"],
                          "pool": item["pool"], "gold": item["label"], "label_source": item["source"],
                          **outcome}, ensure_ascii=True), flush=True)
    print(json.dumps({"coverage_complete": done == census["files"] and not deferred,
                      "files": done, "deferred": deferred, "smoke": args.limit is not None,
                      "by_pool_label_outcome": {"|".join(k): v for k, v in sorted(results.items())}}))
    return 1 if deferred else 0


if __name__ == "__main__":
    raise SystemExit(main())
