"""Compare two harness runs.jsonl files (old baseline vs new collection).

Usage: compare_runs.py <old_runs.jsonl> <new_runs.jsonl> <out.json>
Prints a short summary; writes the full per-group comparison to <out.json>.
Read-only w.r.t. inputs; writes only <out.json>.
"""
import json
import statistics
import sys
from collections import defaultdict


def load(path):
    rows = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def top8_key(rec):
    return tuple(t.get("id") for t in rec.get("top8") or [])


def top8_set(rec):
    return frozenset(t.get("id") for t in rec.get("top8") or [])


def group(rows):
    g = defaultdict(list)
    for r in rows:
        g[(r["qid"], r["endpoint"])].append(r)
    for k in g:
        g[k].sort(key=lambda r: r["run_index"])
    return g


def variant_summary(recs):
    orders = [top8_key(r) for r in recs]
    sets = [top8_set(r) for r in recs]
    scores = [tuple(t.get("score") for t in r.get("top8") or []) for r in recs]
    ranking = [tuple(t.get("ranking_score") for t in r.get("top8") or []) for r in recs]
    elapsed = [r["elapsed_s"] for r in recs]
    return {
        "n_runs": len(recs),
        "distinct_orders": len(set(orders)),
        "distinct_sets": len(set(sets)),
        "distinct_scores": len(set(scores)),
        "distinct_ranking": len(set(ranking)),
        "elapsed_s": elapsed,
        "elapsed_median": round(statistics.median(elapsed), 3),
        "elapsed_min": min(elapsed),
        "elapsed_max": max(elapsed),
        "results": sorted({str(r.get("result")) for r in recs}),
        "modes": sorted({str((r.get("trace") or {}).get("mode")) for r in recs}),
        "orders": [list(o) for o in orders],
        "scores": [list(s) for s in scores],
        "ranking": [list(x) for x in ranking],
    }


# -- W5b (DR 9.1:310-312, DR v2 FROZEN): hit_gate full-dict + hit shape --
# Schema pinned in w5b_fixtures/hit_gate_schema_pin.json from producer SOT
# bin/clm_librarian_api.py:1920-1971. Verdict fields compare exactly (floats
# with tolerance 1e-9); top_score/top_hit_id are cosmetic (DR:310). Missing
# keys are distinguished: absent != null != value. No absolute set() equality
# is used over gate dicts (that pattern belongs to variant_summary only).
# ADDITIVE-ONLY: load/group/variant_summary, CLI and print formats untouched.
HIT_GATE_VERDICT_KEYS = ("accepted", "reason_code", "threshold")
NEGATION_VERDICT_KEYS = ("flagged", "reason_code", "adjudication")
FLOAT_TOL = 1e-9


def _num_close(a, b):
    return abs(float(a) - float(b)) <= FLOAT_TOL


def _val_equal(a, b):
    """bool/str exact; numeric with tolerance; None equals only None."""
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return _num_close(a, b)
    return a == b


def _presence(d, key):
    if key not in d:
        return "absent"
    return "null" if d[key] is None else "value"


def _gate_state(rec, key):
    if key not in rec:
        return "absent", None
    v = rec[key]
    if v is None:
        return "null", None
    if isinstance(v, dict):
        return "dict", v
    return "other", v


def _compare_gate(o_rec, n_rec, key, verdict_keys, cosmetic_float_keys):
    o_state, o_d = _gate_state(o_rec, key)
    n_state, n_d = _gate_state(n_rec, key)
    diffs = []
    if o_state != n_state:
        diffs.append({"field": key, "kind": "presence", "old": o_state, "new": n_state})
    if o_state == "dict" and n_state == "dict" and isinstance(o_d, dict) and isinstance(n_d, dict):
        for k in sorted(set(o_d) | set(n_d)):
            op, np_ = _presence(o_d, k), _presence(n_d, k)
            if op != np_:
                diffs.append({"field": key + "." + k, "kind": "presence", "old": op, "new": np_})
            elif op == "value" and not _val_equal(o_d[k], n_d[k]):
                diffs.append({"field": key + "." + k, "kind": "value", "old": o_d[k], "new": n_d[k]})
    verdict_equal = True
    for k in verdict_keys:
        ov = o_d.get(k) if isinstance(o_d, dict) else None
        nv = n_d.get(k) if isinstance(n_d, dict) else None
        if not _val_equal(ov, nv):
            verdict_equal = False
    cosmetic_maxdiff = 0.0
    for k in cosmetic_float_keys:
        ov = o_d.get(k) if isinstance(o_d, dict) else None
        nv = n_d.get(k) if isinstance(n_d, dict) else None
        if isinstance(ov, (int, float)) and isinstance(nv, (int, float)):
            cosmetic_maxdiff = max(cosmetic_maxdiff, abs(float(ov) - float(nv)))
    return {"equal": not diffs, "verdict_equal": verdict_equal, "diffs": diffs,
            "cosmetic_maxdiff": cosmetic_maxdiff}


def _hit_shape(rec):
    hits = rec.get("top8") or []
    keysets = sorted({tuple(sorted(h.keys())) for h in hits if isinstance(h, dict)})
    return {"n_hits": rec.get("n_hits"), "top8_len": len(hits),
            "keysets": [list(k) for k in keysets]}


def _compare_hit_shape(o_rec, n_rec):
    os_, ns_ = _hit_shape(o_rec), _hit_shape(n_rec)
    diffs = []
    if os_["n_hits"] != ns_["n_hits"]:
        diffs.append({"field": "n_hits", "old": os_["n_hits"], "new": ns_["n_hits"]})
    if os_["keysets"] != ns_["keysets"]:
        diffs.append({"field": "hit_keysets", "old": os_["keysets"], "new": ns_["keysets"]})
    return {"equal": not diffs, "diffs": diffs, "old": os_, "new": ns_}


def _counts(values):
    out = {}
    for v in values:
        k = str(v)
        out[k] = out.get(k, 0) + 1
    return out


def hit_gate_summary(recs):
    if not recs:
        return None
    gates = [_gate_state(r, "hit_gate") for r in recs]
    negs = [_gate_state(r, "negation_gate") for r in recs]
    return {
        "n_runs": len(recs),
        "hit_gate_presence": _counts(s for s, _ in gates),
        "hit_gate_accepted": _counts((d or {}).get("accepted") for _, d in gates),
        "hit_gate_reason_codes": sorted({str((d or {}).get("reason_code")) for _, d in gates}),
        "hit_gate_thresholds": sorted({float((d or {}).get("threshold") or 0.0) for _, d in gates}),
        "negation_presence": _counts(s for s, _ in negs),
        "negation_flagged": _counts((d or {}).get("flagged") for _, d in negs),
        "negation_adjudications": sorted({str((d or {}).get("adjudication")) for _, d in negs}),
        "n_hits": [r.get("n_hits") for r in recs],
        "ok_values": sorted({str(r.get("ok")) for r in recs}),
        "result_values": sorted({str(r.get("result")) for r in recs}),
        "hit_keysets": [list(k) for k in sorted({tuple(sorted(h.keys())) for r in recs
                                                 for h in (r.get("top8") or []) if isinstance(h, dict)})],
    }


def compare_hit_gates(o_recs, n_recs):
    by_o = {r.get("run_index"): r for r in o_recs}
    by_n = {r.get("run_index"): r for r in n_recs}
    common = sorted(set(by_o) & set(by_n), key=lambda x: (x is None, x))
    paired = []
    for idx in common:
        o, n = by_o[idx], by_n[idx]
        hgc = _compare_gate(o, n, "hit_gate", HIT_GATE_VERDICT_KEYS, ("top_score",))
        ngc = _compare_gate(o, n, "negation_gate", NEGATION_VERDICT_KEYS, ())
        shape = _compare_hit_shape(o, n)
        verdict_equal = (hgc["verdict_equal"] and ngc["verdict_equal"]
                         and _val_equal(o.get("result"), n.get("result"))
                         and _val_equal(o.get("ok"), n.get("ok"))
                         and _val_equal(o.get("n_hits"), n.get("n_hits")))
        paired.append({"run_index": idx, "verdict_equal": verdict_equal,
                       "hit_gate": hgc, "negation_gate": ngc, "hit_shape": shape})
    return {
        "old_summary": hit_gate_summary(o_recs),
        "new_summary": hit_gate_summary(n_recs),
        "n_pairs": len(paired),
        "n_old_unpaired": len(by_o) - len(paired),
        "n_new_unpaired": len(by_n) - len(paired),
        "paired": paired,
        "verdict_all_equal": all(p["verdict_equal"] for p in paired),
        "hit_gate_all_equal": all(p["hit_gate"]["equal"] for p in paired),
        "negation_gate_all_equal": all(p["negation_gate"]["equal"] for p in paired),
        "hit_shape_all_equal": all(p["hit_shape"]["equal"] for p in paired),
        "hit_gate_top_score_maxdiff": max([p["hit_gate"]["cosmetic_maxdiff"] for p in paired], default=0.0),
    }


def main():
    old_path, new_path, out_path = sys.argv[1], sys.argv[2], sys.argv[3]
    old_g = group(load(old_path))
    new_g = group(load(new_path))
    groups = {}
    for key in sorted(set(old_g) | set(new_g)):
        o = old_g.get(key, [])
        n = new_g.get(key, [])
        o_orders = {top8_key(r) for r in o}
        o_sets = {top8_set(r) for r in o}
        n_orders = {top8_key(r) for r in n}
        n_sets = {top8_set(r) for r in n}
        entry = {
            "old": variant_summary(o) if o else None,
            "new": variant_summary(n) if n else None,
            "new_orders_seen_in_old": sum(1 for x in n_orders if x in o_orders),
            "new_orders_total": len(n_orders),
            "new_sets_seen_in_old": sum(1 for x in n_sets if x in o_sets),
            "new_sets_total": len(n_sets),
            "old_orders_seen_in_new": sum(1 for x in o_orders if x in n_orders),
            "old_orders_total": len(o_orders),
        }
        sparse_lengths = []
        sparse_errors = []
        fuse_calls = 0
        for r in n:
            fuse_calls += ((r.get("fuse") or {}).get("calls") or 0)
            for call in ((r.get("fuse") or {}).get("call_records") or []):
                for label, ln in zip(call.get("labels") or [], call.get("lengths") or []):
                    if label.endswith(".sparse"):
                        sparse_lengths.append(int(ln))
            sparse_errors.extend(((r.get("trace") or {}).get("sparse_errors") or []))
        entry["new_sparse"] = {
            "fuse_calls": fuse_calls,
            "sparse_list_presentations": len(sparse_lengths),
            "sparse_list_nonempty": sum(1 for x in sparse_lengths if x > 0),
            "sparse_list_lengths": sparse_lengths,
            "sparse_errors": sorted({str(e) for e in sparse_errors}),
        }
        entry["hit_gate_compare"] = compare_hit_gates(o, n)
        groups[str(key)] = entry
    out = {
        "old_file": old_path,
        "new_file": new_path,
        "n_old_runs": sum(len(v) for v in old_g.values()),
        "n_new_runs": sum(len(v) for v in new_g.values()),
        "groups": groups,
    }
    out["hit_gate_schema"] = {
        "source": "bin/clm_librarian_api.py:1920-1971 (evaluate_hit_gate / negation_gate)",
        "dr_pin": "H3_OUTLET3_DESIGN_RECORD_OPE_20261125.md section 9.1:310-312",
        "pin_file": "w5b_fixtures/hit_gate_schema_pin.json",
        "verdict_fields": ["result", "n_hits", "ok", "hit_gate.accepted", "hit_gate.reason_code",
                            "hit_gate.threshold", "negation_gate.flagged", "negation_gate.reason_code",
                            "negation_gate.adjudication"],
        "cosmetic_fields": ["hit_gate.top_score", "negation_gate.top_hit_id"],
        "hit_shape_source": "top8 (runs.jsonl persists no _hits_full)",
        "float_tolerance": FLOAT_TOL,
        "missing_semantics": "absent != null != value; per-key union; no absolute set() equality on dicts",
    }
    _totals = {"n_groups": len(groups), "verdict_diff_groups": 0, "hit_gate_diff_groups": 0,
               "negation_gate_diff_groups": 0, "hit_shape_diff_groups": 0}
    for _g in groups.values():
        _hc = _g["hit_gate_compare"]
        if not _hc["verdict_all_equal"]:
            _totals["verdict_diff_groups"] += 1
        if not _hc["hit_gate_all_equal"]:
            _totals["hit_gate_diff_groups"] += 1
        if not _hc["negation_gate_all_equal"]:
            _totals["negation_gate_diff_groups"] += 1
        if not _hc["hit_shape_all_equal"]:
            _totals["hit_shape_diff_groups"] += 1
    out["hit_gate_totals"] = _totals
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=2)
    print("groups=" + str(len(groups)))
    print("wrote " + out_path)
    for key in sorted(groups):
        g = groups[key]
        print(key + " old_orders=" + str(g["old_orders_total"]) + " new_orders=" + str(g["new_orders_total"]) + " new_in_old=" + str(g["new_orders_seen_in_old"]) + " sparse_nonempty=" + str(g["new_sparse"]["sparse_list_nonempty"]) + "/" + str(g["new_sparse"]["sparse_list_presentations"]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
