"""P0-T4 adjudication smoke-test (gate Phase 0).

Goi Q backend that ([Q:A]=http://127.0.0.1:8082):
  1) /machine_cluster_report -> machine_report (grounded ids that)
  2) /librarian_adjudication voi candidate HOP LE (source_ids grounded, candidate_only=true) -> expect approve, risk!=high
  3) /librarian_adjudication voi candidate BIA (source_id la) -> expect reject + risk=high
Pure stdlib (urllib).
"""
from __future__ import annotations
import json
import urllib.request

Q = "http://127.0.0.1:8082"


def _post(path: str, body: dict) -> dict:
    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        Q + path, data=data,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read().decode("utf-8"))


def object_ids(mr: dict) -> list:
    ids = []
    for k in ("raw_ids", "distilled_point_ids", "rag_chunk_ids", "vector_chunk_ids"):
        ids += list(mr.get(k) or [])
    return ids


def main() -> int:
    # 1) real machine_report
    mr_resp = _post("/machine_cluster_report", {"query": "council", "agent_id": "clau"})
    mr = mr_resp.get("result") if isinstance(mr_resp.get("result"), dict) else mr_resp
    # API may wrap; machine_report keys live at top of mr_resp
    if "raw_ids" not in mr:
        mr = mr_resp
    gid = object_ids(mr)
    print(f"machine_report cluster_id={mr.get('cluster_id')} grounded_ids={len(gid)}")
    if not gid:
        print("GATE FAIL: no grounded ids from machine_cluster_report")
        return 1
    good_id = gid[0]
    cluster_id = mr.get("cluster_id")

    # 2) valid candidate
    cand_ok = {
        "cluster_id": cluster_id,
        "candidate_only": True,
        "findings": [{
            "source_ids": [good_id],
            "subject": "smoke", "point": "smoke valid finding",
            "point_type": "extractive", "confidence": 0.9,
            "evidence_snippet": "smoke",
        }],
    }
    r_ok = _post("/librarian_adjudication", {"machine_report": mr, "qwen3_final": cand_ok})
    # API merges adjudication fields at TOP level; result="librarian_adjudication" is a label string
    res_ok = r_ok
    risk_ok = res_ok.get("hallucination_risk")
    appr = res_ok.get("approved_candidates") or []
    print(f"[valid] risk={risk_ok} approved={len(appr)} rejected={len(res_ok.get('rejected_candidates') or [])}")

    # 3) hallucinated candidate
    cand_bad = json.loads(json.dumps(cand_ok))
    cand_bad["findings"][0]["source_ids"] = [999999999]
    r_bad = _post("/librarian_adjudication", {"machine_report": mr, "qwen3_final": cand_bad})
    res_bad = r_bad
    risk_bad = res_bad.get("hallucination_risk")
    rej = res_bad.get("rejected_candidates") or []
    print(f"[bia]   risk={risk_bad} approved={len(res_bad.get('approved_candidates') or [])} rejected={len(rej)}")

    ok = (len(appr) >= 1 and risk_ok != "high"
          and len(rej) >= 1 and risk_bad == "high")
    print("GATE PASS" if ok else "GATE FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
