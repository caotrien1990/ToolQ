"""Bounded local judge inference on a disposable fixture clone; never accepts live DB."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import time
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

from clm_lib.backend_guard import url_is_cloud

CASES = (
    ("accept", "The service listens on port 8082.", "The service listens on port 8082."),
    ("reject", "The service listens on port 8082.", "The service listens on port 9999."),
    ("review", "The service listens on port 8082.", "The service was launched yesterday."),
)


def _request(url, body=None, timeout=20):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    # No proxy or redirect may silently turn a local judge into a cloud request.
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None
    with urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect()).open(request, timeout=timeout) as response:
        raw = response.read(1024 * 1024 + 1)
    if len(raw) > 1024 * 1024:
        raise ValueError("JUDGE_RESPONSE_TOO_LARGE")
    return json.loads(raw)


def run(directory: Path, base_url="http://127.0.0.1:8088/v1", timeout=20):
    if url_is_cloud(base_url) or type(timeout) not in (int, float) or not 0 < timeout <= 30:
        raise ValueError("JUDGE_LOCAL_BUDGET_REQUIRED")
    directory = directory.resolve(strict=True)
    run_id = "judge-clone-" + uuid.uuid4().hex
    output = {"run_id": run_id, "status": "NOT_VERIFIED", "live_db_written": False,
              "ts_utc": datetime.now(timezone.utc).isoformat(), "endpoint": base_url,
              "counts": {"accept": 0, "reject": 0, "review": 0}, "samples": []}
    try:
        models = _request(base_url + "/models", timeout=min(timeout, 5))
        record = models["data"][0]
        if record.get("owned_by") != "llamacpp" or not record.get("id"):
            raise ValueError("JUDGE_LOCAL_PROVENANCE_UNVERIFIED")
        output["model"] = record["id"]
        output["model_provenance"] = record
        output["model_provenance_sha256"] = hashlib.sha256(json.dumps(record, sort_keys=True).encode()).hexdigest()
        db = directory / (run_id + ".db")
        with db.open("xb"):
            pass
        output["clone_path"] = str(db)
        conn = sqlite3.connect(db)
        try:
            conn.execute("CREATE TABLE judge_evidence(id INTEGER PRIMARY KEY, expected, verdict, grounded, response_sha256)")
            for ident, (expected, evidence, claim) in enumerate(CASES, 1):
                prompt = ("Judge the claim strictly against the evidence. accept means directly supported, "
                          "reject means contradicted, review means not established. grounded=true only for accept. "
                          "Return JSON only with verdict (accept/reject/review), grounded (boolean), reason.\n"
                          + json.dumps({"evidence": evidence, "claim": claim}))
                tick = time.perf_counter()
                response = _request(base_url + "/chat/completions", {
                    "model": record["id"], "messages": [{"role": "user", "content": prompt}],
                    "temperature": 0, "max_tokens": 256, "stream": False,
                    "response_format": {"type": "json_object"},
                    "chat_template_kwargs": {"enable_thinking": False}}, timeout=timeout)
                text = response["choices"][0]["message"]["content"]
                verdict = json.loads(text)
                if (verdict.get("verdict") not in output["counts"] or type(verdict.get("grounded")) is not bool or
                        verdict["grounded"] != (verdict["verdict"] == "accept") or response.get("model") != record["id"]):
                    raise ValueError("JUDGE_VERDICT_OR_PROVENANCE_INVALID")
                sha = hashlib.sha256(text.encode()).hexdigest()
                conn.execute("INSERT INTO judge_evidence VALUES(?,?,?,?,?)",
                             (ident, expected, verdict["verdict"], verdict["grounded"], sha))
                conn.commit()
                output["counts"][verdict["verdict"]] += 1
                output["samples"].append({"id": ident, "expected": expected, **verdict,
                    "response_sha256": sha, "elapsed_seconds": time.perf_counter() - tick})
            output["status"] = "CLONE_INFERENCE_VERIFIED" if all(
                s["expected"] == s["verdict"] for s in output["samples"]) else "FAILED_EXPECTATION"
        finally:
            conn.close()
    except Exception as exc:
        output["error"] = type(exc).__name__ + ":" + str(exc)[:300]
    path = directory / (run_id + ".json")
    with path.open("x", encoding="utf-8") as handle:
        json.dump(output, handle, indent=2, allow_nan=False)
    output["evidence_path"] = str(path)
    return output