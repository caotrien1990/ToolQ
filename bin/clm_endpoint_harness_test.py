"""AC14 endpoint harness for clm-librarian-api (Q). Stdlib unittest only.
SAFE-READONLY endpoints -> minimal valid request; assert status+JSON+shape; record latency.
MUTATING endpoints -> intentionally-invalid payload; assert structured rejection (4xx / ok:false), NO mutation.
UNKNOWN state-toggle endpoints -> skipped to protect the live restarted Q process.
Writes baseline JSON to RESULTS_OUT. Runnable: python clm_endpoint_harness_test.py
"""
import http.client
import json
import time
import unittest

BASE_HOST = "127.0.0.1"
BASE_PORT = 8082
RESULTS_OUT = r"C:\Users\ADMIN\AppData\Local\Temp\opencode\harness_results.json"
TIMEOUT = 15.0

# (method, path, body, expected_status, expected_top_key or None, expect_json)
SAFE_READONLY = [
    ("GET", "/", None, 200, None, False),
    ("GET", "/zones", None, 302, None, False),
    ("GET", "/ui/zones", None, 200, "ok", True),
    ("GET", "/ui/watched", None, 200, "ok", True),
    ("GET", "/health", None, 200, "ok", True),
    ("GET", "/service_health", None, 200, "services", True),
    ("GET", "/help", None, 200, "endpoints", True),
    ("GET", "/ingest_status?job_id=", None, 200, "ok", True),
    ("GET", "/zone/list", None, 200, "ok", True),
    ("POST", "/pre_search", {"prompt": "zone"}, 200, "result", True),
    ("POST", "/query", {"q": "zone"}, 200, "result", True),
    ("POST", "/machine_cluster_report", {}, 200, "ok", True),
    ("POST", "/candidate_queue_preview", {}, 200, "ok", True),
    ("POST", "/browse", {"path": ""}, 200, "ok", True),
    ("POST", "/review_list", {}, 200, "ok", True),
    ("POST", "/ops_mode_status", {}, 200, "ok", True),
    ("POST", "/ingest_status", {"job_id": ""}, 200, "ok", True),
    ("POST", "/ops_progress", {}, 200, "ok", True),
    ("POST", "/filter_preview", {"q": "zone"}, 200, "ok", True),
    ("POST", "/qjobs/status", {}, 200, "ok", True),
    ("POST", "/qjobs/finals", {}, 200, "ok", True),
    ("POST", "/qjobs/finals_view", {}, 200, "ok", True),
]

# (method, path, invalid_body) -- invalid payload -> expect structured rejection, NO mutation
MUTATING_PROBE = [
    ("POST", "/qwen_feedback", {}),                 # missing feedback fields -> reject, no write
    ("POST", "/librarian_adjudication", {}),        # missing fields -> candidate_only/read_only reject
    ("POST", "/capture", {}),                       # missing capture content -> reject, no capture
    ("POST", "/ingest_path", {}),                   # missing path -> reject, no ingest enqueue
    ("POST", "/review_ingest", {}),                 # missing review id -> reject, no stage
    ("POST", "/review_apply", {}),                  # missing review id -> reject, no apply
    ("POST", "/review_reject", {}),                 # missing review id -> reject, no reject
    ("POST", "/ops_set_mode", {"mode": "__PROBE_INVALID__"}),  # invalid mode value -> reject, no mode change
    ("POST", "/filter_delete", {}),                 # missing selector -> reject, no soft-delete
    ("POST", "/filter_undo", {}),                   # missing event_id -> reject, no restore
    ("POST", "/filter_purge", {}),                  # missing confirm=PURGE -> reject, no physical purge
    ("POST", "/qjobs/run", {}),                     # missing job spec -> reject, no job run
    ("POST", "/qjobs/run_qnight", {}),              # missing spec -> reject, no job run
    ("POST", "/zone/create", {}),                   # missing zone name -> reject, no create
    ("POST", "/zone/delete", {}),                   # missing zone id -> reject, no delete
    ("POST", "/zone/watch", {}),                    # missing zone id -> reject, no watch change
    ("POST", "/clear_zone", {}),                    # missing zone id -> reject, no clear
]

# (method, path, skip_reason) -- state-toggle/bulk ops: invalid payload may still mutate live Q
UNKNOWN_SKIP = [
    ("POST", "/ops_qsleep", "state-toggle: empty payload may sleep live queue"),
    ("POST", "/ops_qwake", "state-toggle: empty payload may wake live queue"),
    ("POST", "/ops_bm25", "index-rebuild: empty payload may rebuild BM25 index"),
    ("POST", "/ops_qpause", "state-toggle: empty payload may pause live queue"),
    ("POST", "/qjobs/pause", "state-toggle: empty payload may pause jobs"),
    ("POST", "/qjobs/resume", "state-toggle: empty payload may resume jobs"),
    ("POST", "/qjobs/apply_all", "bulk-apply: empty payload may apply all finals"),
]


def _request(method, path, body):
    conn = http.client.HTTPConnection(BASE_HOST, BASE_PORT, timeout=TIMEOUT)
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    t0 = time.perf_counter()
    try:
        conn.request(method, path, body=data, headers=headers)
        resp = conn.getresponse()
        status = resp.status
        raw = resp.read()
    except Exception as e:
        latency = (time.perf_counter() - t0) * 1000.0
        conn.close()
        return -1, b"", None, latency, str(e)
    latency = (time.perf_counter() - t0) * 1000.0
    conn.close()
    parsed = None
    if raw:
        try:
            parsed = json.loads(raw.decode("utf-8", errors="replace"))
        except Exception:
            parsed = None
    return status, raw, parsed, latency, None


def _ok_of(parsed):
    return parsed.get("ok") if isinstance(parsed, dict) else None


class QEndpointHarness(unittest.TestCase):
    results = []

    @classmethod
    def setUpClass(cls):
        cls.results = []

    def test_safe_readonly(self):
        for method, path, body, es, ek, isj in SAFE_READONLY:
            with self.subTest(path=path):
                status, raw, parsed, lat, err = _request(method, path, body)
                ok = _ok_of(parsed)
                status_ok = (status == es)
                shape_ok = True
                if isj:
                    shape_ok = isinstance(parsed, dict) and (ek is None or ek in parsed)
                passed = status_ok and shape_ok and err is None
                self.results.append({
                    "path": path, "method": method, "klass": "SAFE-READONLY",
                    "status": status, "ok": ok, "latency_ms": round(lat, 2),
                    "status_ok": status_ok, "shape_ok": shape_ok,
                    "error": err, "passed": passed,
                })
                self.assertTrue(passed, "SAFE-READONLY %s %s status=%s(want %s) ok=%s shape_ok=%s err=%s" % (method, path, status, es, ok, shape_ok, err))

    def test_mutating_reject(self):
        for method, path, body in MUTATING_PROBE:
            with self.subTest(path=path):
                status, raw, parsed, lat, err = _request(method, path, body)
                ok = _ok_of(parsed)
                is_json = isinstance(parsed, dict)
                rejected = (400 <= status < 500) or (status == 200 and ok is False)
                passed = rejected and is_json and err is None
                self.results.append({
                    "path": path, "method": method, "klass": "MUTATING",
                    "status": status, "ok": ok, "latency_ms": round(lat, 2),
                    "rejected": rejected, "shape_ok": is_json,
                    "error": err, "passed": passed,
                })
                self.assertTrue(passed, "MUTATING %s %s NOT rejected: status=%s ok=%s err=%s" % (method, path, status, ok, err))

    @classmethod
    def tearDownClass(cls):
        probed = len(cls.results)
        passed = sum(1 for r in cls.results if r["passed"])
        for method, path, reason in UNKNOWN_SKIP:
            cls.results.append({
                "path": path, "method": method, "klass": "UNKNOWN",
                "status": None, "ok": None, "latency_ms": None,
                "skipped": True, "reason": reason, "passed": None,
            })
        skipped = len(UNKNOWN_SKIP)
        lats = sorted(r["latency_ms"] for r in cls.results if r["latency_ms"] is not None)

        def pct(p):
            if not lats:
                return 0.0
            k = max(0, min(len(lats) - 1, int(round((p / 100.0) * (len(lats) - 1)))))
            return lats[k]

        baseline = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "q_process": "post-slices-1-3",
            "endpoints": cls.results,
            "totals": {"probed": probed, "passed": passed, "skipped": skipped},
            "latency": {"p50_ms": round(pct(50), 2), "p95_ms": round(pct(95), 2)},
        }
        with open(RESULTS_OUT, "w", encoding="utf-8") as f:
            json.dump(baseline, f, indent=2)
        fails = [r for r in cls.results if r["passed"] is False]
        print("\n==== HARNESS BASELINE ====")
        print(json.dumps({"probed": probed, "passed": passed, "skipped": skipped,
                          "p50_ms": baseline["latency"]["p50_ms"],
                          "p95_ms": baseline["latency"]["p95_ms"],
                          "failed": [{"path": r["path"], "method": r["method"], "status": r["status"],
                                      "ok": r["ok"], "error": r.get("error")}
                                     for r in fails]}, indent=2))
        print("RESULTS_OUT=" + RESULTS_OUT)


if __name__ == "__main__":
    unittest.main(verbosity=2)
