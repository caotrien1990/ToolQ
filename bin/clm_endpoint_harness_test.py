"""AC14 endpoint harness for clm-librarian-api (Q). Stdlib unittest only.

Live requests require both ``--live`` and ``--target HOST:PORT``. Potentially
mutating rejection probes additionally require ``--include-mutating``. Results
use a unique output path and exclusive creation so an existing baseline is never
overwritten.
"""
from __future__ import annotations

import argparse
import http.client
import json
import tempfile
import time
import unittest
import uuid
from pathlib import Path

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


def _parse_target(value: str) -> tuple[str, int]:
    host, separator, raw_port = value.rpartition(":")
    if (
        not separator
        or not host
        or not raw_port.isdigit()
        or ":" in host
        or any(char.isspace() or char in "/?#@\\" for char in host)
    ):
        raise ValueError("target must be HOST:PORT")
    port = int(raw_port)
    if not 1 <= port <= 65535:
        raise ValueError("target port must be between 1 and 65535")
    return host, port


def _parse_config(argv=None):
    parser = argparse.ArgumentParser(description="Run the AC14 endpoint harness")
    parser.add_argument("--live", action="store_true", help="allow HTTP requests to the explicit target")
    parser.add_argument("--target", metavar="HOST:PORT", help="explicit HTTP target; required with --live")
    parser.add_argument(
        "--include-mutating",
        action="store_true",
        help="also run invalid-payload probes against potentially mutating endpoints",
    )
    parser.add_argument("--output", type=Path, help="new baseline file; existing files are refused")
    args = parser.parse_args(argv)

    if args.live != bool(args.target):
        parser.error("--live and --target HOST:PORT must be provided together")
    if args.include_mutating and not args.live:
        parser.error("--include-mutating requires --live and --target HOST:PORT")
    if args.output is not None and not args.live:
        parser.error("--output requires --live and --target HOST:PORT")
    if not args.live:
        return None

    try:
        host, port = _parse_target(args.target)
    except ValueError as error:
        parser.error(str(error))
    output = args.output or (
        Path(tempfile.gettempdir()) / "toolq-harness" / f"harness_results_{uuid.uuid4().hex}.json"
    )
    if output.exists():
        parser.error(f"refusing to overwrite existing output: {output}")
    if output.parent.exists() and not output.parent.is_dir():
        parser.error(f"output parent is not a directory: {output.parent}")
    return {"host": host, "port": port, "include_mutating": args.include_mutating, "output": output}


def _request(config, method, path, body):
    conn = http.client.HTTPConnection(config["host"], config["port"], timeout=TIMEOUT)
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
    except Exception as error:
        latency = (time.perf_counter() - t0) * 1000.0
        return -1, b"", None, latency, str(error)
    finally:
        conn.close()
    latency = (time.perf_counter() - t0) * 1000.0
    parsed = None
    if raw:
        try:
            parsed = json.loads(raw.decode("utf-8", errors="replace"))
        except Exception:
            parsed = None
    return status, raw, parsed, latency, None


def _ok_of(parsed):
    return parsed.get("ok") if isinstance(parsed, dict) else None


def _write_baseline(handle, baseline: dict) -> None:
    json.dump(baseline, handle, indent=2)
    handle.write("\n")


class QEndpointHarness(unittest.TestCase):
    # Annotated: an unannotated `= None` makes pyright infer type None, so
    # every subscript below and main()'s assignment are static errors.
    run_config: dict | None = None
    results = []

    @classmethod
    def setUpClass(cls):
        cls.results = []
        if cls.run_config is None:
            raise unittest.SkipTest("live harness requires --live --target HOST:PORT")

    def test_safe_readonly(self):
        for method, path, body, expected_status, expected_key, expect_json in SAFE_READONLY:
            with self.subTest(path=path):
                status, raw, parsed, latency, error = _request(self.run_config, method, path, body)
                ok = _ok_of(parsed)
                status_ok = status == expected_status
                shape_ok = True
                if expect_json:
                    shape_ok = isinstance(parsed, dict) and (expected_key is None or expected_key in parsed)
                passed = status_ok and shape_ok and error is None
                self.results.append(
                    {
                        "path": path,
                        "method": method,
                        "klass": "SAFE-READONLY",
                        "status": status,
                        "ok": ok,
                        "latency_ms": round(latency, 2),
                        "status_ok": status_ok,
                        "shape_ok": shape_ok,
                        "error": error,
                        "passed": passed,
                    }
                )
                self.assertTrue(
                    passed,
                    "SAFE-READONLY %s %s status=%s(want %s) ok=%s shape_ok=%s err=%s"
                    % (method, path, status, expected_status, ok, shape_ok, error),
                )

    def test_mutating_reject(self):
        config = self.run_config
        # Narrowed, and a missing config skips for the same reason setUpClass
        # does: without --live there is no target to probe.
        if config is None or not config["include_mutating"]:
            self.skipTest("mutating probes require --include-mutating")
        for method, path, body in MUTATING_PROBE:
            with self.subTest(path=path):
                status, raw, parsed, latency, error = _request(self.run_config, method, path, body)
                ok = _ok_of(parsed)
                is_json = isinstance(parsed, dict)
                rejected = (400 <= status < 500) or (status == 200 and ok is False)
                passed = rejected and is_json and error is None
                self.results.append(
                    {
                        "path": path,
                        "method": method,
                        "klass": "MUTATING",
                        "status": status,
                        "ok": ok,
                        "latency_ms": round(latency, 2),
                        "rejected": rejected,
                        "shape_ok": is_json,
                        "error": error,
                        "passed": passed,
                    }
                )
                self.assertTrue(
                    passed,
                    "MUTATING %s %s NOT rejected: status=%s ok=%s err=%s" % (method, path, status, ok, error),
                )

    @classmethod
    def tearDownClass(cls):
        config = cls.run_config
        if config is None:
            return
        probed = len(cls.results)
        passed = sum(1 for record in cls.results if record["passed"])
        if not config["include_mutating"]:
            for method, path, _body in MUTATING_PROBE:
                cls.results.append(
                    {
                        "path": path,
                        "method": method,
                        "klass": "MUTATING",
                        "status": None,
                        "ok": None,
                        "latency_ms": None,
                        "skipped": True,
                        "reason": "requires --include-mutating",
                        "passed": None,
                    }
                )
        for method, path, reason in UNKNOWN_SKIP:
            cls.results.append(
                {
                    "path": path,
                    "method": method,
                    "klass": "UNKNOWN",
                    "status": None,
                    "ok": None,
                    "latency_ms": None,
                    "skipped": True,
                    "reason": reason,
                    "passed": None,
                }
            )
        skipped = sum(1 for record in cls.results if record.get("skipped"))
        latencies = sorted(record["latency_ms"] for record in cls.results if record["latency_ms"] is not None)

        def percentile(percent):
            if not latencies:
                return 0.0
            index = max(0, min(len(latencies) - 1, int(round((percent / 100.0) * (len(latencies) - 1)))))
            return latencies[index]

        baseline = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "q_process": "post-slices-1-3",
            "endpoints": cls.results,
            "totals": {"probed": probed, "passed": passed, "skipped": skipped},
            "latency": {"p50_ms": round(percentile(50), 2), "p95_ms": round(percentile(95), 2)},
        }
        _write_baseline(config["output_handle"], baseline)
        failures = [record for record in cls.results if record["passed"] is False]
        print("\n==== HARNESS BASELINE ====")
        print(
            json.dumps(
                {
                    "probed": probed,
                    "passed": passed,
                    "skipped": skipped,
                    "p50_ms": baseline["latency"]["p50_ms"],
                    "p95_ms": baseline["latency"]["p95_ms"],
                    "failed": [
                        {
                            "path": record["path"],
                            "method": record["method"],
                            "status": record["status"],
                            "ok": record["ok"],
                            "error": record.get("error"),
                        }
                        for record in failures
                    ],
                },
                indent=2,
            )
        )
        print("RESULTS_OUT=" + str(config["output"]))


def main(argv=None) -> int:
    config = _parse_config(argv)
    previous_config = QEndpointHarness.run_config
    output_handle = None
    try:
        if config is not None:
            output = config["output"]
            output.parent.mkdir(parents=True, exist_ok=True)
            output_handle = output.open("x", encoding="utf-8")
            config = dict(config, output_handle=output_handle)
        QEndpointHarness.run_config = config
        suite = unittest.defaultTestLoader.loadTestsFromTestCase(QEndpointHarness)
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        return 0 if result.wasSuccessful() else 1
    finally:
        QEndpointHarness.run_config = previous_config
        if output_handle is not None:
            output_handle.close()


if __name__ == "__main__":
    raise SystemExit(main())
