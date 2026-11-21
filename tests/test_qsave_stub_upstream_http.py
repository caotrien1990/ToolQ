from __future__ import annotations

import json
import queue
import re
import subprocess
import sys
import threading
import urllib.request
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
STUB = ROOT / "tests" / "qsave_stub_upstream.py"
DEFUNDABLE = b"\x00\xff this is not utf-8 and not json"


def _readline_with_timeout(stream, timeout):
    result = queue.Queue(maxsize=1)

    def read_line():
        result.put(stream.readline())

    threading.Thread(target=read_line, daemon=True).start()
    try:
        return result.get(timeout=timeout)
    except queue.Empty as exc:
        raise AssertionError(f"stub did not announce SERVING within {timeout}s") from exc


def _request(port, method, body=None):
    data = None if body is None else json.dumps(body).encode("utf-8")
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/v2/provider/config",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data is not None else {},
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        return response.status, response.read()


def test_http_stub_serves_dom_check_shape():
    with subprocess.Popen(
        [sys.executable, str(STUB), "--port", "0"],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        text=True,
    ) as process:
        try:
            assert process.stdout is not None
            line = _readline_with_timeout(process.stdout, 15)
            match = re.fullmatch(r"SERVING 127\.0\.0\.1:(\d+)\n", line)
            assert match is not None, f"unexpected serving announcement: {line!r}"
            port = int(match.group(1))
            assert port != 8092

            assert _request(port, "PUT", {"provider": "fixture"}) == (200, DEFUNDABLE)
            assert _request(port, "GET") == (200, DEFUNDABLE)
            assert _request(port, "PUT", {"provider": "fixture", "again": True}) == (200, DEFUNDABLE)
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
