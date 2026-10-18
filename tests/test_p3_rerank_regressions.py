import hashlib
import http.client
import io
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
P3_BIN = ROOT / "qsleep" / "bin"
if str(P3_BIN) not in sys.path:
    sys.path.insert(0, str(P3_BIN))

import clm_qtask_rerank as rerank

# The URL QNight passes rank_qwen (the --model-url default). rank_qwen refuses a
# non-loopback target before dispatch, so a fixture must use the URL production uses.
LOCAL_URL = rerank.DEFAULT_URL


def _headers(values=()):
    # urllib hands HTTPError an HTTPMessage (case-insensitive, None when absent); a dict fakes neither.
    message = http.client.HTTPMessage()
    for name, value in dict(values).items():
        message[name] = value
    return message


class _Response:
    def __init__(self, content):
        self._payload = json.dumps({
            "choices": [{"message": {"content": content}}]
        }).encode("utf-8")

    def read(self):
        return self._payload


class _JobLog:
    def __init__(self):
        self.messages = []

    def log(self, message):
        self.messages.append(message)


def _query_entry(query, hits=1, query_sha256=None):
    return (json.dumps({
        "query": query,
        "hits": hits,
        "query_sha256": query_sha256 if query_sha256 is not None else hashlib.sha256(query.encode("utf-8")).hexdigest(),
    }) + "\n").encode("utf-8")


def test_candidates_raises_typed_error_for_fts_failure():
    conn = sqlite3.connect(":memory:")
    try:
        with pytest.raises(rerank.P3Error) as caught:
            rerank.candidates(conn, "alpha memory", 8)
    finally:
        conn.close()
    assert caught.value.error_name == "FTS_QUERY_FAILED"
    assert "FTS candidate query failed" in str(caught.value)


def test_rank_qwen_completes_partial_order_as_full_permutation(monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen", lambda _req, timeout: _Response("[2]"))
    frags = [
        (10, "first", "Z3", None),
        (11, "second", "Z3", None),
        (12, "third", "Z3", None),
    ]
    ranked = rerank.rank_qwen(LOCAL_URL, "query", frags)
    assert ranked == {12: 1, 10: 2, 11: 3}
    assert sorted(ranked.values()) == [1, 2, 3]


def test_rank_qwen_rejects_response_without_rank_array(monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen", lambda _req, timeout: _Response("not a ranking"))
    with pytest.raises(rerank.P3Error) as caught:
        rerank.rank_qwen(
            LOCAL_URL,
            "query",
            [(10, "first", "Z3", None), (11, "second", "Z3", None)],
        )
    assert caught.value.error_name == "GATEWAY_RESPONSE_INVALID"


def test_query_log_snapshot_is_bounded_pinned_and_recomputes_hash(tmp_path, monkeypatch):
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    qlog = ledger / "query_log.jsonl"
    prefix = _query_entry("discard-" + ("x" * 1200), query_sha256="wrong-prefix")
    q1 = _query_entry("alpha query", query_sha256="wrong-sha")
    q2 = _query_entry("beta query")
    original = prefix + q1 + q2
    qlog.write_bytes(original)
    late = _query_entry("late append")

    monkeypatch.setattr(rerank, "LEDGER", ledger)
    real_fstat = rerank.os.fstat
    appended = {"done": False}

    def fstat_then_append(fd):
        stat = real_fstat(fd)
        if not appended["done"]:
            appended["done"] = True
            with open(qlog, "ab") as writer:
                writer.write(late)
        return stat

    monkeypatch.setattr(rerank.os, "fstat", fstat_then_append)
    window = len(q1) + len(q2) + 20
    clusters, audit = rerank.load_query_clusters_snapshot("", 10, max_log_bytes=window)

    q1_sha = hashlib.sha256(b"alpha query").hexdigest()
    q2_sha = hashlib.sha256(b"beta query").hexdigest()
    late_sha = hashlib.sha256(b"late append").hexdigest()
    assert clusters == {q2_sha: "beta query", q1_sha: "alpha query"}
    assert late_sha not in clusters
    assert audit["watermark_bytes"] == len(original)
    assert audit["window_start_bytes"] > 0
    assert audit["scanned_lines"] == 2
    assert audit["hash_mismatches"] == 1
    assert audit["batch_id"].startswith("p3-")


def test_process_failure_preserves_existing_cache(monkeypatch):
    conn = sqlite3.connect(":memory:")
    rerank.ensure_cache(conn)
    cid = hashlib.sha256(b"alpha").hexdigest()
    conn.execute(
        "INSERT INTO rerank_cache(query_sha256,chunk_id,rank,created_at) VALUES(?,?,?,?)",
        (cid, 99, 1, "old"),
    )
    conn.commit()
    monkeypatch.setattr(
        rerank,
        "candidates",
        lambda _conn, _q, _n: [(10, "first", "Z3", None), (11, "second", "Z3", None)],
    )

    def fail_gateway(_url, _q, _frags):
        raise rerank.P3Error("GATEWAY_REQUEST_FAILED", "offline")

    monkeypatch.setattr(rerank, "rank_qwen", fail_gateway)
    job = _JobLog()
    process = rerank.make_process_fn("http://unused", {cid: "alpha"}, 8, job)
    try:
        with pytest.raises(rerank.P3Error):
            process(conn, cid)
        cached = conn.execute(
            "SELECT chunk_id, rank, created_at FROM rerank_cache WHERE query_sha256=?",
            (cid,),
        ).fetchall()
    finally:
        conn.close()
    assert cached == [(99, 1, "old")]
    assert any("offline" in message for message in job.messages)


def test_main_reports_structured_failure_and_nonzero(monkeypatch, capsys):
    state = {}

    class FakeJob:
        def __init__(self, job, db):
            state["job"] = job
            state["db"] = db

        def run_clusters(self, _clusters, _process, track_processed):
            assert track_processed is False
            raise rerank.P3Error("FTS_QUERY_FAILED", "broken fts")

        def set_progress(self, progress):
            state["progress"] = progress

        def cleanup(self, release_after=False):
            state["cleanup"] = release_after

    cid = hashlib.sha256(b"alpha").hexdigest()
    monkeypatch.setattr(rerank, "other_job_running", lambda _job: None)
    monkeypatch.setattr(
        rerank,
        "load_query_clusters_snapshot",
        lambda *_args, **_kwargs: ({cid: "alpha"}, {"batch_id": "p3-test"}),
    )
    monkeypatch.setattr(rerank, "QNightJob", FakeJob)
    monkeypatch.setattr(sys, "argv", ["clm_qtask_rerank.py", "--db", "unused.db"])

    assert rerank.main() == 1
    payload = json.loads(capsys.readouterr().out.strip())
    assert payload["ok"] is False
    assert payload["error_name"] == "FTS_QUERY_FAILED"
    assert payload["query_snapshot"]["batch_id"] == "p3-test"
    assert state["progress"]["running"] is False
    assert state["progress"]["finished"] is False
    assert state["progress"]["failed"] is True
    assert state["cleanup"] is False


# --- Bounded retry tests for terminal 401 and bounded 429/5xx ---

def _make_success_response():
    """Create a fake successful response for rank_qwen."""
    payload = {
        "choices": [{
            "message": {
                "content": "[0, 1, 2]"
            }
        }]
    }
    return io.BytesIO(json.dumps(payload).encode("utf-8"))


@pytest.mark.parametrize("status", [429, 500, 503])
def test_rank_qwen_retries_transient_http_then_succeeds(monkeypatch, status):
    """WHY: 429/5xx can recover without changing credentials; 401 cannot."""
    calls = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 3:
            raise urllib.error.HTTPError(
                url="http://test",
                code=status,
                msg="transient",
                hdrs=_headers(),
                fp=None
            )
        return _make_success_response()

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", lambda x: None)

    frags = [
        (10, "first", "Z3", None),
        (11, "second", "Z3", None),
        (12, "third", "Z3", None),
    ]
    ranked = rerank.rank_qwen(LOCAL_URL, "query", frags)

    assert ranked is not None
    assert len(calls) == 3
    assert sorted(ranked.values()) == [1, 2, 3]


@pytest.mark.parametrize("status", [400, 401, 403])
def test_rank_qwen_does_not_retry_client_errors(monkeypatch, status):
    """WHY: terminal client errors cannot recover by resending the same request."""
    calls = []
    monkeypatch.setattr(time, "sleep", lambda _delay: None)

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        raise urllib.error.HTTPError(
            url="http://test",
            code=status,
            msg="client error",
            hdrs=_headers(),
            fp=None
        )

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)

    with pytest.raises(rerank.P3Error) as exc_info:
        rerank.rank_qwen(
            LOCAL_URL,
            "query",
            [(10, "first", "Z3", None), (11, "second", "Z3", None)],
        )

    assert exc_info.value.error_name == "GATEWAY_REQUEST_FAILED"
    assert len(calls) == 1


def test_rank_qwen_persistent_401_eventually_raises(monkeypatch):
    """WHY: unchanged credentials cannot recover from 401, even with Retry-After."""
    calls, sleeps = [], []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        raise urllib.error.HTTPError(
            url="http://test",
            code=401,
            msg="unauthorized",
            hdrs=_headers({"Retry-After": "60"}),
            fp=None
        )

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", sleeps.append)

    with pytest.raises(rerank.P3Error) as exc_info:
        rerank.rank_qwen(
            LOCAL_URL,
            "query",
            [(10, "first", "Z3", None), (11, "second", "Z3", None)],
        )

    assert exc_info.value.error_name == "GATEWAY_REQUEST_FAILED"
    assert len(calls) == 1
    assert sleeps == []
    assert "HTTP 401" in str(exc_info.value)


def test_rank_qwen_respects_retry_after_header(monkeypatch):
    """Retry-After header should be respected (clamped to 0-60 seconds)."""
    calls = []
    sleeps = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 2:
            raise urllib.error.HTTPError(
                url="http://test",
                code=429,
                msg="rate limited",
                hdrs=_headers({"Retry-After": "7"}),
                fp=None
            )
        return _make_success_response()

    def mock_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", mock_sleep)

    frags = [
        (10, "first", "Z3", None),
        (11, "second", "Z3", None),
        (12, "third", "Z3", None),
    ]
    ranked = rerank.rank_qwen(LOCAL_URL, "query", frags)

    assert ranked is not None
    assert len(calls) == 2
    assert len(sleeps) == 1
    assert sleeps[0] == 7.0


def test_rank_qwen_retry_after_clamped_to_60(monkeypatch):
    """Retry-After values > 60 should be clamped to 60 seconds."""
    calls = []
    sleeps = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 2:
            raise urllib.error.HTTPError(
                url="http://test",
                code=429,
                msg="rate limited",
                hdrs=_headers({"Retry-After": "120"}),
                fp=None
            )
        return _make_success_response()

    def mock_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", mock_sleep)

    frags = [
        (10, "first", "Z3", None),
        (11, "second", "Z3", None),
        (12, "third", "Z3", None),
    ]
    ranked = rerank.rank_qwen(LOCAL_URL, "query", frags)

    assert ranked is not None
    assert len(sleeps) == 1
    assert sleeps[0] == 60.0


def test_rank_qwen_retry_after_invalid_falls_back(monkeypatch):
    """Invalid Retry-After (non-numeric) should fall back to exponential backoff."""
    calls = []
    sleeps = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 2:
            raise urllib.error.HTTPError(
                url="http://test",
                code=429,
                msg="rate limited",
                hdrs=_headers({"Retry-After": "invalid"}),
                fp=None
            )
        return _make_success_response()

    def mock_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", mock_sleep)

    frags = [
        (10, "first", "Z3", None),
        (11, "second", "Z3", None),
        (12, "third", "Z3", None),
    ]
    ranked = rerank.rank_qwen(LOCAL_URL, "query", frags)

    assert ranked is not None
    assert len(sleeps) == 1
    # First retry uses min(12, 3 * (0 + 1)) = 3.0
    assert sleeps[0] == 3.0


def test_rank_qwen_refuses_nonlocal_url_before_any_request(monkeypatch):
    def no_dispatch(*_args, **_kwargs):
        raise AssertionError("request sent to a non-local target")

    monkeypatch.setattr(urllib.request, "urlopen", no_dispatch)
    with pytest.raises(RuntimeError, match="CLOUD_NOT_ALLOWED_FOR_PIPELINE"):
        rerank.rank_qwen("http://gateway.invalid", "query",
                         [(10, "first", "Z3", None), (11, "second", "Z3", None)])
