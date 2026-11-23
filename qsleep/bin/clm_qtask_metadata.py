#!/usr/bin/env python3
"""P1 metadata-enrich (T6: loop-per-cluster + file-final via QNightJob).
candidate_only -> review_queue (metadata_enrich). Cluster = id-bucket on dat (pid//BUCKET).
Apply that su do /review_apply (3-tang propagation). Usage:
python clm_qtask_metadata.py [--limit N] [--db PATH] [--model-url URL] [--release-after]
"""
import argparse
import hashlib
import json
import math
import os
from contextlib import closing
from dataclasses import dataclass
import re
import sqlite3
import sys
import time
import urllib.error as _ue
import urllib.request as _u
from datetime import datetime, timezone
from pathlib import Path


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)  # type: ignore[union-attr]
    except Exception:
        pass


_configure_stdout()
_INSTALL_ROOT = Path(__file__).resolve().parents[2]
HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or _INSTALL_ROOT)
sys.path.insert(0, str(_INSTALL_ROOT / "bin"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from _qbackend_shim import CloudNotAllowedForPipeline, require_local  # noqa: E402
from clm_qnight_common import (DEFAULT_DB, DEFAULT_URL, QNightJob, QNightYielded,  # noqa: E402
                               other_job_running, qpause_requested)
from _qnight_budget import call_budget, stopped_by_cap  # noqa: E402

BUCKET = 100
SUBJECTS = ("general-session-memory", "clau-mem/librarian", "assistant-response-capture",
            "[A]/council", "workflow-loop-guardrails", "rawcut", "mcp-config",
            "frontend/design", "bugfix/debug")
# FixQ-2807-B: prompt từng chứa placeholder literal "<cat1>"/"<cat2>" trong OUTPUT
# JSON — model copy nguyên placeholder thay vì chọn category thật. Đổi sang mô tả
# rõ ràng, không chứa chuỗi placeholder nào model có thể bắt chước.
PROMPT = (
    "You enrich memory-note metadata. Your ENTIRE reply must be ONE JSON object. "
    "Do NOT think, do NOT explain, do NOT write any text before or after the JSON.\n"
    "Categories: " + ", ".join(SUBJECTS) + "\n"
    "INPUT subject(old): {subject}\nPoint: {point}\nEvidence: {ev}\nOld tags: {tags}\n"
    "OUTPUT JSON shape: {{\"subjects\": [two strings], \"tags\": [keywords], \"aliases\": [], \"confidence\": 0.5}}\n"
    "Rules: subjects = EXACTLY 2 strings copied VERBATIM from Categories above, "
    "first=most specific. NEVER output placeholder text or example text as subjects. "
    "tags=2-8 short keywords (code/tool/table/error names in English). "
    "aliases=0-2 alt phrasings. confidence float 0.5-0.95 by clarity/specificity/factual density."
)
# STAB_T3 (2026-08-05): when the FIRST reply cannot be reduced to a usable JSON
# object (deepseek/mimo reasoning trace cut mid-string by max_tokens, no
# balanced-brace JSON at all, or every decoded subject lands outside SUBJECTS),
# retry with a stricter prompt that strips every thinking escape hatch. Kept
# separate from PROMPT so the happy-path request body stays byte-identical.
RETRY_PROMPT = (
    "You enrich memory-note metadata. CRITICAL: reply with ONE RAW JSON OBJECT ONLY. "
    "NO reasoning. NO chain-of-thought. NO thinking. NO markdown fence (```). "
    "NO prose before or after. NO commentary. The FIRST character of your reply MUST "
    "be '{{' and the LAST character MUST be '}}'.\n"
    "Categories: " + ", ".join(SUBJECTS) + "\n"
    "INPUT subject(old): {subject}\nPoint: {point}\nEvidence: {ev}\nOld tags: {tags}\n"
    "OUTPUT JSON shape: {{\"subjects\": [two strings], \"tags\": [keywords], \"aliases\": [], \"confidence\": 0.5}}\n"
    "Rules: subjects = EXACTLY 2 strings copied VERBATIM from Categories above, "
    "first=most specific. NEVER output placeholder text or example text as subjects. "
    "tags=2-8 short keywords (code/tool/table/error names in English). "
    "aliases=0-2 alt phrasings. confidence float 0.5-0.95 by clarity/specificity/factual density."
)


def _model_request(model, backend):
    headers = {"Content-Type": "application/json"}
    if backend in ("api", "cli"):
        headers["X-QGen-Backend"] = backend
        headers["X-QGen-Target"] = "qnight"
    # API resolves the model from X-QGen-Target. CLI still requires the
    # explicit model header because the gateway CLI branch does not use target slots.
    if backend != 'api' and model and model != 'q':
        headers['X-QGen-Model'] = model
    return headers


class ParseFailure(Exception):
    """Typed parse failure: enrich_one exhausted its parse retries.

    Carries diagnostics; the message is the DEC-E5 failure string.
    """

    error_class = "parse_failure"

    def __init__(self, diagnostics):
        self.diagnostics = diagnostics
        super().__init__("parse_failure: %s" % diagnostics.get("error_excerpt", ""))

class SupersedeSeqExhausted(Exception):
    """Typed supersede failure: 3 seq attempts all collided (S14, DEC-C29).

    Carries a stats fragment (the cluster counters at the raise site) as
    ``.stats``; the message carries ``supersede_seq_exhausted`` + the
    attempt count, operator-visible via main()'s flattening.
    """

    def __init__(self, message, stats):
        self.stats = stats
        super().__init__(message)


@dataclass(frozen=True)
class ParkVerdict:
    """SC-2: the producer-typed park verdict (defined S10, consumed S12/S14)."""

    kind: str
    digest_inputs: dict
    error_excerpt: str
    deciding_cluster: str

    def __post_init__(self):
        if self.kind not in ("parse_failure", "same_digest"):
            raise ValueError("unknown ParkVerdict kind: %r" % (self.kind,))


# Parser/prompt version inputs for park digests (S12) and the pending-clause
# arm (S12): bump PARSER_VERSION on any _parse_enrich_json/diagnostics change
# or SUBJECTS change; bump PROMPT_OR_SCHEMA_VERSION on any prompt-template /
# expected-schema change or RETRY_PROMPT change. A bump releases ALL parks.
PARSER_VERSION = 1
PROMPT_OR_SCHEMA_VERSION = 1
# S12: park payload schema version + retry ladder. The clause arm keys
# expiry off the 3 version inputs above, not PARK_VERSION; it versions
# the payload shape (DEC-C13 validates it). Attempts 1-2 exclude for 6h
# from the FIRST park; attempts >= 3 exclude permanently (WS2 precedent:
# now + 10 * 365 * 86400, runner:849). v1 = post-S11 parser baseline: no
# parks exist before S12, so S11's parser change needed no bump.
PARK_VERSION = 1
PARK_RETRY_SECONDS = 21600
PARK_PERMANENT_SECONDS = 10 * 365 * 86400


def _effective_model():
    """The model fingerprint expression, shared by _post_chat and park digests."""
    return os.environ.get("QNIGHT_MODEL", "").strip() or "q"


def _is_valid_park_payload(payload, pid):
    """DEC-C13 fail-closed predicate for an existing park row payload.

    Valid = dict + every field present with the decided type/range.
    Anything else is malformed: the re-park procedure REPLACES it with a
    fresh payload (attempts=1) and a loud log, never blocks on it.
    """
    if not isinstance(payload, dict):
        return False
    if payload.get("park_version") != PARK_VERSION:
        return False
    if payload.get("target_table") != "distilled_points":
        return False
    target_id = payload.get("target_id")
    if isinstance(target_id, bool) or not isinstance(target_id, int) or target_id != pid:
        return False
    digest = payload.get("digest")
    if (not isinstance(digest, str) or len(digest) != 64
            or any(ch not in "0123456789abcdef" for ch in digest)):
        return False
    for key in ("parser_version", "prompt_or_schema_version"):
        value = payload.get(key)
        if isinstance(value, bool) or not isinstance(value, int):
            return False
    if not isinstance(payload.get("model_fingerprint"), str):
        return False
    attempts = payload.get("attempts")
    if isinstance(attempts, bool) or not isinstance(attempts, int) or not 1 <= attempts <= 3:
        return False
    for key in ("retry_at", "first_parked_at"):
        value = payload.get(key)
        if (isinstance(value, bool) or not isinstance(value, (int, float))
                or not math.isfinite(value) or value < 0):
            return False
    if not isinstance(payload.get("cause"), str):
        return False
    if not isinstance(payload.get("error_excerpt"), str):
        return False
    if payload.get("actor") != "metadata_worker":
        return False
    if not isinstance(payload.get("deciding_cluster"), str):
        return False
    return True


def park_point(conn, pid, verdict):
    """Durable metadata point park (S12, SC-2 consumer contract).

    Writes or refreshes the park row for pid in review_queue, with an
    immediate commit (receipt-before-skip): the row COMMITS before the
    point is skipped in run accounting. A failed park write RAISES
    loudly; the caller must not swallow it. The digest gates row
    identity: same digest = UPDATE, different digest = loud failure.
    """
    from clm_lib.writer_admission import WriterBusy
    row = conn.execute("SELECT point FROM distilled_points WHERE id=?", (pid,)).fetchone()
    if row is None:
        raise RuntimeError("metadata_point_park: no distilled_points row for id=%s" % pid)
    point_text = row[0]
    if not isinstance(point_text, str):
        raise RuntimeError("metadata_point_park: point is not text for id=%s" % pid)
    digest_inputs = verdict.digest_inputs
    digest = hashlib.sha256(json.dumps({
        "park_version": PARK_VERSION,
        "point_text_sha256": hashlib.sha256(point_text.encode("utf-8")).hexdigest(),
        "parser_version": digest_inputs["parser_version"],
        "prompt_or_schema_version": digest_inputs["prompt_or_schema_version"],
        "model_fingerprint": digest_inputs["model_fingerprint"],
    }, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()
    qid = "metadata_park__dp_%s__%s" % (pid, digest[:8])
    now = int(time.time())
    payload = {"park_version": PARK_VERSION, "target_table": "distilled_points",
               "target_id": pid, "digest": digest,
               "parser_version": digest_inputs["parser_version"],
               "prompt_or_schema_version": digest_inputs["prompt_or_schema_version"],
               "model_fingerprint": digest_inputs["model_fingerprint"],
               "attempts": 1, "first_parked_at": now,
               "retry_at": now + PARK_RETRY_SECONDS,
               "cause": verdict.kind, "error_excerpt": verdict.error_excerpt[:400],
               "actor": "metadata_worker", "deciding_cluster": verdict.deciding_cluster}
    existing = conn.execute(
        "SELECT payload_json FROM review_queue WHERE queue_id=?", (qid,)).fetchone()
    if existing is None:
        statement = ("INSERT INTO review_queue(queue_id,cluster_id,candidate_type,"
                     "payload_json,source_refs_json,status,ingested_at) "
                     "VALUES(?,?,?,?,?,'parked',?)")
        params = (qid, "metadata_enrich", "metadata_enrich",
                  json.dumps(payload, ensure_ascii=False),
                  json.dumps({"park": True, "verdict_producer": "metadata_worker"}),
                  datetime.now(timezone.utc).isoformat())
    else:
        try:
            stored = json.loads(existing[0])
        except (TypeError, ValueError):
            stored = None
        if stored is None or not _is_valid_park_payload(stored, pid):
            print("metadata_point_park: malformed park payload replaced qid=%s" % qid,
                  file=sys.stderr)
            statement = ("UPDATE review_queue SET payload_json=?, status='parked' "
                         "WHERE queue_id=?")
            params = (json.dumps(payload, ensure_ascii=False), qid)
        elif stored["digest"] != digest:
            print("metadata_point_park: qid/digest collision qid=%s stored=%s computed=%s"
                  % (qid, stored["digest"], digest), file=sys.stderr)
            raise RuntimeError(
                "metadata_point_park: qid/digest collision qid=%s stored=%s computed=%s"
                % (qid, stored["digest"], digest))
        else:
            attempts = min(stored["attempts"] + 1, 3)
            retry_at = now + (PARK_PERMANENT_SECONDS if attempts >= 3 else PARK_RETRY_SECONDS)
            statement = ("UPDATE review_queue SET payload_json = json_set(payload_json, "
                         "'$.attempts', ?, '$.retry_at', ?, '$.cause', ?, "
                         "'$.error_excerpt', ?) WHERE queue_id=?")
            params = (attempts, retry_at, verdict.kind,
                      verdict.error_excerpt[:400], qid)
    for lock_attempt in range(20):
        try:
            conn.execute(statement, params)
            conn.commit()
            return
        except WriterBusy as exc:
            conn.rollback()
            if lock_attempt == 19:
                raise
            if str(exc) != "INTERACTIVE_READER_ACTIVE":
                time.sleep(0.05 * (lock_attempt + 1))
        except sqlite3.OperationalError as exc:
            conn.rollback()
            if "locked" not in str(exc).casefold() or lock_attempt == 19:
                raise
            time.sleep(0.05 * (lock_attempt + 1))

def _enrichment_digest(payload, digest_inputs):
    """ONE definition (DEC-B26): sha256 over the canonical JSON of the
    suggested fields + the 3 version inputs.

    Total over enrich_one's normalized outputs (DEC-C31): the suggested
    fields are JSON-serializable by normalization guarantee, so no
    uncomputable input exists through the production path. Differs from
    S12's park digest, which covers the point text.
    """
    canonical = {
        "suggested_subjects": payload["suggested_subjects"],
        "suggested_tags": payload["suggested_tags"],
        "suggested_aliases": payload["suggested_aliases"],
        "suggested_confidence": payload["suggested_confidence"],
        "parser_version": digest_inputs["parser_version"],
        "prompt_or_schema_version": digest_inputs["prompt_or_schema_version"],
        "model_fingerprint": digest_inputs["model_fingerprint"],
    }
    return hashlib.sha256(json.dumps(
        canonical, sort_keys=True, ensure_ascii=False,
        separators=(",", ":")).encode("utf-8")).hexdigest()


def _supersede_seq(queue_id):
    """Parse the __s<seq> suffix of a candidate qid; the base qid (no
    suffix) is seq 0 (DEC-F4). Unparseable suffixes read as seq 0."""
    _head, sep, tail = queue_id.rpartition("__s")
    if not sep or not tail.isdigit():
        return 0
    return int(tail)


def _latest_enrichment_digest(conn, pid):
    """DEC-F4: the latest stored enrichment digest for the target, or
    None when no row for the target carries a digest.

    Latest = highest __s<seq> suffix (base qid = seq 0), tiebreak latest
    ingested_at, final tiebreak queue_id for determinism. The predicate
    shape mirrors the seq query (payload-based target match).
    """
    rows = conn.execute(
        "SELECT queue_id, payload_json, ingested_at FROM review_queue "
        "WHERE candidate_type='metadata_enrich' AND json_valid(payload_json) "
        "AND CAST(json_extract(payload_json,'$.target_id') AS INTEGER) = ? "
        "AND json_extract(payload_json,'$.enrichment_digest') IS NOT NULL",
        (pid,)).fetchall()
    best = None
    for queue_id, payload_json, ingested_at in rows:
        try:
            stored = json.loads(payload_json)
        except (TypeError, ValueError):
            continue
        digest = stored.get("enrichment_digest") if isinstance(stored, dict) else None
        if not isinstance(digest, str):
            continue
        key = (_supersede_seq(queue_id), ingested_at or "", queue_id)
        if best is None or key > best[0]:
            best = (key, digest)
    return best[1] if best is not None else None


def _supersede_or_park(conn, pid, base_qid, payload, raw_turn_id, digest_inputs,
                       deciding_cluster, stats_snapshot):
    """S14 supersede-or-park procedure (DEC-C31 precedence).

    Triggered ONLY from the S13 terminal-conflict branch. Returns
    ("superseded", supersede_qid, seq) or ("parked", None, None). The
    supersede INSERT rides the caller's per-point commit (no separate
    commit); the park branch commits immediately via park_point (the
    per-point transaction holds only the ignored INSERT at that point).

    Precedence: (1) no stored digest -> supersede once + write the
    digest; (2) digests differ -> supersede + write the digest;
    (3) digests equal -> park via S12 park_point (kind "same_digest").

    Raises SupersedeSeqExhausted (with .stats) after 3 collided seq
    attempts. ``stats_snapshot`` carries the live cluster counters for
    the raise-site fragment (DEC-C29): the fragment mirrors the stats
    assembly shape except cluster_failed/deferred (assembly-only), with
    this point's routing counted and the supersede context attached.
    """
    digest = _enrichment_digest(payload, digest_inputs)
    latest = _latest_enrichment_digest(conn, pid)
    if latest is not None and latest == digest:
        park_point(conn, pid, ParkVerdict(
            kind="same_digest", digest_inputs=digest_inputs,
            error_excerpt="", deciding_cluster=deciding_cluster))
        return ("parked", None, None)
    count = conn.execute(
        "SELECT COUNT(*) FROM review_queue WHERE candidate_type='metadata_enrich' "
        "AND json_valid(payload_json) "
        "AND CAST(json_extract(payload_json,'$.target_id') AS INTEGER) = ?",
        (pid,)).fetchone()[0]
    seq = count + 1
    supersede_payload = dict(payload)
    supersede_payload["supersedes"] = base_qid
    supersede_payload["enrichment_digest"] = digest
    attempts = 0
    while attempts < 3:
        attempts += 1
        supersede_qid = "metadata_enrich__dp_%s__s%s" % (pid, seq)
        cursor = conn.execute(
            "INSERT OR IGNORE INTO review_queue(queue_id,cluster_id,candidate_type,"
            "payload_json,source_refs_json,status,ingested_at) VALUES(?,?,?,?,?, 'pending', ?)",
            (supersede_qid, "metadata_enrich", "metadata_enrich",
             json.dumps(supersede_payload, ensure_ascii=False),
             json.dumps([raw_turn_id], ensure_ascii=False),
             datetime.now(timezone.utc).isoformat()))
        if cursor.rowcount == 1:
            return ("superseded", supersede_qid, seq)
        seq += 1
    fragment = dict(stats_snapshot)
    fragment["insert_conflict_terminal"] = stats_snapshot.get("insert_conflict_terminal", 0) + 1
    fragment["supersede_attempts"] = attempts
    fragment["pid"] = pid
    fragment["qid"] = base_qid
    raise SupersedeSeqExhausted(
        "supersede_seq_exhausted attempts=%d qid=%s" % (attempts, base_qid),
        fragment)


def _classify_error(exc) -> str:
    """Map a transport failure to its error class (Sprint 1 taxonomy).

    S10: the parse_failure class is fed ONLY by the typed ParseFailure
    exception, never by error text.

    Predicates mirror _llm_dependency_unavailable in clm_qtask_dedup.py:
    HTTP status is classified before transport (HTTPError is a URLError
    subclass), and the URLError rule is exhaustive over reasons: a timeout
    reason is timeout_deadline, a refused reason is transport_refused, and
    ANY other reason is transport_other. An unknown exception is never
    mapped to a silence class.
    """
    if isinstance(exc, ParseFailure):
        return "parse_failure"
    if isinstance(exc, _ue.HTTPError):
        if exc.code == 429:
            return "http_429"
        if exc.code in (502, 503, 504):
            return "http_5xx_unavailable"
        if 500 <= exc.code <= 599:
            return "http_5xx_other"
        if 400 <= exc.code <= 499:
            return "http_4xx"
        return "unclassified_error"
    if isinstance(exc, CloudNotAllowedForPipeline):
        return "config_error"
    if isinstance(exc, _ue.URLError):
        reason = exc.reason
        if isinstance(reason, TimeoutError):
            return "timeout_deadline"
        if isinstance(reason, ConnectionRefusedError):
            return "transport_refused"
        return "transport_other"
    if isinstance(exc, ConnectionRefusedError):
        return "transport_refused"
    if isinstance(exc, ConnectionError):
        return "transport_other"
    if isinstance(exc, TimeoutError):
        return "timeout_deadline"
    return "unclassified_error"


def _ensure_error_class(exc):
    """Attach error_class from _classify_error if the exception lacks one."""
    if not getattr(exc, "error_class", None):
        exc.error_class = _classify_error(exc)
    return exc


def _post_chat(url, content, timeout):
    """Single chat-completion POST. Returns the assistant message text.

    Raises whatever urlopen / response-envelope decoding raises; retry policy
    lives in _fetch_with_transient_retry, not here.
    """
    try:
        require_local("metadata", url_override=url)
    except CloudNotAllowedForPipeline as exc:
        setattr(exc, "error_class", "config_error")
        raise
    model = _effective_model()
    # FixQ-2807-B: max_tokens 256->2048 vì mimo bỏ qua enable_thinking=False và
    # sinh reasoning trace dài trước JSON — tokens nhỏ bị cắt mất phần JSON.
    body = json.dumps({"model": model, "messages": [{"role": "user", "content": content}],
                       "max_tokens": 2048, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    req = _u.Request(url, data=body, headers=_model_request(model, "local"), method="POST")
    with _u.urlopen(req, timeout=timeout) as response:
        data = response.read(4 * 1024 * 1024 + 1)
    try:
        if len(data) > 4 * 1024 * 1024:
            raise ValueError("metadata response exceeds 4 MiB")
        raw = data.decode("utf-8", errors="strict")
        return json.loads(raw)["choices"][0]["message"]["content"]
    except Exception as exc:
        setattr(exc, "error_class", "envelope_error")
        raise


def _parse_enrich_json(txt):
    """Read complete JSON objects, respecting nested braces and quoted strings."""
    if not isinstance(txt, str) or len(txt) > 1024 * 1024:
        return None
    decoder = json.JSONDecoder()
    result = None
    cursor = 0
    while cursor < len(txt):
        start = txt.find("{", cursor)
        if start < 0:
            break
        try:
            obj, end = decoder.raw_decode(txt, start)
        except ValueError:
            cursor = start + 1
            continue
        cursor = end
        if not isinstance(obj, dict) or not isinstance(obj.get("subjects"), list):
            continue
        distinct = list(dict.fromkeys(s.strip() for s in obj["subjects"]
                                      if isinstance(s, str) and s.strip() in SUBJECTS))
        subs = distinct[:2]
        if subs and result is None:
            result = {"_obj": obj, "subjects": subs, "_pre_cut_count": len(distinct)}
    return result


def _fetch_with_transient_retry(url, content, timeout, attempts, deadline=None):
    """Retry transient gateway errors inside one overall point deadline."""
    deadline = deadline if deadline is not None else time.monotonic() + timeout
    last_exc = None
    for attempt in range(max(1, min(10, attempts))):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            deadline_exc = TimeoutError("metadata enrichment deadline exceeded")
            setattr(deadline_exc, "error_class", "timeout_deadline")
            raise deadline_exc
        try:
            return _post_chat(url, content, min(timeout, remaining))
        except _ue.HTTPError as exc:
            last_exc = exc
            # Authentication failures need corrected credentials, not backoff.
            if exc.code != 429 and not 500 <= exc.code <= 599:
                _ensure_error_class(exc)
                raise
            if attempt >= attempts - 1:
                _ensure_error_class(exc)
                raise
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            try:
                delay = float(retry_after or "")
                if not math.isfinite(delay):
                    raise ValueError("nonfinite Retry-After")
                delay = min(60.0, max(0.0, delay))
            except (TypeError, ValueError):
                delay = min(12.0, 3.0 * (attempt + 1))
        except (_ue.URLError, TimeoutError, OSError) as exc:
            last_exc = exc
            if attempt >= attempts - 1:
                _ensure_error_class(exc)
                raise
            delay = min(12.0, 3.0 * (attempt + 1))
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            deadline_exc = TimeoutError("metadata enrichment deadline exceeded")
            setattr(deadline_exc, "error_class", "timeout_deadline")
            raise deadline_exc from last_exc
        time.sleep(min(delay, remaining))
    exhausted_exc = TimeoutError("metadata enrichment retries exhausted")
    setattr(exhausted_exc, "error_class", "timeout_deadline")
    raise exhausted_exc from last_exc


def enrich_one(url, subject, point, ev, tags, timeout: "float | int" = 120, _depth=0, _deadline=None, _parse_attempts=0):
    """Enrich one point with bounded transport and parse retries."""
    try:
        timeout = float(timeout)
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("invalid timeout")
    except (TypeError, ValueError):
        timeout = 120.0
    deadline = _deadline if _deadline is not None else time.monotonic() + timeout
    prompt_template = PROMPT if _depth == 0 else RETRY_PROMPT
    content = prompt_template.format(subject=subject or "", point=(point or "")[:1200],
                                     ev=(ev or "")[:400], tags=tags or "[]")
    try:
        attempts = int(os.environ.get("QNIGHT_ENRICH_ATTEMPTS", "5") or 5)
    except (TypeError, ValueError):
        attempts = 5
    attempts = max(1, min(10, attempts))
    txt = _fetch_with_transient_retry(url, content, timeout, attempts, deadline=deadline)
    parsed = _parse_enrich_json(txt)
    parse_attempts = _parse_attempts + 1
    if parsed is None:
        try:
            parse_retries = int(os.environ.get("QNIGHT_ENRICH_PARSE_RETRIES", "1") or 1)
        except (TypeError, ValueError):
            parse_retries = 1
        if _depth < max(0, min(2, parse_retries)):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("metadata enrichment deadline exceeded")
            time.sleep(min(1.5 * (_depth + 1), remaining))
            return enrich_one(url, subject, point, ev, tags, timeout=timeout,
                              _depth=_depth + 1, _deadline=deadline,
                              _parse_attempts=parse_attempts)
        raise ParseFailure({"parse_attempts": parse_attempts,
                            "last_error": "parse_failure",
                            "subjects_dropped": 0,
                            "error_excerpt": str(txt)[:400]})
    obj = parsed["_obj"]
    subs = list(parsed["subjects"])
    subjects_dropped = max(0, parsed["_pre_cut_count"] - len(subs))
    if len(subs) == 1:
        fallback = subject if subject in SUBJECTS and subject not in subs else "general-session-memory"
        if fallback in subs:
            fallback = next(s for s in SUBJECTS if s not in subs)
        subs.append(fallback)

    def strings(value, limit):
        if not isinstance(value, list):
            return []
        return list(dict.fromkeys(t.strip()[:160] for t in value
                                  if isinstance(t, str) and t.strip()))[:limit]

    raw_conf = obj.get("confidence")
    try:
        conf = float(raw_conf)
        if isinstance(raw_conf, bool) or not math.isfinite(conf):
            raise ValueError("invalid confidence")
    except (TypeError, ValueError):
        conf = 0.6
    return ({"subjects": subs, "tags": strings(obj.get("tags"), 8),
            "aliases": strings(obj.get("aliases"), 2),
            "confidence": max(0.5, min(0.95, conf))},
           {"parse_attempts": parse_attempts,
            "last_error": "",
             "subjects_dropped": subjects_dropped,
            "error_excerpt": ""})


# Fix-MQ 2026-09-23: NOT IN over a list built ONCE, not a correlated NOT EXISTS.
# The correlated form re-scanned review_queue for every dp row (plan: SCAN dp ->
# CORRELATED SCALAR SUBQUERY -> SCAN rq; json_extract cannot use an index):
# 38.4s for a 301-row window = 0.128 s/row on the live DB. build_clusters
# (--limit 5000) therefore spent 54-74 min BEFORE run_clusters started its cap
# clock, the watchdog SIGKILLed p1_metadata on every pass since 2026-09-06 (last
# "metadata DONE" 12:43) and the pass ended rc=1 on hardcap_budget_exhausted.
# This form evaluates the subquery once (plan: LIST SUBQUERY + BLOOM FILTER):
# 0.2s for the same window, identical ids 171/171.
# `WHERE t IS NOT NULL` is load-bearing: a single NULL in a NOT IN list makes the
# predicate NULL for EVERY row and hides the whole backlog (payload '{}'); the
# json_valid guard keeps a malformed payload from raising. IN compares like `=`,
# so dp.id's INTEGER affinity still matches a text target_id "123" to id 123.
_METADATA_PENDING = (
    "COALESCE(dp.deleted_at,'')='' "
    "AND (dp.confidence < 0.9 OR COALESCE(dp.tags,'[]')='[]' "
    "OR dp.subject IS NULL OR dp.subject='general') "
    "AND dp.id NOT IN (SELECT t FROM (SELECT CASE WHEN json_valid(rq.payload_json) "
    "THEN json_extract(rq.payload_json,'$.target_id') END AS t FROM review_queue rq "
    "WHERE rq.candidate_type='metadata_enrich' AND rq.status IN ('pending','applying','applied')) "
    "WHERE t IS NOT NULL)"
    " AND dp.id NOT IN (SELECT t FROM (SELECT CASE WHEN json_valid(rq.payload_json) "
    "THEN json_extract(rq.payload_json,'$.target_id') END AS t FROM review_queue rq "
    "WHERE rq.candidate_type='metadata_enrich' AND rq.status='parked' "
    "AND json_valid(rq.payload_json) "
    "AND CAST(json_extract(rq.payload_json,'$.retry_at') AS REAL) > unixepoch() "
    "AND json_extract(rq.payload_json,'$.parser_version') = ? "
    "AND json_extract(rq.payload_json,'$.prompt_or_schema_version') = ? "
    "AND json_extract(rq.payload_json,'$.model_fingerprint') = ?) "
    "WHERE t IS NOT NULL)"
    " AND COALESCE(dp.verify_status,'') <> 'quarantine'"
)
# S12: version params for the parked arm above, built ONCE at module
# import (DEC-C16/DEC-D14: the clause-arm model value is import-time,
# while the park/digest value is park-time). EVERY consumer passes these
# params before its own parameters, in placeholder order.
_METADATA_PENDING_PARAMS = (PARSER_VERSION, PROMPT_OR_SCHEMA_VERSION, _effective_model())


def build_clusters(db, limit):
    with closing(sqlite3.connect(Path(db).resolve().as_uri() + "?mode=ro", uri=True, timeout=1.5)) as conn:
        rows = conn.execute(
            "SELECT dp.id FROM distilled_points dp WHERE " + _METADATA_PENDING
            + " ORDER BY dp.id DESC LIMIT ?", (*_METADATA_PENDING_PARAMS, limit)).fetchall()
    clusters = {}
    for row in rows:
        pid = int(row[0])
        clusters.setdefault("meta-b%d" % (pid // BUCKET), []).append(pid)
    return clusters


def count_metadata_remaining(db, budget_sec=None):
    """Count live candidates; invalid or NULL review payloads cannot poison SQL.

    WATCHDOG-FIX 2026-11-21 (§4.1): bounded by a SQLite progress handler.
    The full COUNT(*) has no code-derived time bound (U-4: 1.3s warm ..
    21.4s cold on the live DB); after DONE it runs INSIDE the watchdog kill
    window, so an unbounded scan can eat the grace and get the finished job
    SIGKILLed before RESULT (pass 20261121T035731). Past budget_sec
    (default _COUNT_BUDGET_SEC) the handler returns 1 -> sqlite3 interrupts
    the statement (OperationalError 'interrupted', verified on SQLite
    3.53.1) and the caller's existing except branch keeps the DONE outcome.
    budget_sec=None keeps the default; <=0 disables the bound (manual runs).
    """
    budget = _COUNT_BUDGET_SEC if budget_sec is None else float(budget_sec)
    with closing(sqlite3.connect(Path(db).resolve().as_uri() + "?mode=ro", uri=True, timeout=1.5)) as conn:
        if budget > 0:
            deadline = time.monotonic() + budget
            conn.set_progress_handler(lambda: 1 if time.monotonic() > deadline else 0, 10000)
        try:
            row = conn.execute(
                "SELECT COUNT(*) FROM distilled_points dp WHERE " + _METADATA_PENDING,
                _METADATA_PENDING_PARAMS,
            ).fetchone()
            return int(row[0] or 0)
        finally:
            conn.set_progress_handler(None, 0)


# Fix-P5f 2026-09-27: a backend that answers nothing must end the phase, not the cluster.
# Measured: llama-server slot 0 wedged ~31 h; every request waited its full 120 s and
# failed, each failure heartbeat kept the 1800 s stale watchdog alive, and the live-pid
# metadata.running flag kept distill/vector at skipped_overlap the whole time.
# Any model answer (valid or not) proves the backend is alive and resets the streak;
# a cap-derived stop is the phase budget, not the backend, and is not counted.
MODEL_CONSECUTIVE_FAILURE_LIMIT = 3
# Sprint 2 classified streak limits (plan disposition table): SILENCE
# and UNAVAIL mirror the legacy limit's shape; SLOW = 6 is the Phase 0
# decision (plan 2b, safety-margin argument); VISIBLE surfaces a
# phase-level visible failure at 3.
SILENCE_STREAK_LIMIT = 3
SLOW_STREAK_LIMIT = 6
UNAVAIL_STREAK_LIMIT = 3
VISIBLE_STREAK_LIMIT = 3
# S10: cluster-local parse-failure streak limit. Unlike the phase-level
# streaks above, the parse streak resets per cluster (fresh in process()).
PARSE_STREAK_LIMIT = 3

# D2 (S4, 2026-11-20): /slots admission gate before each enrich_one call.
# Wait arithmetic pinned by SOT F2: max 4 checks, 2s GET timeout, 30s sleeps
# BETWEEN checks (no sleep after the 4th) = 4*2 + 3*30 = 98s. The 2s GET
# timeout is a NEW calibration choice, not the 0.6s precedent
# (routes_read.py:4165). Only the FIRST point pays the wait: the defer break
# ends the phase (F2 hop), so it is not re-paid per cluster.
SLOTS_GATE_TIMEOUT = 2
SLOTS_GATE_CHECKS = 4
SLOTS_GATE_SLEEP = 30
# WATCHDOG-FIX 2026-11-21 (§4.2): code-derived worst case for ONE in-flight
# point after the last cap check: slots gate <=98s (4*2 + 3*30, SOT F2) +
# enrich_one <=120s (budget from call_budget(job, 120.0) at :890, threaded as
# timeout= at :927; its deadline is reused across parse retries at :567 and
# :589-591, so 120s bounds the whole point) + publication lock loop <=120s
# (claim §2b: two 60s busy_timeout waits, common.py:944 -- the SOT's count,
# not re-derived here). Grace 300s < 338s, so the gate stops BEFORE the tail.
_POINT_TAIL_WORST_SEC = (SLOTS_GATE_CHECKS * SLOTS_GATE_TIMEOUT
                         + (SLOTS_GATE_CHECKS - 1) * SLOTS_GATE_SLEEP
                         + 120.0 + 120.0)
# WATCHDOG-FIX 2026-11-21 (§4.1): hard ceiling for the post-DONE COUNT(*).
# U-4 measured 1.373/1.282/2.290s warm (count=337132) and 21.392s cold-cache
# (count=337122, a separate measurement) on the live 9.19 GB / 8.56 GiB DB,
# mode=ro timeout=1.5; no code-derived bound exists for a full scan, so the
# count gets a progress-handler deadline covering the worst case with margin.
# Abort raises -> callers' except branches keep the outcome (best-effort).
_COUNT_BUDGET_SEC = 30.0


class SlotBusy(RuntimeError):
    """D2: the :8088 generation slot is busy, or /slots is unreachable/unparseable.

    Carries error_class='slot_busy' (F1-a) so process()'s elif chain dispatches
    it to the defer branch instead of the unclassified_error ELSE branch.
    Raised by _slots_gate AFTER its per-check swallow wrapper (F1-d).
    """

    error_class = "slot_busy"


def _slots_gate(url):
    """D2 gate: proceed only when /slots shows an idle generation slot.

    Runs per point INSIDE process()'s try before enrich_one (F1-c). Proceed
    branch (SOT 4.2): body parses as a JSON list AND at least one slot has
    is_processing false. Skip branch: timeout / connection-error / unparseable
    / all-processing all read as busy; after SLOTS_GATE_CHECKS checks raise
    SlotBusy -> the elif chain defers the phase (MODEL_UNAVAILABLE, slot_busy).
    The per-check try/except swallows transport errors (no TimeoutError/URLError
    escapes) but EXCLUDES SlotBusy, raised after the wrapper (F1-d). Re-checks
    per pass: no permanent lockout (SOT 4.2 Q4).
    """
    base = url.split("/v1/")[0] if "/v1/" in url else url.rstrip("/").removesuffix("/v1")
    slots_url = base.rstrip("/") + "/slots"
    for attempt in range(SLOTS_GATE_CHECKS):
        idle = False
        try:
            with _u.urlopen(slots_url, timeout=SLOTS_GATE_TIMEOUT) as resp:
                status = getattr(resp, "status", 200)
                raw = resp.read().decode("utf-8", "replace")
            if 200 <= status < 300:
                payload = json.loads(raw)
                if isinstance(payload, list):
                    idle = any(isinstance(s, dict) and s.get("is_processing") is False
                               for s in payload)
        except Exception:
            idle = False  # timeout / refused / unparseable -> busy (skip branch)
        if idle:
            return  # proceed branch: an idle slot exists
        if attempt < SLOTS_GATE_CHECKS - 1:
            time.sleep(SLOTS_GATE_SLEEP)
    raise SlotBusy("slot_busy: no idle slot after %d checks (~%ds)"
                   % (SLOTS_GATE_CHECKS,
                      SLOTS_GATE_CHECKS * SLOTS_GATE_TIMEOUT
                      + (SLOTS_GATE_CHECKS - 1) * SLOTS_GATE_SLEEP))

class ModelBackendDown(RuntimeError):
    """Consecutive model-call failures across clusters: stop the whole phase."""


class MetadataPhaseError(RuntimeError):
    """Visible phase failure under its own error_name: raised when the
    VISIBLE streak reaches its limit. Never a defer, never labelled
    down; main() prints it via _failure_payload and returns 1."""

    def __init__(self, error_name, message):
        super().__init__(message)
        self.error_name = error_name


def make_process_fn(url, clusters, job):
    from clm_qnight_common import wait_interactive_checkpoint
    from clm_lib.writer_admission import WriterBusy

    log_fn = getattr(job, "log", None)
    if callable(log_fn):
        log_fn("metadata classify v1 active")
    legacy_mode = os.environ.get("QNIGHT_METADATA_BREAKER_CLASSIFY") == "0"
    if callable(log_fn):
        log_fn("metadata breaker mode=%s" % ("legacy" if legacy_mode else "classify"))
    consecutive_failures = 0
    silence_streak = 0
    slow_streak = 0
    unavail_streak = 0
    visible_streak = 0

    def process(conn, cid):
        nonlocal consecutive_failures, silence_streak, slow_streak, unavail_streak, visible_streak
        cands = []
        metadata_parked_points = []
        attempted = 0
        skipped_dead = 0
        queued = 0
        already_queued = 0
        insert_conflict_terminal = 0
        qid_conflict_anomaly = 0
        errors: list[str] = []
        # S17: typed error data, parallel to `errors` (same loop, same
        # order); each entry {error_class, excerpt, point_ref}.
        error_entries: list[dict] = []
        paused = False
        deferred = {}
        yield_deferred = {}
        # Fix-AAB 2026-08-23: budget cua phase phai duoc ton trong GIUA cluster.
        # Mot cluster = toi 100 diem x ~11.4s ~ 19 phut, nen neu chi kiem o bien
        # cluster (run_clusters) thi phase co the vuot cap den 19 phut va bi
        # watchdog SIGKILL - dung cai ma cap muon tranh. Dung khuon
        # qpause_requested ngay duoi: break sach, cluster nay KHONG
        # mark_processed nen lan sau lam lai tu dau.
        cap_stop = False
        parse_streak = 0
        parse_stopped = False
        subjects_dropped = 0
        for pid in clusters.get(cid, []):
            stop = wait_interactive_checkpoint(job, conn, cid)
            if stop:
                paused = stop == "paused"
                cap_stop = stop == "stopped_by_cap"
                break
            if qpause_requested(job.pause_signal):
                paused = True
                job.log("QPause -> stop metadata inside cluster %s after %d records"
                        % (cid, attempted))
                break
            if job.cap_reached():
                cap_stop = True
                job.log("time cap -> stop metadata inside cluster %s after %d records"
                        % (cid, attempted))
                break
            # Fix-B 2026-08-20: LOC deleted_at ngay tai day. build_clusters() loc
            # deleted_at nhung snapshot id co the cu hang gio; row nay doc lai KHONG
            # loc -> gui diem DA soft-delete cho model. Do dem 2026-08-19: bucket
            # meta-b453 co 44 diem, live=0/dead=44, dp 45353 chet tu 19/08 van bi
            # enrich -> 503 -> MODEL_REQUEST_FAILURES -> sap ca phase, lap 2330 lan.
            row = conn.execute("SELECT id,raw_turn_id,subject,point,evidence_snippet,tags "
                               "FROM distilled_points WHERE id=? "
                               "AND COALESCE(deleted_at,'')=''", (pid,)).fetchone()
            if not row:
                skipped_dead += 1
                continue
            # Fix-MQ2 2026-09-23: budget + timeout classification come from
            # _qnight_budget, the same functions dedup uses. The private copy that
            # stood here passed int(budget): a 0.4s remainder became 0, enrich_one
            # read 0 as "no timeout" and ran a full 120s past the cap; and a timeout
            # against that cap-derived deadline was filed as a model error, so a pass
            # that just ran out of time reported MODEL_REQUEST_FAILURES.
            budget, from_cap = call_budget(job, 120.0)
            if budget is None:
                cap_stop = True
                job.log("time cap -> stop metadata inside cluster %s after %d records"
                        % (cid, attempted))
                break
            # WATCHDOG-FIX 2026-11-21 (§4.2): admission check BETWEEN the
            # last cap check (job.cap_reached above) and the unbounded
            # in-flight tail. A point that cannot cover the code-derived
            # worst case (_POINT_TAIL_WORST_SEC: gate <=98 + enrich <=120 +
            # lock <=120) must not START that tail: the 300s watchdog grace
            # cannot cover 278-338s (claim §2b/§2d). call_budget returns
            # from_cap=True exactly when the remainder is smaller than the
            # worst case; an uncapped job gets (worst, False) and proceeds
            # unchanged. Same cap_stop shape as the budget-None branch above.
            if call_budget(job, _POINT_TAIL_WORST_SEC)[1]:
                cap_stop = True
                job.log("time cap -> stop metadata before slots gate in cluster %s after %d records (budget < in-flight worst case)"
                        % (cid, attempted))
                break
            attempted += 1
            failure = None
            # S17: per-point error-entry parts, filled on the except path
            # below; "" defaults keep the append site total (the same trust
            # argument as `failure`: res is falsy only on that path).
            error_class = ""
            error_tail = ""
            parked = False
            # S13 (DEC-D5/DEC-E8): landing proof + supersede carriers,
            # decided post-loop by the DEC-C30 chain; the supersede
            # branch (S14) sets the carriers only when its INSERT lands.
            landed = False
            supersede_qid = None
            supersede_seq = None
            try:
                _slots_gate(url)  # D2 (F1-c): inside try, before enrich_one; raises SlotBusy
                res, diagnostics = enrich_one(url, row["subject"], row["point"],
                                 row["evidence_snippet"], row["tags"], timeout=budget)
            except Exception as exc:
                if stopped_by_cap(job, exc, from_cap):
                    cap_stop = True
                    job.log("time cap -> stop metadata inside cluster %s at id=%s (%s)"
                            % (cid, pid, type(exc).__name__))
                    break
                error_class = getattr(exc, "error_class", None) or _classify_error(exc)
                if isinstance(exc, ParseFailure):
                    error_tail = exc.diagnostics["error_excerpt"]
                    failure = "parse_failure: %s" % error_tail
                else:
                    try:
                        from clm_lib.error_format import err_type_and_tail
                        error_tail = err_type_and_tail(exc, 80)
                    except ImportError:
                        error_tail = "%s: %s" % (type(exc).__name__, str(exc)[:80])
                    failure = "%s: %s" % (error_class, error_tail)
                job.log("enrich err id=%s %s" % (pid, failure))
                res = None
                if error_class == "parse_failure":
                    # S10: a typed parse failure keeps its own cluster-local
                    # streak; it preserves every other streak and never
                    # touches legacy counting. S12: EVERY parse failure
                    # parks durably (receipt-before-skip); the streak
                    # gates the BREAK only.
                    parse_streak += 1
                    verdict = ParkVerdict(
                        kind="parse_failure",
                        digest_inputs={"parser_version": PARSER_VERSION,
                                       "prompt_or_schema_version": PROMPT_OR_SCHEMA_VERSION,
                                       "model_fingerprint": _effective_model()},
                        error_excerpt=exc.diagnostics["error_excerpt"],  # type: ignore[attr-defined]  # S10: error_class == "parse_failure" only for typed ParseFailure; a foreign spoof fails loud here (S10-O1).
                        deciding_cluster=cid)
                    park_point(conn, pid, verdict)
                    parked = True
                    if parse_streak >= PARSE_STREAK_LIMIT:
                        parse_stopped = True
                        metadata_parked_points.append(pid)
                        break
                elif error_class == "slot_busy":
                    # D2 (F1-a/F1-b): SlotBusy carries error_class='slot_busy',
                    # so it dispatches HERE, not to the unclassified_error ELSE
                    # branch. This branch sits AFTER parse_failure and BEFORE
                    # legacy_mode so it fires in legacy mode too. Zero streak
                    # increments. No break here: the shared yield_deferred path
                    # below appends one errors entry + one error_entries entry
                    # (F3) and then breaks, ending the per-point loop; the
                    # deferred cluster maps to cluster_paused -> rc=75 (F2 hop).
                    yield_deferred = {"deferred": True,
                                      "error_name": "MODEL_UNAVAILABLE",
                                      "reason": "slot_busy"}
                elif legacy_mode:
                    consecutive_failures += 1
                    if consecutive_failures >= MODEL_CONSECUTIVE_FAILURE_LIMIT:
                        job.log("MODEL_BACKEND_DOWN consecutive=%d at cluster %s id=%s last=%s -> stop phase"
                                % (consecutive_failures, cid, pid, failure))
                        raise ModelBackendDown("MODEL_BACKEND_DOWN consecutive=%d last=%s"
                                               % (consecutive_failures, failure)) from exc
                elif error_class == "envelope_error":
                    # A response was received; its envelope is garbage.
                    # It is an answer: it resets every streak.
                    silence_streak = 0
                    slow_streak = 0
                    unavail_streak = 0
                    visible_streak = 0
                elif error_class == "timeout_deadline":
                    slow_streak += 1
                    if slow_streak >= SLOW_STREAK_LIMIT:
                        yield_deferred = {"deferred": True,
                                          "error_name": "MODEL_UNAVAILABLE",
                                          "reason": "%s streak=%d" % (error_class, slow_streak)}
                elif error_class in ("transport_refused", "transport_other"):
                    silence_streak += 1
                    if silence_streak >= SILENCE_STREAK_LIMIT:
                        yield_deferred = {"deferred": True,
                                          "error_name": "MODEL_UNAVAILABLE",
                                          "reason": "%s streak=%d" % (error_class, silence_streak)}
                elif error_class in ("http_429", "http_5xx_unavailable"):
                    unavail_streak += 1
                    if unavail_streak >= UNAVAIL_STREAK_LIMIT:
                        yield_deferred = {"deferred": True,
                                          "error_name": "MODEL_UNAVAILABLE",
                                          "reason": "%s streak=%d" % (error_class, unavail_streak)}
                elif error_class == "http_5xx_other":
                    pass  # never counts: point-level cluster error only
                else:
                    # http_4xx / config_error / unclassified_error
                    visible_streak += 1
                    if visible_streak >= VISIBLE_STREAK_LIMIT:
                        visible_name = ("METADATA_UNCLASSIFIED"
                                        if error_class == "unclassified_error"
                                        else "METADATA_AUTH_CONFIG")
                        raise MetadataPhaseError(
                            visible_name,
                            "%s streak=%d last=%s"
                            % (error_class, visible_streak, failure)) from exc
            else:
                parse_streak = 0
                subjects_dropped += diagnostics["subjects_dropped"]
                if legacy_mode:
                    consecutive_failures = 0
                else:
                    silence_streak = 0
                    slow_streak = 0
                    unavail_streak = 0
                    visible_streak = 0
            # Fix-A 2026-08-20: nhip tim sau MOI diem (khong doi het cluster) de
            # watchdog stale_kill_1800s khong giet job dang chay tot.
            try:
                job.heartbeat(current_cluster=str(cid), attempted=attempted,
                              cluster_errors=len(errors))
            except Exception:
                pass
            if not res:
                if parked:
                    metadata_parked_points.append(pid)
                else:
                    # res is falsy only on the except path, where failure is
                    # always assigned a str (ParseFailure branch or else branch).
                    errors.append(failure)  # type: ignore[reportArgumentType]
                    # S17: built ALONGSIDE errors (never parsed from the
                    # strings); the lists stay parallel in length/order.
                    # Parked points enter neither. error_class comes from
                    # the except path: a raised attr (envelope_error, set
                    # by _post_chat) or _classify_error (DEC-B31/DEC-C24).
                    error_entries.append({"error_class": error_class,
                                          "excerpt": error_tail[:300],
                                          "point_ref": pid})
                if yield_deferred:
                    deferred.update(yield_deferred)
                    break
                continue
            qid = "metadata_enrich__dp_%s" % pid
            payload = {"target_table": "distilled_points", "target_id": pid,
                       "suggested_subjects": res["subjects"], "suggested_tags": res["tags"],
                       "suggested_aliases": res["aliases"], "suggested_confidence": res["confidence"],
                       "old_subject": row["subject"], "evidence": (row["evidence_snippet"] or "")[:400]}
            for lock_attempt in range(20):
                stop = wait_interactive_checkpoint(job, conn, cid)
                if stop:
                    paused = stop == "paused"
                    cap_stop = stop == "stopped_by_cap"
                    break
                try:
                    cursor = conn.execute("INSERT OR IGNORE INTO review_queue(queue_id,cluster_id,candidate_type,"
                                 "payload_json,source_refs_json,status,ingested_at) VALUES(?,?,?,?,?, 'pending', ?)",
                                 (qid, "metadata_enrich", "metadata_enrich", json.dumps(payload, ensure_ascii=False),
                                  json.dumps([row["raw_turn_id"]], ensure_ascii=False),
                                  datetime.now(timezone.utc).isoformat()))
                    # S13: landing is PROVED, never assumed. rowcount 1 =
                    # this run inserted the row; 0 = a conflicting row
                    # already owns the qid (U-D1-B: rowcount verified
                    # reliable on connect_writer cursors).
                    landed = cursor.rowcount == 1
                    outcome = None
                    outcome_status = None
                    outcome_target = None
                    if not landed:
                        # Conflict path only: re-SELECT the existing row
                        # by qid, same transaction, BEFORE the per-point
                        # commit. target_id is payload-based (DEC-B24);
                        # the CAST normalizes TEXT-form values (DEC-E6).
                        # The CASE guard keeps the SELECT total: bare
                        # json_extract RAISES on malformed JSON (verified
                        # on SQLite 3.53.1), which would lose the status
                        # read and break DEC-F3's terminal+unparseable
                        # overlap; guarded, an unparseable payload yields
                        # a NULL target while the status stays readable.
                        # The guard mirrors S14's seq-query predicate.
                        existing = conn.execute(
                            "SELECT status, CASE WHEN json_valid(payload_json) "
                            "THEN CAST(json_extract(payload_json,'$.target_id') AS INTEGER) END "
                            "FROM review_queue WHERE queue_id=?", (qid,)).fetchone()
                        if existing is not None:
                            outcome_status = existing[0]
                            outcome_target = existing[1]
                        # Status-routing table, plan order (DEC-F3): the
                        # FIRST matching branch wins; a terminal status
                        # routes to S14 even with an unparseable payload
                        # or a differing payload target.
                        if (outcome_status in ("pending", "applying", "applied")
                                and outcome_target == pid):
                            outcome = "already_queued"
                        elif outcome_status in ("rejected", "auto_rejected", "quarantined"):
                            outcome = "insert_conflict_terminal"
                        else:
                            # (iii) 'parked' on a candidate qid (namespace
                            # violation, DEC-B52) or (iv) different
                            # target / unparseable payload / other status.
                            outcome = "qid_conflict_anomaly"
                        if outcome == "insert_conflict_terminal":
                            # S14: terminal-conflict disposition, anchored
                            # inside the insert-before-commit window. The
                            # supersede INSERT rides the per-point commit
                            # below; the park branch commits immediately
                            # via park_point.
                            digest_inputs = {
                                "parser_version": PARSER_VERSION,
                                "prompt_or_schema_version": PROMPT_OR_SCHEMA_VERSION,
                                "model_fingerprint": _effective_model()}
                            disposition, supersede_qid, supersede_seq = _supersede_or_park(
                                conn, pid, qid, payload, row["raw_turn_id"],
                                digest_inputs, cid,
                                {"candidates": len(cands), "attempted": attempted,
                                 "errors": len(errors), "paused": paused,
                                 "stopped_by_cap": cap_stop,
                                 "skipped_dead": skipped_dead,
                                 "parse_stopped": parse_stopped,
                                 "subjects_dropped": subjects_dropped,
                                 "metadata_parked_points": list(metadata_parked_points),
                                 "metadata_parked_count": len(metadata_parked_points),
                                 "queued": queued, "already_queued": already_queued,
                                 "insert_conflict_terminal": insert_conflict_terminal,
                                 "qid_conflict_anomaly": qid_conflict_anomaly})
                            if disposition == "superseded":
                                landed = True
                            elif disposition == "parked":
                                parked = True
                    conn.commit()
                    # Count only the COMMITTED attempt: a WriterBusy
                    # commit failure retries the loop and recomputes the
                    # outcome, so counting here cannot double-count.
                    # Routing and landing counts are INDEPENDENT (DEC-E9):
                    # a supersede landing counts BOTH queued and
                    # insert_conflict_terminal; a park disposition counts
                    # the routing only.
                    if landed:
                        queued += 1
                    if outcome == "already_queued":
                        already_queued += 1
                    elif outcome == "insert_conflict_terminal":
                        insert_conflict_terminal += 1
                    elif outcome == "qid_conflict_anomaly":
                        qid_conflict_anomaly += 1
                        job.log("qid_conflict_anomaly qid=%s status=%s existing_target=%s pid=%s"
                                % (qid, outcome_status, outcome_target, pid))
                    break
                except WriterBusy as exc:
                    conn.rollback()
                    # A hold may arrive after the checkpoint. Keep the model result
                    # and retry only publication after readers release the gate.
                    if lock_attempt == 19:
                        deferred = {"deferred": True, "error_name": "WRITER_BUSY",
                                    "reason": str(exc)}
                        break
                    if str(exc) != "INTERACTIVE_READER_ACTIVE":
                        time.sleep(0.05 * (lock_attempt + 1))
                except sqlite3.OperationalError as exc:
                    conn.rollback()
                    if "locked" not in str(exc).casefold() or lock_attempt == 19:
                        raise
                    time.sleep(0.05 * (lock_attempt + 1))
            # S13 (DEC-C30): post-lock-loop chain, plan order. No
            # loop-control targeting the per-point loop appears inside
            # the lock-attempt try; every decision is made here via flags.
            if paused or cap_stop or deferred:
                break
            elif parked:
                metadata_parked_points.append(pid)
                continue
            elif supersede_qid is not None:
                cands.append({"queue_id": supersede_qid, "target_id": pid, "subjects": res["subjects"],
                              "tags": res["tags"], "confidence": res["confidence"]})
                continue
            elif not landed:
                continue
            else:
                cands.append({"queue_id": qid, "target_id": pid, "subjects": res["subjects"],
                              "tags": res["tags"], "confidence": res["confidence"]})
                job.log("enrich dp=%s -> %s conf=%.2f" % (pid, "/".join(res["subjects"]), res["confidence"]))
        if skipped_dead:
            job.log("cluster %s: skip %d diem da soft-delete" % (cid, skipped_dead))
        # Fix-B 2026-08-20: cluster loi KHONG con raise (raise -> run_clusters bat
        # exception -> thoat CA job, 1 diem chet lam sap toan phase). Nay tra ve
        # cluster_failed trong stats: run_clusters ghi nhan roi DI TIEP cluster sau.
        cluster_failed = None
        if errors and attempted and not paused and not cap_stop and not deferred:
            cluster_failed = ("MODEL_REQUEST_FAILURES attempted=%d errors=%d first=%s"
                              % (attempted, len(errors), errors[0]))
            job.log("cluster %s FAILED (di tiep): %s" % (cid, cluster_failed))
        stats = {"candidates": len(cands), "attempted": attempted,
                 "errors": len(errors), "paused": paused,
                 "stopped_by_cap": cap_stop,
                 "skipped_dead": skipped_dead,
                 "cluster_failed": cluster_failed,
                 "parse_stopped": parse_stopped,
                 "subjects_dropped": subjects_dropped,
                 "metadata_parked_points": metadata_parked_points,
                 "metadata_parked_count": len(metadata_parked_points),
                 "queued": queued,
                 "already_queued": already_queued,
                 "insert_conflict_terminal": insert_conflict_terminal,
                 "qid_conflict_anomaly": qid_conflict_anomaly,
                 "error_entries": error_entries,
                 "error_kinds": sorted({e["error_class"] for e in error_entries}),
                 **deferred}
        if cap_stop:
            # S16 (DEC-B58/DEC-C21): the cap-stop path used to drop the
            # error record. Carry the suppressed COUNT unconditionally
            # (even 0); absence of the key means no cap-stop.
            stats["suppressed_errors"] = len(errors)
        return cands, stats
    return process


PROBE_TIMEOUT = 25  # D3 (S5 band a; P-A T_idle=0.734s, 2026-11-20): Stage-2 completion probe budget.


def _model_ready(url, timeout=8):
    """Preflight: model o `url` co san sang nhan request khong?

    Fix-D 2026-08-20: P1 metadata KHONG he kiem tra model truoc khi chay (qsleep
    loop co 'model_alive' gate, P1 thi khong). Sang 20/08 llama-server :8088 dang
    o trang thai 'Loading model' -> tra 503 cho MOI request, nhung P1 van vao
    vong lap va goi enrich_one cho tung diem; moi diem lai qua
    _fetch_with_transient_retry 5 lan x backoff <=12s ~ 30s. Ket qua: 2330 dong
    'enrich err ... 503' trong metadata.log, chay 7 tieng, khong ra mot candidate
    nao. Preflight nay bien 7 tieng vo ich thanh mot lan skip trong 8 giay.

    Tra ve (ready: bool, reason: str). Dung /v1/models tren cung host:port voi
    url chat de khong doan sai endpoint.

    D3 2026-11-20: Stage 2 (_model_generating) POST one real 2-token completion
    to confirm generation, not just /v1/models liveness (PROBE_TIMEOUT, band a).
    """
    try:
        base = url.split("/v1/")[0] if "/v1/" in url else url.rstrip("/").removesuffix("/v1")
        probe = base.rstrip("/") + "/v1/models"
        with _u.urlopen(probe, timeout=timeout) as resp:
            if 200 <= getattr(resp, "status", 200) < 300:
                return _model_generating(url)
            return False, "http_%s" % getattr(resp, "status", "?")
    except _ue.HTTPError as exc:
        detail = ""
        try:
            detail = (exc.read() or b"")[:160].decode("utf-8", "replace")
        except Exception:
            pass
        return False, "http_%s %s" % (exc.code, detail.strip())
    except Exception as exc:
        try:
            from clm_lib.error_format import err_type_and_tail
            return False, err_type_and_tail(exc, 120)
        except ImportError:
            return False, "%s: %s" % (type(exc).__name__, str(exc)[:120])


def _model_generating(url):
    """D3 Stage 2 (S5): one real completion to the chat endpoint. Pass = HTTP 200
    AND body parses as JSON AND choices[0].message present (empty content passes).
    Fail = timeout / non-2xx / envelope error -> (False, "model_not_generating: ...").
    Stricter cousin of the wedge-watchdog ping (which never checks the envelope);
    does NOT import ping() and does NOT enable the watchdog.
    """
    body = json.dumps({
        "model": _effective_model(),
        "messages": [{"role": "user", "content": "ok"}],
        "max_tokens": 2,
        "temperature": 0,
        "chat_template_kwargs": {"enable_thinking": False},
    }).encode("utf-8")
    req = _u.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with _u.urlopen(req, timeout=PROBE_TIMEOUT) as resp:
            status = getattr(resp, "status", 200)
            raw = resp.read().decode("utf-8", "replace")
        if not (200 <= status < 300):
            return False, "model_not_generating: http_%s" % status
        try:
            payload = json.loads(raw)
        except Exception as exc:
            return False, "model_not_generating: json_parse %s" % str(exc)[:80]
        choices = payload.get("choices")
        if isinstance(choices, list) and choices and isinstance(choices[0], dict) and "message" in choices[0]:
            return True, ""
        return False, "model_not_generating: envelope_missing_choices_message"
    except _ue.HTTPError as exc:
        detail = ""
        try:
            detail = (exc.read() or b"")[:160].decode("utf-8", "replace")
        except Exception:
            pass
        return False, "model_not_generating: http_%s %s" % (exc.code, detail.strip())
    except Exception as exc:
        return False, "model_not_generating: %s: %s" % (type(exc).__name__, str(exc)[:120])


def _failure_payload(error_name, message, job, db):
    """Build a failure payload that can never itself raise.

    ``remaining`` comes from count_metadata_remaining(db) guarded: on
    any exception it is None and a log line records the failure --
    payload emission on a failure path must never itself fail.
    """
    try:
        remaining = count_metadata_remaining(db)
    except Exception:
        remaining = None
        try:
            log_fn = getattr(job, "log", None)
            if callable(log_fn):
                log_fn("metadata failure payload: remaining count failed for %s" % error_name)
        except Exception:
            pass
    try:
        candidates = len(job.final_items)
    except Exception:
        candidates = 0
    return {"ok": False, "error_name": error_name, "error": message,
            "drained": False, "incomplete": True,
            "candidates": candidates, "remaining": remaining}


# Sprint 3: the runner's defer set (clm_qnight_runner.py, the
# _is_admission_defer gate). A printed payload with deferred=True and an
# error_name in this set is classified by the runner as a deferral (pass
# exit 75), so main exits 0 for it: rc != 0 would make _run_with_watchdog
# flatten the JSON into an "err:" string and the defer would be lost.
_RUNNER_DEFER_ERROR_NAMES = ("WRITER_BUSY", "MODEL_LOADING",
                             "MODEL_UNAVAILABLE", "REVIEW_INGEST_DEADLINE")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=500)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--model-url", default=DEFAULT_URL)
    ap.add_argument("--release-after", action="store_true")
    args = ap.parse_args()
    from clm_lib.disk_pressure import writer_admission_decision
    admission = writer_admission_decision("metadata", args.db)
    if admission.get("defer"):
        print(json.dumps({"ok": True, "deferred": True, "incomplete": True,
                          "drained": False, "candidates": 0,
                          "reason": admission["reason"], "admission": admission},
                         ensure_ascii=False))
        return
    busy = other_job_running("metadata")
    if busy:
        print(json.dumps({"ok": False, "skipped": "job_running:%s" % busy}))
        return
    # Fix-D 2026-08-20: gate model TRUOC khi build_clusters/enrich. ok=True vi day
    # la skip co ly do (model chua len), khong phai loi logic cua phase; runner se
    # thay incomplete=True + remaining>0 nen se chay lai lan sau.
    _ready, _why = _model_ready(args.model_url)
    if not _ready:
        print(json.dumps({"ok": True, "candidates": 0,
                          "skipped": "model_not_ready", "reason": _why,
                          "model_url": args.model_url,
                          "drained": False, "incomplete": True}, ensure_ascii=False))
        return
    clusters = build_clusters(args.db, args.limit)
    if not clusters:
        print(json.dumps({"ok": True, "candidates": 0, "note": "no work",
                          "remaining": 0, "drained": True, "incomplete": False}))
        return
    job = QNightJob("metadata", db=args.db)
    try:
        res = job.run_clusters(sorted(clusters.keys()), make_process_fn(args.model_url, clusters, job), track_processed=False)
        try:
            # WATCHDOG-FIX 2026-11-21 (§4.1): the post-DONE COUNT(*) is a full
            # scan with no code-derived bound (U-4 measured 1.3s warm .. 21.4s
            # cold on the live 9.19 GB / 8.56 GiB DB). count_metadata_remaining is now
            # progress-handler bounded (_COUNT_BUDGET_SEC); an abort lands in
            # the except branch below, which KEEPS the DONE run_clusters
            # outcome instead of letting the unbounded tail eat the watchdog
            # window (pass 20261121T035731: DONE 09:47:16, SIGKILL +16.615s,
            # RESULT never printed).
            remaining = count_metadata_remaining(args.db)
            res["remaining"] = remaining
            res["drained"] = remaining == 0
            res["incomplete"] = bool(remaining)
        except Exception as bk_exc:
            try:
                log_fn = getattr(job, "log", None)
                if callable(log_fn):
                    log_fn("metadata bookkeeping: count_metadata_remaining failed (%s); keeping run_clusters outcome" % bk_exc)
            except Exception:
                pass
    except QNightYielded as y:
        # Fix-Y 2026-08-21: guard #1 o tren da chay TU LAU (truoc _model_ready va
        # build_clusters), nen mot job khac co the da claim trong khoang do.
        # run_clusters claim-then-verify phat hien va nhuong. Day KHONG phai loi:
        # in dung khuon skip cua guard #1 de runner coi la "chay lai lan sau".
        res = {"ok": False, "skipped": "job_running:%s" % y.racer,
               "race_lost_after_claim": True, "incomplete": True}
    except ModelBackendDown as exc:
        res = {"ok": False, "error": "MODEL_BACKEND_DOWN", "error_name": "MODEL_BACKEND_DOWN",
               "message": str(exc), "drained": False, "incomplete": True}
    except MetadataPhaseError as exc:
        res = _failure_payload(exc.error_name, str(exc), job, args.db)
    except Exception as exc:
        res = _failure_payload("METADATA_PHASE_ABORT", "%s: %s" % (type(exc).__name__, exc), job, args.db)
    finally:
        job.cleanup(release_after=args.release_after)
    print(json.dumps(res, ensure_ascii=False))
    if not res.get("ok", False):
        if res.get("deferred") is True and res.get("error_name") in _RUNNER_DEFER_ERROR_NAMES:
            return 0
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
