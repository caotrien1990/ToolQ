#!/usr/bin/env python3
# pyright: reportArgumentType=false, reportIncompatibleMethodOverride=false, reportCallIssue=false
# Justification: 20 PRE-EXISTING pyright errors at this file's current content
# (measured with `pyright bin/clm_librarian_api.py` on 2026-08-07 before any
# edit): 14 reportArgumentType + 5 reportCallIssue + 1
# reportIncompatibleMethodOverride. They arise from deliberate runtime
# late-binding the same way bin/clm_lib/routes_read.py did (see commit
# c8c9e1e): this module binds/rebinds symbols used by routes_read via
# _bind_api_globals() at runtime, so pyright's static view never sees the
# concrete types those call sites use, cascading into Unknown/object
# arguments. Same file-level, rule-scoped disable pattern as c8c9e1e — only
# the rules actually tripped are silenced, only for THIS file; every other
# module stays under standard type checking. No runtime behaviour changes.
# NOTE: the audit spec named `reportSubscriptIssue`; that rule does not exist
# in pyright 1.1.411 (pyright errors with "unknown diagnostic rule"), and the
# actual 20-error counter shows zero subscript-rule hits, so it is intentionally
# omitted here rather than left as a broken comment.
"""HTTP API for clau-mem librarian pre-search/query.

Localhost-only, read-mostly, fail-open by contract. This wraps the sidecar
`librarian.db` so all CAs/council workers can consult memory before search.
"""

from __future__ import annotations

import io
import hashlib
import json
import math
import os
import re
import sqlite3
import sys
import time
import threading
import traceback
import types
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib import error as urlerror
from urllib import request as urlrequest
from urllib.parse import urlparse
from contextlib import closing
from clm_lib import handler_health
from clm_lib.backend_guard import (
    BackendConflictError, CloudNotAllowedForPipeline, backend_error_packet,
)
_HANDLER_RECORD_NOOP = False
try:
    _record_handler_error = handler_health.record
except AttributeError:
    _record_handler_error = lambda *args, **kwargs: None
    print("HANDLER_HEALTH_RECORD_UNAVAILABLE module=clm_librarian_api error=record", file=sys.stderr)
    _HANDLER_RECORD_NOOP = True
# Process-local cloud gatekeeper circuit breaker. A single probe is admitted
# after the open interval; concurrent requests keep using the local fallback.
GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD = 3
GATEKEEPER_CIRCUIT_OPEN_SEC = 30.0
GATEKEEPER_CIRCUIT_HALF_OPEN_COOLDOWN_SEC = 30.0
_GATEKEEPER_CIRCUIT_LOCK = threading.Lock()
_GATEKEEPER_CIRCUIT_FAILURES = 0
_GATEKEEPER_CIRCUIT_OPENED_UNTIL = 0.0
_GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT = False
_GATEKEEPER_CIRCUIT_GENERATION = 0
try:
    if sys.stdout is not None and hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
except (OSError, ValueError):
    pass


from clm_text_integrity import utf8_roundtrip_ok
from clm_lib.error_format import err_type_and_tail
from clm_lib.config import (
    ACTOR_MAX_CHARS,
    ANGRY_LEXICAL_BONUS,
    BIN_PATH,
    BM25_WEIGHT_CHUNK_TEXT,
    BM25_WEIGHT_SUBJECT,
    BM25_WEIGHT_SUBTOPIC,
    BM25_WEIGHT_TAGS,
    DB_PATH,
    DEFAULT_HOST,
    DEFAULT_PORT,
    DEFAULT_PROJECT_A_ROOT,
    DEFAULT_TOP_K,
    GATEKEEPER_MAX_CHARS,
    GATEKEEPER_TIMEOUT_SEC,
    GATE_DATA_NOUN_RE,
    GATE_VERB_RE,
    GENERIC_CODE_TERMS,
    GRAPH_PRESEARCH_MAX_HITS,
    GRAPH_PRESEARCH_MAX_TERMS,
    GRAPH_PRESEARCH_MIN_TERM_LEN,
    GRAPH_PRESEARCH_TIMEOUT_S,
    GREETING_RE,
    HOME,
    is_polling_route,
    LOG_POLLING_ROUTES,
    LATEST_RESPONSE_RE,
    LEXICAL_MIN_DENOM,
    LOG_PATH,
    LOG_EVENT_TIMEOUT_MS,
    MAX_ASK_BODY_BYTES,
    MAX_BODY_BYTES,
    MAX_QUERY_CHARS,
    NEGATION_QUERY_RE,
    NEGATION_QUERY_RE_S17,
    QUERY_STOPWORDS,
    rotate_log_if_needed,
    RULE_BRIDGE_REFRESH,
    RULE_BRIDGE_REFRESH_INTERVAL_SEC,
    SCHEMA_HINT_BASE_SCORE,
    SCHEMA_HINT_PAYLOAD_BONUS,
    SCHEMA_HINT_RE,
    SCHEMA_HINT_TERM_BONUS,
    SCHEMA_HINT_TOOLS_BONUS,
    SEARCH_ACTION_RE,
    SOURCE_BIN_PATH,
    VECTOR_ANGRY_BOOST,
    VECTOR_SCORE_MIN,
    WEAK_HIT_SCORE_THRESHOLD,
    _env_float,
)
from clm_lib.cache import (
    get_log_event_status,
    get_zone_taxonomy_cache,
    invalidate_zone_taxonomy_cache,
    record_log_event_failure,
    set_log_event_status,
    set_zone_taxonomy_cache,
)
from clm_lib.store import _connect_db_path, connect, connect_readonly
from clm_lib.sql_identifiers import quote_ident_strict as quote_ident
from clm_lib.schema import SCHEMA_VERSION, ensure_schema, servable_point_sql
from clm_lib.ask_planner import askfix_s06_enabled, truncate_excerpt

# STT-18: in-process observability for fail-open log_event. These let /health
# reveal silent audit-logging failures without crashing the request path.
# State is stored in clm_lib.cache; module attribute shims below preserve external compatibility.
_DEFAULT_SUBZONE_TAXONOMY: dict[str, tuple[str, ...]] = {
    "Z1": ("meta", "plan"),
    "Z2": ("rules", "skills", "schema", "aliases", "regex"),
    "Z3": ("docs", "code", "manual"),
    "Z4": ("clau_mem",),
}
BUILTIN_ZONES = frozenset(_DEFAULT_SUBZONE_TAXONOMY)


class _CacheShimModule(types.ModuleType):
    def __getattr__(self, name: str) -> Any:
        if name == "LOG_EVENT_FAILURES":
            return get_log_event_status()[0]
        if name == "LAST_LOG_EVENT_ERROR":
            return get_log_event_status()[1]
        raise AttributeError(name)

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "LOG_EVENT_FAILURES":
            _, last_error = get_log_event_status()
            set_log_event_status(int(value), last_error)
            return
        if name == "LAST_LOG_EVENT_ERROR":
            failures, _ = get_log_event_status()
            set_log_event_status(failures, value)
            return
        super().__setattr__(name, value)


sys.modules[__name__].__class__ = _CacheShimModule


def _seed_zones_table(conn: sqlite3.Connection) -> None:
    """Seed the built-in taxonomy after canonical schema migration."""
    ensure_schema(conn)
    now_ts = utc_now()
    conn.executemany(
        "INSERT OR IGNORE INTO zones(name, description, subzones_json, auto_update, rank, created_at) VALUES(?,?,?,?,?,?)",
        [
            ("Z1", "meta/plan", '["meta","plan"]', 0, 1, now_ts),
            ("Z2", "rules/skills/schema/aliases/regex", '["rules","skills","schema","aliases","regex"]', 1, 2, now_ts),
            ("Z3", "docs/code/manual", '["docs","code","manual"]', 0, 3, now_ts),
            ("Z4", "current-project memory", '["clau_mem"]', 0, 4, now_ts),
        ],
    )


def invalidate_zone_cache() -> None:
    invalidate_zone_taxonomy_cache()


def subzone_taxonomy(conn: sqlite3.Connection) -> dict[str, tuple[str, ...]]:
    """Load zone->subzones from DB, cached in-process. Invalidated on /zone mutations."""
    cached = get_zone_taxonomy_cache()
    if cached is not None:
        return cached
    result: dict[str, tuple[str, ...]] = {}
    try:
        for name, sz_json in conn.execute("SELECT name, subzones_json FROM zones").fetchall():
            import json as _json
            try:
                subs = tuple(_json.loads(sz_json or "[]"))
            except Exception:
                subs = ()
            result[name.upper()] = subs
    except sqlite3.OperationalError:
        # zones table not created yet - fall back to defaults below
        pass
    if not result:
        # Fallback to built-in defaults if zones table empty/missing
        result = dict(_DEFAULT_SUBZONE_TAXONOMY)
    set_zone_taxonomy_cache(result)
    return result


# Backward-compat aliases (now dynamic, read from cache or fallback above)
def SUBZONE_TAXONOMY_get(zone: str | None, conn: sqlite3.Connection | None = None) -> tuple[str, ...]:
    if conn is None:
        # Use fallback without DB (for early callers; cache may be populated)
        cached = get_zone_taxonomy_cache()
        if cached is not None:
            return cached.get((zone or "").upper(), ())
        return _DEFAULT_SUBZONE_TAXONOMY.get((zone or "").upper(), ())
    return subzone_taxonomy(conn).get((zone or "").upper(), ())


def ALL_SUBZONES_get(conn: sqlite3.Connection | None = None) -> tuple[str, ...]:
    tax = subzone_taxonomy(conn) if conn else (get_zone_taxonomy_cache() or _DEFAULT_SUBZONE_TAXONOMY)
    return tuple(sorted({sub for values in tax.values() for sub in values}))


class InvalidSubzone(ValueError):
    pass


class PayloadTooLargeError(ValueError):
    pass


class UnsupportedMediaTypeError(ValueError):
    """STT-23: declared Content-Type is present but not JSON-ish -> HTTP 415.

    Subclasses ValueError so legacy callers (and existing tests) that only
    catch ValueError keep working, while do_POST can map it to 415."""
    pass


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


# I1 phan luong: /query|/pre_search|/ask giu interactive_gate (holders+TTL).
# Writers (qnight/qsleep/p5) poll active() roi cho; request xong release -> resume ngay.
# Khong ghi qnight_pause.json. Fail-open. Gate path: clm_lib.interactive_hold.GATE_PATH.


def touch_interactive_gate(reason: str = "query") -> None:
    """Compat shim: one-shot TTL bump. Prefer InteractiveHold on HTTP routes."""
    try:
        from clm_lib.interactive_hold import hold
        hold(reason)
    except Exception:
        pass  # fail-open: gate la toi uu, khong duoc lam hong request


def source_sha256() -> str:
    try:
        return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    except Exception:
        return ""


RUNTIME_SOURCE_SHA256 = source_sha256()


def clean_space(text: str) -> str:
    return re.sub(r"\s+", " ", str(text or "")).strip()


def _display_error_text(raw: Any, error_class: Any = None) -> str | None:
    """Make an upstream error string safe to show on a dashboard tile.

    The gateway may surface the raw body of an upstream error page (an
    nginx 502 page, say) as upstream_last_error. Truncation alone does
    not make that displayable: the first 120 chars are still markup.
    Rules:
    - empty input -> None (callers keep their "no error" shape);
    - text with no real HTML tag -> returned unchanged, capped at 120
      chars. A "real" tag is "<" or "</" immediately followed by a
      letter (HTML comments count too); a comparison such as
      "latency < 5s and rising > threshold" is plain text, never a
      tag, and survives verbatim (G3b L-1);
    - text that IS an HTML document -> replaced by a short label: the
      first HTTP status phrase found in the stripped text (e.g.
      "502 Bad Gateway"); if no status code can be found,
      "upstream <error_class>" (or "upstream error"). A document is
      recognised strictly: after lstrip it starts with <html,
      <!DOCTYPE, <head, <body or <title, or it contains a <title>
      tag anywhere;
    - other text with stray real tags mixed in -> tags stripped,
      words kept, whitespace collapsed, capped at 120 chars. A lone
      leading tag followed by plain text lands here, NOT in the
      document branch, so its words survive (G3b L-2).
    Verdict data (ok / upstream_ok / status / class) is never touched
    here; this only rewrites the human-facing description string.
    """
    text = str(raw or "")
    if not text.strip():
        return None
    tag_pattern = r"<!--.*?-->|</?[a-zA-Z][^>]*>"
    if not re.search(tag_pattern, text, flags=re.DOTALL):
        return text[:120]
    stripped = clean_space(re.sub(tag_pattern, " ", text, flags=re.DOTALL))
    is_document = text.lstrip().lower().startswith(
        ("<html", "<!doctype", "<head", "<body", "<title")
    ) or "<title" in text.lower()
    if is_document:
        match = re.search(
            r"\b([45]\d\d)\b(?:\s+([A-Z][a-z]+(?:\s+[A-Z][a-z]+){0,3}))?",
            stripped)
        if match:
            label = match.group(1) + (
                " " + match.group(2) if match.group(2) else "")
            return label.strip()[:120]
        cls = clean_space(str(error_class or ""))
        return (f"upstream {cls}" if cls else "upstream error")[:120]
    if not stripped:
        cls = clean_space(str(error_class or ""))
        return (f"upstream {cls}" if cls else "upstream error")[:120]
    return stripped[:120]


def norm_actor(value: Any) -> str:
    """STT-22: normalize an actor/agent label (clean + truncate) consistently."""
    return clean_space(value or "unknown")[:ACTOR_MAX_CHARS]


def norm_agent(value: Any) -> str:
    """STT-22: normalize an agent_id for preview logging (empty stays empty)."""
    text = clean_space(value or "")
    return text[:ACTOR_MAX_CHARS] if text else ""


def clamp_int(value: Any, default: int, low: int, high: int) -> int:
    try:
        parsed = int(value)
    except Exception:
        parsed = default
    return max(low, min(high, parsed))


def normalize_ints(value: Any) -> list[int]:
    if value is None:
        return []
    if isinstance(value, int):
        values = [value]
    elif isinstance(value, str):
        values = [part for part in re.split(r"[,\s]+", value) if part]
    elif isinstance(value, (list, tuple, set)):
        values = list(value)
    else:
        values = [value]
    out: list[int] = []
    for item in values:
        try:
            parsed = int(item)
        except (TypeError, ValueError):
            continue
        if parsed > 0 and parsed not in out:
            out.append(parsed)
    return out


def require_text(body: dict[str, Any], keys: tuple[str, ...]) -> str:
    for key in keys:
        value = clean_space(body.get(key) or "")
        if value:
            if len(value) > MAX_QUERY_CHARS:
                raise PayloadTooLargeError(f"{key} exceeds {MAX_QUERY_CHARS} characters")
            return value
    raise ValueError(f"missing required field: one of {', '.join(keys)}")


def split_query_chunks(text: str, limit: int = MAX_QUERY_CHARS) -> list[str]:
    text = clean_space(text)
    if not text:
        return []
    if len(text) <= limit:
        return [text]
    chunks: list[str] = []
    current: list[str] = []
    current_len = 0
    parts = re.split(r"(?<=[.!?。！？\n])\s+|(?:\s+-\s+)", text)
    for part in parts:
        part = clean_space(part)
        if not part:
            continue
        if len(part) > limit:
            if current:
                chunks.append(clean_space(" ".join(current)))
                current = []
                current_len = 0
            for start in range(0, len(part), limit):
                chunks.append(part[start : start + limit])
            continue
        if current and current_len + len(part) + 1 > limit:
            chunks.append(clean_space(" ".join(current)))
            current = [part]
            current_len = len(part)
        else:
            current.append(part)
            current_len += len(part) + 1
    if current:
        chunks.append(clean_space(" ".join(current)))
    return chunks[:8]


def load_settings() -> dict[str, Any]:
    settings_path = HOME / "settings.json"
    try:
        settings = json.loads(settings_path.read_text(encoding="utf-8"))
        return settings if isinstance(settings, dict) else {}
    except Exception:
        return {}


def _gatekeeper_circuit_enter(threshold: int | None = None) -> tuple[bool, str, int]:
    global _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT
    threshold = threshold or _gatekeeper_breaker_threshold()
    now = time.monotonic()
    with _GATEKEEPER_CIRCUIT_LOCK:
        generation = _GATEKEEPER_CIRCUIT_GENERATION
        if now < _GATEKEEPER_CIRCUIT_OPENED_UNTIL:
            return False, "gatekeeper_circuit_open", generation
        # An existing probe remains exclusive even if env raises the threshold.
        if _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT:
            return False, "gatekeeper_circuit_half_open", generation
        if _GATEKEEPER_CIRCUIT_OPENED_UNTIL or _GATEKEEPER_CIRCUIT_FAILURES >= threshold:
            _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT = True
            return True, "half_open_probe", generation
        return True, "closed", generation


def _gatekeeper_circuit_succeed(generation: int) -> None:
    global _GATEKEEPER_CIRCUIT_FAILURES, _GATEKEEPER_CIRCUIT_OPENED_UNTIL, _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT, _GATEKEEPER_CIRCUIT_GENERATION
    with _GATEKEEPER_CIRCUIT_LOCK:
        if generation != _GATEKEEPER_CIRCUIT_GENERATION:
            return
        if _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT:
            _GATEKEEPER_CIRCUIT_GENERATION += 1
        _GATEKEEPER_CIRCUIT_FAILURES = 0
        _GATEKEEPER_CIRCUIT_OPENED_UNTIL = 0.0
        _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT = False


def _gatekeeper_circuit_fail(generation: int, threshold: int, open_sec: float) -> None:
    global _GATEKEEPER_CIRCUIT_FAILURES, _GATEKEEPER_CIRCUIT_OPENED_UNTIL, _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT, _GATEKEEPER_CIRCUIT_GENERATION
    with _GATEKEEPER_CIRCUIT_LOCK:
        if generation != _GATEKEEPER_CIRCUIT_GENERATION:
            return
        was_probe = _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT
        _GATEKEEPER_CIRCUIT_FAILURES += 1
        _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT = False
        if was_probe or _GATEKEEPER_CIRCUIT_FAILURES >= threshold:
            _GATEKEEPER_CIRCUIT_OPENED_UNTIL = time.monotonic() + open_sec
            _GATEKEEPER_CIRCUIT_GENERATION += 1


def _gatekeeper_timeout_s() -> float:
    value = _env_float("CLM_LIBRARIAN_GATEKEEPER_TIMEOUT_SEC", GATEKEEPER_TIMEOUT_SEC)
    return min(120.0, max(0.1, value)) if math.isfinite(value) else GATEKEEPER_TIMEOUT_SEC


def _gatekeeper_breaker_threshold() -> int:
    try:
        return max(1, int(os.environ.get("CLM_LIBRARIAN_GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD", GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD)))
    except (TypeError, ValueError):
        return GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD


def openrouter_gatekeeper(gate_text: str, memory_query: str) -> dict[str, Any]:
    threshold = _gatekeeper_breaker_threshold()
    open_sec = _env_float("CLM_LIBRARIAN_GATEKEEPER_CIRCUIT_OPEN_SEC", GATEKEEPER_CIRCUIT_OPEN_SEC)
    open_sec = min(3600.0, max(0.1, open_sec)) if math.isfinite(open_sec) else GATEKEEPER_CIRCUIT_OPEN_SEC
    settings = load_settings()
    if not isinstance(settings, dict):
        settings = {}
    api_key = (
        os.environ.get("CLM_LIBRARIAN_GATEKEEPER_API_KEY")
        or os.environ.get("CLM_LIBRARIAN_OPENROUTER_API_KEY")
        or os.environ.get("OPENROUTER_API_KEY")
        or settings.get("CLAUDE_MEM_OPENROUTER_API_KEY")
        or ""
    )
    model = (
        os.environ.get("CLM_LIBRARIAN_GATEKEEPER_MODEL")
        or settings.get("CLAUDE_MEM_OPENROUTER_MODEL")
        or "deepseek/deepseek-v4-flash"
    )
    if not api_key:
        return {"available": False, "mode": "fallback", "decision": "", "reason": "missing_openrouter_api_key"}

    allowed, circuit_state, generation = _gatekeeper_circuit_enter(threshold)
    if not allowed:
        return {"available": False, "mode": "fallback", "decision": "", "reason": circuit_state}
    transport_ok = False
    settled = False
    try:
        task_text = clean_space(gate_text)[:GATEKEEPER_MAX_CHARS]
        payload = {
            "model": model,
            "messages": [
                {
                    "role": "system",
                    "content": (
                        "You are the local clau-mem librarian gatekeeper. "
                        "Decide whether the user/agent action needs searching old memory, sessions, logs, files, history, "
                        "project rules, council context, prior decisions, or any local/external data before answering. "
                        "Return ONLY compact JSON with keys: decision ('search' or 'no'), query, reason. "
                        "Use 'search' for Vietnamese or English requests like find/tim/kiem/tra cuu/xem/doc/list/check latest session/response/history/rule/context. "
                        "Use 'no' for simple greetings, pure generation, or tasks answerable without prior data."
                    ),
                },
                {
                    "role": "user",
                    "content": f"Action/prompt:\n{task_text}\n\nDefault query:\n{clean_space(memory_query)[:1000]}",
                },
            ],
            "temperature": 0,
            "max_tokens": 256,
            "response_format": {"type": "json_object"},
        }
        _gk_base = os.environ.get("CLM_LIBRARIAN_GATEKEEPER_API_BASE", "").strip().rstrip("/")
        _gk_url = (_gk_base + ("/chat/completions" if _gk_base.endswith("/v1") else "/v1/chat/completions")) if _gk_base else "https://openrouter.ai/api/v1/chat/completions"
        req = urlrequest.Request(
            _gk_url,
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
                "HTTP-Referer": settings.get("CLAUDE_MEM_OPENROUTER_SITE_URL") or "http://127.0.0.1:8082",
                "X-Title": settings.get("CLAUDE_MEM_OPENROUTER_APP_NAME") or "claude-mem",
            },
            method="POST",
        )
        with urlrequest.urlopen(req, timeout=_gatekeeper_timeout_s()) as response:
            if getattr(response, "status", 200) != 200:
                raise OSError("gatekeeper unexpected HTTP status")
            raw = response.read(1048577)
            if len(raw) > 1048576:
                raise ValueError("gatekeeper response exceeds 1 MiB")
        transport_ok = True
        data = json.loads(raw.decode("utf-8"))
        choices = data.get("choices") if isinstance(data, dict) else None
        if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
            raise ValueError("gatekeeper invalid choices")
        message = choices[0].get("message")
        content = message.get("content") if isinstance(message, dict) else None
        if not isinstance(content, str) or not content.strip():
            raise ValueError("openrouter_gatekeeper_empty_content")
        parsed = json.loads(content)
        if not isinstance(parsed, dict) or any(
            key in parsed and not isinstance(parsed[key], str) for key in ("decision", "query", "reason")
        ):
            raise ValueError("gatekeeper invalid decision object")
        decision = clean_space(parsed.get("decision", "")).casefold()
        if decision not in {"search", "no"}:
            raise ValueError("gatekeeper invalid decision")
        query = clean_space(parsed.get("query") or memory_query)[:MAX_QUERY_CHARS]
        reason = clean_space(parsed.get("reason") or "llm_gatekeeper")
        _gatekeeper_circuit_succeed(generation)
        settled = True
        return {
            "available": True,
            "mode": "openrouter",
            "model": model,
            "decision": decision,
            "query": query,
            "reason": reason[:240],
        }
    except Exception as exc:
        if isinstance(exc, urlerror.HTTPError):
            exc.close()
        # A model formatting failure is not a transport outage.
        if transport_ok:
            _gatekeeper_circuit_succeed(generation)
        else:
            _gatekeeper_circuit_fail(generation, threshold, open_sec)
        settled = True
        from clm_lib.error_format import err_type_and_tail
        log_event({"kind": "gatekeeper_error", "mode": "openrouter", "model": model, "circuit_state": circuit_state, "error": err_type_and_tail(exc, 500)})
        return {"available": False, "mode": "fallback", "decision": "", "reason": f"gatekeeper_error: {type(exc).__name__}"}
    finally:
        # Cancellation/BaseException must never strand a half-open probe.
        if not settled:
            _gatekeeper_circuit_fail(generation, threshold, open_sec)


def local_librarian_gatekeeper(gate_text: str, memory_query: str) -> dict[str, Any]:
    text = clean_space(gate_text)
    text_l = text.casefold()
    # STT-6: require a whole-word search verb, a whole-word data noun, AND at
    # least one meaningful (non-stopword) query term before committing to
    # "search" — the broad regexes alone over-trigger on substrings.
    strong_search = bool(
        GATE_VERB_RE.search(text)
        and GATE_DATA_NOUN_RE.search(text)
        and important_query_terms(text)
    )
    if strong_search:
        return {
            "available": True,
            "mode": "local_librarian",
            "decision": "search",
            "query": clean_space(memory_query)[:MAX_QUERY_CHARS],
            "reason": "local gate found data-gathering verb plus data/context noun",
            "confidence": "high",
        }
    if len(text_l) <= 160 and GREETING_RE.search(text) and not SEARCH_ACTION_RE.search(text):
        return {
            "available": True,
            "mode": "local_librarian",
            "decision": "no",
            "query": clean_space(memory_query)[:MAX_QUERY_CHARS],
            "reason": "local gate found simple greeting/non-data prompt",
            "confidence": "high",
        }
    return {
        "available": False,
        "mode": "local_librarian",
        "decision": "",
        "query": clean_space(memory_query)[:MAX_QUERY_CHARS],
        "reason": "ambiguous",
        "confidence": "low",
    }


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


_LOG_WRITE_LOCK = threading.RLock()


def log_event(event: dict[str, Any], *, durable: bool = False) -> bool:
    """Return persistence success; durable callers must gate work on this result."""
    try:
        if not durable and event.get("kind") == "access":
            msg = event.get("message", "")
            if any(pr in msg for pr in LOG_POLLING_ROUTES):
                return True
        line = json.dumps({"ts": utc_now(), **event}, ensure_ascii=False) + "\n"
        # Rotation and append share the lock so concurrent requests cannot move
        # an audit file while another thread is still writing its intent.
        with _LOG_WRITE_LOCK:
            rotate_log_if_needed()
            LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
            with LOG_PATH.open("a", encoding="utf-8") as handle:
                if handle.write(line) != len(line):
                    raise OSError("incomplete audit write")
                if durable:
                    handle.flush()
                    os.fsync(handle.fileno())
        return True
    except Exception as exc:
        record_log_event_failure(f"{type(exc).__name__}: {exc}")
        return False


def _log_event_with_timeout(event: dict[str, Any], *, durable: bool = False) -> str:
    """Run log_event with a timeout. Returns "ok", "failed", or "timeout".

    Sprint 2 (2026-10-09): the audit path must not block request dispatch.
    On timeout the caller should warn to stderr (NOT via log_event, which may
    be hung) and continue fail-open.
    """
    _result: list = []

    def _run() -> None:
        try:
            _result.append(log_event(event, durable=durable))
        except Exception:
            _result.append(False)

    _t = threading.Thread(target=_run, daemon=True)
    _t.start()
    _t.join(timeout=LOG_EVENT_TIMEOUT_MS / 1000.0)
    if _t.is_alive():
        sys.stderr.write(
            f"[clm_librarian] log_event_timeout_ms={LOG_EVENT_TIMEOUT_MS} "
            f"event_kind={event.get('kind')} proceeding fail-open\n"
        )
        return "timeout"
    return "ok" if _result and _result[0] is True else "failed"


def exception_event(kind: str, exc: Exception, **context: Any) -> dict[str, Any]:
    trace = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    if len(trace) > 12000:
        trace = trace[-12000:]
    event: dict[str, Any] = {
        "kind": kind,
        "error": str(exc),
        "error_name": type(exc).__name__,
        "traceback": trace,
        "traceback_sha256": hashlib.sha256(trace.encode("utf-8", errors="replace")).hexdigest(),
    }
    if context:
        event["context"] = context
    return event




def ensure_bin_path() -> None:
    for path in (BIN_PATH, SOURCE_BIN_PATH):
        if path in sys.path:
            sys.path.remove(path)
    if BIN_PATH != SOURCE_BIN_PATH and Path(BIN_PATH).exists():
        sys.path.insert(0, BIN_PATH)
    sys.path.insert(0, SOURCE_BIN_PATH)


def ensure_api_tables(conn: sqlite3.Connection) -> None:
    ensure_schema(conn)
    migration_version = 2026062801
    applied = {int(r[0]) for r in conn.execute("SELECT version FROM schema_versions")}
    if migration_version not in applied and "raw_turns" in {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}:
        now = utc_now()
        conn.execute(
            "INSERT OR IGNORE INTO zone_index(raw_turn_id, zone, subzone, ingested_at) "
            "SELECT id, COALESCE(NULLIF(TRIM(zone), ''), 'Z3'), NULL, COALESCE(created_at, ?) FROM raw_turns",
            (now,),
        )
        conn.execute("INSERT OR IGNORE INTO schema_versions(version, applied_at) VALUES(?, ?)", (migration_version, now))
    _seed_zones_table(conn)
    conn.commit()

FILTER_TABLES = ("raw_turns", "distilled_points", "rag_chunks", "vector_chunks")


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({quote_ident(table)})")}


def ensure_filter_schema(conn: sqlite3.Connection) -> None:
    ensure_schema(conn)
    conn.commit()

def _int_list(values: Any) -> list[int]:
    if values is None:
        return []
    items = values.split(",") if isinstance(values, str) else values if isinstance(values, (list, tuple, set)) else [values]
    out: set[int] = set()
    for value in items:
        if isinstance(value, str) and re.fullmatch(r"[0-9]+", value.strip()):
            value = int(value.strip())
        if isinstance(value, bool) or not isinstance(value, int) or not 0 < value <= 9223372036854775807:
            raise ValueError("filter selectors must contain positive integer IDs")
        out.add(value)
    return sorted(out)


def resolve_filter_targets(conn: sqlite3.Connection, body: dict[str, Any]) -> tuple[dict[str, list[int]], list[int], str]:
    """Resolve a selector (raw_turn_ids / chunk_ids / query text) into per-table
    soft-deletable ids. Only rows not already soft-deleted are returned."""
    raw_turn_ids: set[int] = set(_int_list(body.get("raw_turn_ids")))
    raw_turn_ids.update(_int_list(body.get("raw_turn_id")))
    explicit_chunk_ids: set[int] = set(_int_list(body.get("chunk_ids")))
    explicit_chunk_ids.update(_int_list(body.get("id")))
    query = clean_space(body.get("query") or body.get("q") or "")
    if query:
        literal = query.replace("!", "!!").replace("%", "!%").replace("_", "!_")
        like = f"%{literal}%"
        for r in conn.execute(
            "SELECT id FROM raw_turns WHERE deleted_at IS NULL "
            "AND (user_prompt LIKE ? ESCAPE '!' OR assistant_response LIKE ? ESCAPE '!')",
            (like, like),
        ):
            raw_turn_ids.add(int(r[0]))
        for r in conn.execute(
            "SELECT raw_turn_id FROM rag_chunks WHERE deleted_at IS NULL AND raw_turn_id IS NOT NULL "
            "AND (subject LIKE ? ESCAPE '!' OR subtopic LIKE ? ESCAPE '!' OR chunk_text LIKE ? ESCAPE '!')",
            (like, like, like),
        ):
            raw_turn_ids.add(int(r[0]))
        for r in conn.execute(
            "SELECT raw_turn_id FROM distilled_points WHERE deleted_at IS NULL AND raw_turn_id IS NOT NULL "
            "AND (subject LIKE ? ESCAPE '!' OR subtopic LIKE ? ESCAPE '!' OR point LIKE ? ESCAPE '!' OR evidence_snippet LIKE ? ESCAPE '!')",
            (like, like, like, like),
        ):
            raw_turn_ids.add(int(r[0]))

    # Match the complete soft_delete_subtree lineage, including children of
    # already tombstoned parents. Preview must cover every table delete touches.
    tables = ("raw_turns", "distilled_points", "rag_chunks", "vector_chunks",
              "vector_chunks_v2", "vector_chunks_semantic")
    targets: dict[str, set[int]] = {t: set() for t in tables}
    ph = "SELECT value FROM json_each(?)"
    roots = json.dumps(sorted(raw_turn_ids))
    point_ids = [int(r[0]) for r in conn.execute(
        f"SELECT id FROM distilled_points WHERE raw_turn_id IN ({ph})", (roots,))]
    points = json.dumps(point_ids)
    chunk_ids = set(explicit_chunk_ids)
    chunk_ids.update(int(r[0]) for r in conn.execute(
        f"SELECT id FROM rag_chunks WHERE raw_turn_id IN ({ph}) OR point_id IN ({ph})", (roots, points)))
    chunks = json.dumps(sorted(chunk_ids))
    for table, ids in (("raw_turns", roots), ("distilled_points", points), ("rag_chunks", chunks)):
        targets[table].update(int(r[0]) for r in conn.execute(
            f"SELECT id FROM {table} WHERE deleted_at IS NULL AND id IN ({ph})", (ids,)))
    for table in tables[3:]:
        columns = {str(r[1]) for r in conn.execute(f"PRAGMA table_info({table})")}
        if "deleted_at" not in columns:
            continue
        clauses, values = [], []
        for column, ids in (("raw_turn_id", roots), ("chunk_id", chunks)):
            if column in columns:
                clauses.append(f"{column} IN ({ph})")
                values.append(ids)
        if clauses:
            targets[table].update(int(r[0]) for r in conn.execute(
                f"SELECT id FROM {table} WHERE deleted_at IS NULL AND (" + " OR ".join(clauses) + ")", values))
    resolved = {t: sorted(v) for t, v in targets.items()}
    return resolved, sorted(raw_turn_ids), query


def filter_preview_field_hint() -> dict[str, str]:
    return {
        "id": "rag_chunks.id selector (legacy chunk id)",
        "chunk_ids": "rag_chunks.id selector list",
        "raw_turn_id": "raw_turns.id selector with cascade to distilled/rag/vector rows",
        "raw_turn_ids": "raw_turns.id selector list with cascade",
    }


def filter_preview_no_match_hint() -> str:
    return "No match: use raw_turn_id/raw_turn_ids for raw_turn ids; id/chunk_ids target rag_chunks.id."

def _preview_samples(conn: sqlite3.Connection, targets: dict[str, list[int]], limit: int) -> list[dict[str, Any]]:
    samples: list[dict[str, Any]] = []
    rag_ids = targets.get("rag_chunks") or []
    if rag_ids:
        ids = rag_ids[:limit]
        ph = ",".join("?" * len(ids))
        for r in conn.execute(
            f"SELECT id, raw_turn_id, subject, subtopic, chunk_text FROM rag_chunks WHERE id IN ({ph})",
            ids,
        ):
            samples.append(
                {
                    "table": "rag_chunks",
                    "id": int(r["id"]),
                    "raw_turn_id": r["raw_turn_id"],
                    "subject": r["subject"],
                    "snippet": truncate_excerpt(clean_space(r["chunk_text"]), 300),
                }
            )
    raw_ids = targets.get("raw_turns") or []
    if raw_ids and len(samples) < limit:
        ids = raw_ids[: limit - len(samples)]
        ph = ",".join("?" * len(ids))
        for r in conn.execute(
            f"SELECT id, writer, user_prompt, assistant_response FROM raw_turns WHERE id IN ({ph})",
            ids,
        ):
            samples.append(
                {
                    "table": "raw_turns",
                    "id": int(r["id"]),
                    "writer": r["writer"],
                    "snippet": (truncate_excerpt(clean_space(r["user_prompt"]), 160) + " || " + truncate_excerpt(clean_space(r["assistant_response"]), 160)),
                }
            )
    return samples


from clm_lib.sparse import sparse_query

from clm_lib.routes_read import (
    handle_health,
    handle_maintenance_diagnostics,
    handle_observability,
    handle_provenance,
    handle_help,
    handle_filter_preview,
    handle_pre_search,
    handle_query,
    handle_machine_cluster_report,
    handle_graph3d,
    handle_ask,
    handle_ingest_status,
    handle_candidate_queue_preview,
    handle_browse,
    handle_review_list,
    handle_ops_mode_status,
    handle_ops_progress,
    handle_ops_diagnose,
    handle_ops_log_translate,
    handle_qjobs_status,
    handle_qjobs_finals,
    handle_qjobs_finals_view,
    handle_zone_list,
    handle_ui_zones,
    handle_ui_watched,
)


from clm_lib.routes_write import (
    initialize_qagent_control,
    qagent_control_token,
    lock_qagent_control,
    handle_qagent_status,
    handle_qagent_models,
    handle_qagent_save,
    handle_qagent_probe,
    handle_qagent_mode,
    handle_qnight_backend,
    handle_ask_pref,
)
from clm_lib.routes_write import (
    handle_filter_delete,
    handle_filter_undo,
    handle_filter_purge,
    handle_qwen_feedback,
    handle_librarian_adjudication,
    handle_capture,
    handle_ingest_path,
    handle_review_ingest,
    handle_review_apply,
    handle_review_reject,
    handle_ops_qsleep,
    handle_ops_qwake,
    handle_ops_set_mode,
    handle_ops_bm25,
    handle_ops_qpause,
    handle_qjobs_run,
    handle_qjobs_run_qnight,
    handle_qjobs_pause,
    handle_qjobs_resume,
    handle_qjobs_apply_all,
    handle_zone_create,
    handle_zone_delete,
    handle_zone_watch,
    handle_zone_unwatch,
    handle_clear_zone,
)


def _rebuild_rag_fts(conn: sqlite3.Connection, force_full: bool = False) -> dict[str, Any]:
    """Maintain the own-content FTS5 index from surviving rag_chunks rows.

    Incremental by default: prune FTS rows whose source rag_chunk is soft-deleted or
    missing, then insert only delta rows not already present in the FTS index. Set
    ``force_full=True`` or env ``CLM_FTS_FORCE_FULL=1`` to fall back to the original
    full DELETE + re-insert-all rebuild path.
    """
    conn.execute(
        "CREATE VIRTUAL TABLE IF NOT EXISTS rag_chunks_fts USING fts5("
        "chunk_text, subject, subtopic, tags, "
        "tokenize='unicode61 remove_diacritics 2')"
    )
    if force_full or os.environ.get("CLM_FTS_FORCE_FULL") == "1":
        conn.execute("DELETE FROM rag_chunks_fts")
        conn.execute(
            "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) "
            "SELECT id, COALESCE(chunk_text,''), COALESCE(subject,''), COALESCE(subtopic,''), COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') "
            "FROM rag_chunks WHERE deleted_at IS NULL"
        )
        total = conn.execute("SELECT COUNT(*) FROM rag_chunks_fts").fetchone()[0]
        return {"mode": "full", "pruned": -1, "inserted": int(total)}
    stale_where = (
        "r.id IS NULL OR r.deleted_at IS NOT NULL "
        "OR f.chunk_text <> COALESCE(r.chunk_text,'') "
        "OR f.subject <> COALESCE(r.subject,'') "
        "OR f.subtopic <> COALESCE(r.subtopic,'') "
        "OR f.tags <> COALESCE(r.tags_json,'') || ' ' || COALESCE(r.aliases_json,'')"
    )
    stale = conn.execute(
        "SELECT COUNT(*) FROM rag_chunks_fts f "
        "LEFT JOIN rag_chunks r ON r.id = f.rowid WHERE " + stale_where
    ).fetchone()[0]
    if stale:
        conn.execute(
            "DELETE FROM rag_chunks_fts WHERE rowid IN ("
            "SELECT f.rowid FROM rag_chunks_fts f "
            "LEFT JOIN rag_chunks r ON r.id = f.rowid WHERE " + stale_where + ")"
        )
    delta = conn.execute(
        "SELECT COUNT(*) FROM rag_chunks r "
        "WHERE r.deleted_at IS NULL AND r.id NOT IN (SELECT rowid FROM rag_chunks_fts)"
    ).fetchone()[0]
    if delta:
        conn.execute(
            "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) "
            "SELECT id, COALESCE(chunk_text,''), COALESCE(subject,''), COALESCE(subtopic,''), COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') "
            "FROM rag_chunks r "
            "WHERE r.deleted_at IS NULL AND r.id NOT IN (SELECT rowid FROM rag_chunks_fts)"
        )
    return {"mode": "incremental", "pruned": int(stale), "inserted": int(delta)}


def handle_fts_maintain(body: dict[str, Any]) -> dict[str, Any]:
    """POST /fts_maintain — prune stale rag_chunks_fts rows (soft-deleted / missing
    source rag_chunk) and add missing active rows. Incremental by default;
    {"force_full": true} or env CLM_FTS_FORCE_FULL=1 = full DELETE-all + reinsert."""
    force_full = bool(body.get("force_full")) if isinstance(body, dict) else False
    conn = connect()
    try:
        res = _rebuild_rag_fts(conn, force_full=force_full)
        conn.commit()
        return {"ok": True, "result": "fts_maintain", **res}
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": err_type_and_tail(exc, 200)}
    finally:
        conn.close()


def _rule_project_root() -> Path:
    return Path(os.environ.get("CLM_RULE_PROJECT_A_ROOT", DEFAULT_PROJECT_A_ROOT))


def default_rule_paths() -> list[tuple[Path, str]]:
    """STT-20/21: rule-bridge sources. Configurable via env, with the original
    hardcoded layout as defaults (Path.home() == C:\\Users\\ADMIN preserves them).

    Full override: CLM_RULE_PATHS_JSON = '[["C:/path/file.md","scope"], ...]'.
    Project root override: CLM_RULE_PROJECT_A_ROOT."""
    override = os.environ.get("CLM_RULE_PATHS_JSON")
    if override:
        try:
            data = json.loads(override)
            paths = [(Path(p), str(scope)) for p, scope in data]
            if paths:
                return paths
        except Exception as exc:
            log_event({"kind": "rule_paths_override_error", "error": err_type_and_tail(exc, 300)})
    project_a = _rule_project_root()
    home = Path(os.environ.get("USERPROFILE") or Path.home())
    return [
        (project_a / ".council" / "council_config.json", "council"),
        (project_a / ".ToolA_Skill" / "24_council_tr.md", "leader"),
        (project_a / "AGENT_BOOTSTRAP_PROMPT.md", "core"),
        (project_a / "code_tools.py", "tool_schema"),
        (home / ".codex" / "AGENTS.md", "codo"),
        (home / ".claude" / "CLAUDE.md", "clau"),
        (home / ".commandcode" / "AGENTS.md", "comc"),
        (home / ".config" / "opencode" / "AGENTS.md", "opec"),
        (home / "AppData" / "Local" / "hermes" / "SOUL.md", "hermc"),
        (home / ".cline" / "AGENTS.md", "cline"),
    ]


# STT-20/21: throttle rule-bridge refresh to cut per-request stat churn.
_LAST_RULE_REFRESH: dict[str, Any] = {"ts": 0.0, "stats": {"seen": 0, "updated": 0, "purged": 0}}


def refresh_rule_bridge_throttled(conn: sqlite3.Connection) -> dict[str, int]:
    """Refresh wrapper honoring CLM_RULE_BRIDGE_REFRESH (on/off) and
    CLM_RULE_BRIDGE_REFRESH_INTERVAL_SEC (min seconds between stat sweeps).
    Defaults (on, interval 0) reproduce the original refresh-every-request
    behavior, so callers stay backwards-compatible."""
    if not RULE_BRIDGE_REFRESH:
        return dict(_LAST_RULE_REFRESH["stats"])
    if RULE_BRIDGE_REFRESH_INTERVAL_SEC > 0:
        now = time.monotonic()
        if (now - float(_LAST_RULE_REFRESH["ts"])) < RULE_BRIDGE_REFRESH_INTERVAL_SEC:
            return dict(_LAST_RULE_REFRESH["stats"])
        stats = refresh_rule_bridge(conn)
        _LAST_RULE_REFRESH["ts"] = now
        _LAST_RULE_REFRESH["stats"] = stats
        return stats
    return refresh_rule_bridge(conn)


def refresh_rule_bridge(conn: sqlite3.Connection) -> dict[str, int]:
    ensure_api_tables(conn)
    seen = 0
    updated = 0
    purged = 0
    for path, scope in default_rule_paths():
        if not path.exists():
            conn.execute("DELETE FROM rule_bridge_index WHERE source_path = ?", (str(path),))
            purged += 1
            continue
        stat = path.stat()
        row = conn.execute(
            "SELECT sha256, mtime_epoch, size FROM rule_bridge_index WHERE source_path = ?",
            (str(path),),
        ).fetchone()
        seen += 1
        if row and float(row["mtime_epoch"]) == float(stat.st_mtime) and int(row["size"]) == int(stat.st_size):
            continue
        digest = sha256_file(path)
        if not row or row["sha256"] != digest:
            conn.execute(
                """
                INSERT INTO rule_bridge_index(source_path, scope, sha256, mtime_epoch, size, indexed_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_path) DO UPDATE SET
                    scope=excluded.scope,
                    sha256=excluded.sha256,
                    mtime_epoch=excluded.mtime_epoch,
                    size=excluded.size,
                    indexed_at=excluded.indexed_at
                """,
                (str(path), scope, digest, stat.st_mtime, stat.st_size, utc_now()),
            )
            updated += 1
    conn.commit()
    return {"seen": seen, "updated": updated, "purged": purged}


# â”€â”€ A_Q Phase 4 Step 19: BM25 shadow helpers â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
# SUSPECT-3 hardening (defense-in-depth): unicode quote homoglyphs are not in
# the term regex charset today, but strip them anyway so the per-term quote
# wrapping below can never be broken by a charset change.
_FTS_QUOTE_HOMOGLYPHS = dict.fromkeys(
    map(ord, '\u0022\u201c\u201d\u201e\u201f\uff02\u2032\u2033\u00ab\u00bb'), None)


def bm25_weighted_enabled() -> bool:
    """Step 19 shadow flag — read lazily so A/B runs need no process restart."""
    return os.environ.get("CLM_BM25_WEIGHTED", "1") in ("1", "true", "True")


def _split_camel_terms(terms: list[str]) -> list[str]:
    """Step 19: camelCase/PascalCase preprocessing — split identifiers into
    word parts (>=3 chars) so lexical FTS matches code names by their words."""
    extra: list[str] = []
    for term in terms:
        parts = re.findall(r"[A-Z]{2,}(?=[A-Z][a-z]|\b)|[A-Z]?[a-z]{2,}|[0-9]{2,}", term)
        if len(parts) >= 2:
            extra.extend(part for part in parts if len(part) >= 3)
    return extra


def _bm25_rank_expr(weighted: bool) -> str:
    """Step 19: bm25() SELECT expression (columns: chunk_text, subject,
    subtopic, tags). Weights are module constants, never user input."""
    if weighted:
        return (f"bm25(rag_chunks_fts, {BM25_WEIGHT_CHUNK_TEXT}, {BM25_WEIGHT_SUBJECT}, "
                f"{BM25_WEIGHT_SUBTOPIC}, {BM25_WEIGHT_TAGS})")
    return "bm25(rag_chunks_fts)"


def _fts_rank_config(weighted: bool) -> str:
    # FTS5 can stream rank order before joined-row enrichment. Keep the same
    # BM25 weights, and apply live-chain filters before LIMIT (no pre-limit).
    if weighted:
        return (f"bm25({BM25_WEIGHT_CHUNK_TEXT}, {BM25_WEIGHT_SUBJECT}, "
                f"{BM25_WEIGHT_SUBTOPIC}, {BM25_WEIGHT_TAGS})")
    return "bm25()"

def _fts_match_phrases(terms: list[str]) -> list[str]:
    phrases: list[str] = []
    seen: set[str] = set()
    for term in terms:
        cleaned = term.translate(_FTS_QUOTE_HOMOGLYPHS).replace('"', ' ')
        candidates = [cleaned]
        if re.search(r"[./:]", cleaned):
            candidates.extend(re.findall(r"[\w@#%\\-]+", cleaned, flags=re.UNICODE))
        for candidate in candidates:
            phrase = clean_space(re.sub(r"[^\w@#%\\-]+", " ", candidate, flags=re.UNICODE))
            if len(phrase) < 2:
                continue
            key = phrase.casefold()
            if key in seen:
                continue
            seen.add(key)
            phrases.append('"' + phrase.replace('"', '""') + '"')
    return phrases


def fts_query(conn: sqlite3.Connection, query: str, top_k: int) -> list[dict[str, Any]]:
    weighted = bm25_weighted_enabled()
    raw_terms = re.findall(r"[\w./:+@#%\\-]+", query, flags=re.UNICODE)
    # STT-48/C4: prepend forced quoted 2+ char terms (deduped, case-insensitive)
    # so a late quoted term still participates in candidate retrieval before the
    # [:16] cap. 1-char quoted terms remain ignored via quoted_query_terms().
    forced = quoted_query_terms(query)
    # Step 19: camelCase parts join the candidate pool only in weighted mode so
    # the flag-off path stays behavior-identical to the locked baseline.
    camel_terms = _split_camel_terms(raw_terms) if weighted else []
    ordered: list[str] = []
    seen_lower: set[str] = set()
    important_terms = important_query_terms(query)
    # Candidate matching and lexical scoring must agree on useful terms.
    # Otherwise framing fills the cap and common words sort ahead of the subject.
    # Explicit quotes still lead; flag-off retains the legacy raw-term contract.
    candidate_terms = important_terms if weighted else raw_terms
    for term in (*forced, *candidate_terms, *camel_terms):
        key = term.casefold()
        if key in seen_lower:
            continue
        seen_lower.add(key)
        ordered.append(term)
    terms = ordered[:16]
    if not terms:
        return []
    if weighted and camel_terms:
        # Step 19: camel parts must also count in lexical_score's post-filter,
        # otherwise camel-only matches are retrieved by FTS then zero-scored.
        important_terms = important_terms + [
            part.casefold() for part in camel_terms
            if part.casefold() not in important_terms]
    match_phrases = _fts_match_phrases(terms)
    if not match_phrases:
        return []
    match_query = " OR ".join(match_phrases)
    dp_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(distilled_points)").fetchall()}
    vector_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(vector_chunks)").fetchall()}
    qwen_filter_where = servable_point_sql(dp_cols)
    vector_deleted_filter = "AND v.deleted_at IS NULL" if "deleted_at" in vector_cols else ""
    cursor = conn.execute(
        f"""
        SELECT r.id, r.raw_turn_id, r.writer, r.project, r.subject, r.subtopic,
               r.chunk_text, r.source_path, r.source_line_start,
               COALESCE(v.mood, 'neutral') AS mood,
               COALESCE(v.priority, 1) AS priority,
               rag_chunks_fts.rank AS rank
        FROM rag_chunks_fts
        JOIN rag_chunks r ON r.id = rag_chunks_fts.rowid
        JOIN distilled_points dp ON dp.id = r.point_id
        JOIN raw_turns rt ON rt.id = r.raw_turn_id
        LEFT JOIN vector_chunks v ON v.chunk_id = r.id {vector_deleted_filter}
        WHERE rag_chunks_fts MATCH ?
          AND r.deleted_at IS NULL
          AND dp.deleted_at IS NULL
          AND rt.deleted_at IS NULL
          {qwen_filter_where}
          AND rag_chunks_fts.rank MATCH ?
        ORDER BY rag_chunks_fts.rank
        LIMIT ?
        """,
        (match_query, _fts_rank_config(weighted), top_k),
    )
    from clm_lib.retrieval_deadline import ChannelPartial, _CHANNEL_DEADLINE
    hits = []
    try:
        while True:
            deadline = _CHANNEL_DEADLINE.get()
            if deadline is not None and time.monotonic() >= deadline:
                raise ChannelPartial(hits)
            row = cursor.fetchone()
            if row is None:
                break
            score = lexical_score(important_terms, row)
            if score > 0:
                hit = row_to_hit(row, score, source="fts")
                if weighted:
                    hit["bm25_rank"] = round(float(row["rank"]), 4)
                hits.append(hit)
    except sqlite3.OperationalError as exc:
        if (getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT
                and _CHANNEL_DEADLINE.get() is not None):
            raise ChannelPartial(hits) from exc
        raise
    finally:
        cursor.close()
    return hits


def quoted_query_terms(query: str) -> list[str]:
    """STT-48: Google-like exact quoted search. Tokens placed inside double
    quotes are forced into lexical matching/scoring even when they are only
    2 chars long (e.g. "CA"), bypassing the len<3 drop and stopword filter.
    1-char quoted tokens are still ignored to avoid candidate overload.
    Quoted terms only force lexical/FTS candidate matching; they are NOT
    treated as authoritative truth."""
    forced: list[str] = []
    for phrase in re.findall(r'"([^"]+)"', query.casefold()):
        for term in re.findall(r"[\w./:+@#%\\-]+", phrase, flags=re.UNICODE):
            if len(term) >= 2 and term not in forced:
                forced.append(term)
    return forced


def important_query_terms(query: str) -> list[str]:
    # STT-48: forced quoted 2+ char terms always lead and bypass len/stopword.
    forced = quoted_query_terms(query)
    specific: list[str] = list(forced)
    generic: list[str] = []
    for term in re.findall(r"[\w./:+@#%\\-]+", query.casefold(), flags=re.UNICODE):
        if term in forced:
            continue
        if len(term) < 3:
            continue
        if term in QUERY_STOPWORDS:
            continue
        if term in GENERIC_CODE_TERMS:
            generic.append(term)
        elif term not in specific:
            specific.append(term)
    return (specific or generic)[:12]


def lexical_score(terms: list[str], row: sqlite3.Row) -> float:
    if not terms:
        return 0.0
    # Q-5 (2026-07-12): weighted gradient. The old matched/len(terms) collapsed
    # every full match to a flat 1.0, so a reader could not rank hits. Longer
    # (more specific) terms weigh more and a subject/subtopic match outweighs a
    # body match; range stays [0, 1] and zero-match still returns 0.0.
    subject_hay = " ".join(
        [str(row["subject"] or ""), str(row["subtopic"] or "")]
    ).casefold()
    body_hay = " ".join(
        [str(row["chunk_text"] or ""), str(row["project"] or "")]
    ).casefold()
    weight_sum = 0.0
    gained = 0.0
    for term in terms:
        w = 0.5 + min(0.5, len(term) / 12.0)
        weight_sum += w
        if term in subject_hay:
            gained += w
        elif term in body_hay:
            gained += 0.75 * w
    if gained <= 0:
        return 0.0
    score = gained / max(LEXICAL_MIN_DENOM * 0.75, weight_sum)
    if str(row["mood"] or "") == "angry":
        score += ANGRY_LEXICAL_BONUS
    return round(min(score, 1.0), 4)


def vector_query(conn: sqlite3.Connection, query: str, top_k: int) -> list[dict[str, Any]]:
    from clm_lib.retrieval_deadline import ChannelPartial, _CHANNEL_DEADLINE
    best: list[tuple[float, int, sqlite3.Row]] = []

    def ranked_hits():
        return [row_to_hit(row, score, source="vector")
                for score, _order, row in sorted(best, key=lambda item: item[:2], reverse=True)]

    try:
        import heapq
        ensure_bin_path()
        import clm_librarian_vector as lv  # type: ignore

        if top_k <= 0:
            return []
        try:
            import numpy as np
        except ImportError:
            np = None
        qvec = lv.embed(query)
        qarray = np.asarray(qvec, dtype=np.float64) if np is not None else None
        query_angry = lv.detect_mood(query) == "angry"
        seen_chunks: set[int] = set()
        sequence = 0
        # F4: filter the full live chain before scoring; never LIMIT the input
        # by recency, which would silently lose older nearest neighbours.
        servable_filter = servable_point_sql(
            {str(row[1]) for row in conn.execute("PRAGMA table_info(distilled_points)").fetchall()})
        for table, model, namespace_rank in lv.vector_search_sources(conn):
            vector_cols = {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
            legacy_delete_filter = "AND v.deleted_at IS NULL" if "deleted_at" in vector_cols else ""
            cursor = conn.execute(
                """
                SELECT v.vector_blob, v.mood, v.priority, r.id, r.raw_turn_id, r.writer, r.project,
                       r.subject, r.subtopic, r.chunk_text, r.source_path, r.source_line_start,
                       ? AS vector_namespace
                FROM {table} v
                CROSS JOIN rag_chunks r ON r.id = v.chunk_id
                CROSS JOIN distilled_points dp ON dp.id = r.point_id
                CROSS JOIN raw_turns rt ON rt.id = r.raw_turn_id
                WHERE v.model = ?
                  {legacy_delete_filter}
                  AND r.deleted_at IS NULL
                  AND dp.deleted_at IS NULL
                  AND rt.deleted_at IS NULL
                  {servable_filter}
                """.format(table=table, legacy_delete_filter=legacy_delete_filter,
                           servable_filter=servable_filter),
                ("qwen_v2" if namespace_rank == 0 else "legacy", model),
            )
            try:
                while True:
                    deadline = _CHANNEL_DEADLINE.get()
                    if deadline is not None and time.monotonic() >= deadline:
                        raise ChannelPartial(ranked_hits())
                    batch = cursor.fetchmany(1024)
                    if not batch:
                        break
                    rows = []
                    for row in batch:
                        chunk_id = int(row["id"])
                        if chunk_id not in seen_chunks:
                            seen_chunks.add(chunk_id)
                            rows.append(row)
                    if not rows:
                        continue
                    if np is None or qarray is None:
                        scores = [lv.dot(qvec, lv.blob_to_vec(row["vector_blob"])) for row in rows]
                    else:
                        vectors = [np.frombuffer(row["vector_blob"], dtype=np.float32) for row in rows]
                        if any(len(vec) != len(qvec) for vec in vectors):
                            raise ValueError("dot_dim_mismatch")
                        matrix = np.asarray(vectors, dtype=np.float64)
                        # Float64 products + sequential sums preserve scalar dot's
                        # threshold/tie semantics; no BLAS threads or whole-corpus matrix.
                        products = matrix * qarray
                        np.cumsum(products, axis=1, out=products)
                        scores = products[:, -1]
                    for row, raw_score in zip(rows, scores):
                        score = float(raw_score)
                        if row["mood"] == "angry" and query_angry:
                            score *= VECTOR_ANGRY_BOOST
                        item = (score, -sequence, row)
                        sequence += 1
                        if score >= VECTOR_SCORE_MIN:
                            if len(best) < top_k:
                                heapq.heappush(best, item)
                            elif item[:2] > best[0][:2]:
                                heapq.heapreplace(best, item)
            finally:
                cursor.close()
        return add_zone_metadata(conn, ranked_hits())
    except ChannelPartial:
        raise
    except Exception as exc:
        if (isinstance(exc, sqlite3.OperationalError)
                and getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT
                and _CHANNEL_DEADLINE.get() is not None):
            # Already-scored rows passed the full live/F4 chain. Scope/enrichment
            # still runs in the caller; never begin more SQL after interruption.
            raise ChannelPartial(ranked_hits()) from exc
        log_event({"kind": "vector_query_error", "error": str(exc)})
        return []


# â”€â”€ A_Q Phase 4 Step 20: graph-aware /pre_search (advisory, fail-open) â”€â”€â”€â”€â”€â”€
_GRAPH_CODE_TERM_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_.]*")


def graph_presearch_enabled() -> bool:
    """Step 20 flag — read lazily (mirrors bm25_weighted_enabled; P4 SUSPECT-2)."""
    return os.environ.get("CLM_GRAPH_PRESEARCH", "1") not in ("0", "false", "False")


def _graph_code_terms(query: str) -> list[str]:
    """Pick identifier-like terms (snake_case, dotted, camelCase) worth a graph
    symbol lookup; plain prose words are skipped to save the latency budget."""
    terms: list[str] = []
    for term in _GRAPH_CODE_TERM_RE.findall(query):
        if len(term) < GRAPH_PRESEARCH_MIN_TERM_LEN:
            continue
        # P4 hunt BUG-3: [a-z0-9][A-Z] also catches digit-to-upper camel (data2Json).
        if "_" in term or "." in term.strip(".") or re.search(r"[a-z0-9][A-Z]", term):
            if term not in terms:
                terms.append(term)
    return terms[:GRAPH_PRESEARCH_MAX_TERMS]


def graph_presearch(query: str, top_k: int) -> dict[str, Any]:
    """Step 20: structural (graph) candidates as the 4th retrieval strategy.

    Advisory block: graph hits are code symbols, not rag_chunks — merging them
    into the main hit list would poison memory_ids and the int(id)
    post-processing (assist_score/rerank), so they ship in their own
    graph_hits response field with graph_status/graph_used/
    graph_degraded_reason metadata.
    Fail-open circuit breaker: total budget GRAPH_PRESEARCH_TIMEOUT_S; any
    timeout/error degrades to metadata only and never blocks the
    lexical/vector/semantic path.
    """
    out: dict[str, Any] = {"graph_status": "disabled", "graph_used": False,
                           "graph_degraded_reason": None, "graph_hits": [],
                           "elapsed_ms": 0}
    if not graph_presearch_enabled():
        return out
    terms = _graph_code_terms(query)
    if not terms:
        out["graph_status"] = "ok"
        out["graph_degraded_reason"] = "no_code_terms"
        return out
    t0 = time.perf_counter()
    try:
        ensure_bin_path()
        import graph_bridge  # type: ignore

        project_root = str(_rule_project_root())
        hits: list[dict[str, Any]] = []
        status, reason = "ok", None
        for term in terms:
            budget_left = GRAPH_PRESEARCH_TIMEOUT_S - (time.perf_counter() - t0)
            if budget_left <= 0:
                status = "timeout"
                reason = f"graph budget {GRAPH_PRESEARCH_TIMEOUT_S}s exhausted"
                break
            res = graph_bridge.graph_query(project_root, term,
                                           limit=GRAPH_PRESEARCH_MAX_HITS,
                                           timeout=budget_left,
                                           return_status=True)
            if not res["hits"] and res["graph_status"] != "ok":
                status, reason = res["graph_status"], res["graph_degraded_reason"]
                continue
            for h in res["hits"]:
                entry = {"source": "graph", "term": term, "kind": h.get("kind"),
                         "name": h.get("name"),
                         "qualified_name": h.get("qualified_name"),
                         "file_path": h.get("file_path"),
                         "start_line": h.get("start_line")}
                if entry not in hits:
                    hits.append(entry)
        out["graph_hits"] = hits[:GRAPH_PRESEARCH_MAX_HITS]
        out["graph_used"] = bool(hits)
        out["graph_status"] = "ok" if hits else status
        out["graph_degraded_reason"] = None if hits else (reason or "no_graph_hits")
    except Exception as exc:
        out["graph_status"] = "error"
        out["graph_degraded_reason"] = f"{type(exc).__name__}: {exc}"
    out["elapsed_ms"] = int((time.perf_counter() - t0) * 1000)
    return out

def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    rank = (len(ordered) - 1) * pct
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[int(rank)]
    weight = rank - low
    return ordered[low] * (1.0 - weight) + ordered[high] * weight


def query_latency_budget_report(latencies_ms: list[float], baseline_p95_ms: float, multiplier: float = 1.2) -> dict[str, Any]:
    p95 = percentile(latencies_ms, 0.95)
    budget = float(baseline_p95_ms) * float(multiplier)
    return {
        "status": "PASS" if p95 is not None and p95 <= budget else "BLOCK",
        "check_name": "p95_query_latency_budget",
        "p95_ms": p95,
        "baseline_p95_ms": float(baseline_p95_ms),
        "budget_ms": budget,
        "sample_size": len(latencies_ms),
    }


def schema_hint_terms(query: str) -> list[str]:
    lower = query.casefold()
    terms: list[str] = []
    if re.search(r"schema[_\s-]*violation|tool[_\s-]*schema|tool_schema|unsupported\s+field|invalid\s+args?", lower):
        terms.extend(["schema", "tool_schema", "unsupported", "field"])
    if "/api/tools" in lower or "api/tools" in lower:
        terms.extend(["/api/tools", "api/tools", "tools/names"])
    if "payload_example" in lower:
        terms.append("payload_example")
    if "ca_next_action" in lower:
        terms.append("ca_next_action")
    if not terms:
        terms.extend(match.group(0) for match in SCHEMA_HINT_RE.finditer(query))
    seen: set[str] = set()
    unique: list[str] = []
    for term in terms:
        term = clean_space(term).casefold()
        if term and term not in seen:
            unique.append(term)
            seen.add(term)
    return unique[:10]


def schema_hint_fast_path(conn: sqlite3.Connection, query: str, top_k: int) -> list[dict[str, Any]]:
    if not SCHEMA_HINT_RE.search(query):
        return []
    terms = schema_hint_terms(query)
    if not terms:
        return []
    like_clauses = []
    params: list[Any] = []
    for term in terms:
        like_clauses.append(
            "(LOWER(r.subject) LIKE ? OR LOWER(COALESCE(r.subtopic, '')) LIKE ? OR LOWER(r.chunk_text) LIKE ?)"
        )
        needle = f"%{term.replace('%', '')}%"
        params.extend([needle, needle, needle])
    dp_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(distilled_points)").fetchall()}
    rows = conn.execute(
        f"""
        SELECT r.id, r.raw_turn_id, r.writer, r.project, r.subject, r.subtopic,
               r.chunk_text, r.source_path, r.source_line_start,
               COALESCE(v.mood, 'neutral') AS mood,
               COALESCE(v.priority, 1) AS priority
        FROM rag_chunks r
        JOIN distilled_points dp ON dp.id = r.point_id
        JOIN raw_turns rt ON rt.id = r.raw_turn_id
        LEFT JOIN vector_chunks v ON v.chunk_id = r.id AND v.deleted_at IS NULL
        WHERE r.deleted_at IS NULL
          AND dp.deleted_at IS NULL
          AND rt.deleted_at IS NULL{servable_point_sql(dp_cols)}
          AND ({" OR ".join(like_clauses)})
        LIMIT ?
        """,
        (*params, max(top_k * 8, 20)),
    ).fetchall()
    scored: list[tuple[float, dict[str, Any]]] = []
    for row in rows:
        haystack = " ".join(
            [
                str(row["subject"] or ""),
                str(row["subtopic"] or ""),
                str(row["chunk_text"] or ""),
            ]
        ).casefold()
        matched = [term for term in terms if term in haystack]
        if not matched:
            continue
        score = min(1.0, SCHEMA_HINT_BASE_SCORE + (SCHEMA_HINT_TERM_BONUS * len(matched)))
        if "/api/tools" in haystack or "api/tools" in haystack:
            score = min(1.0, score + SCHEMA_HINT_TOOLS_BONUS)
        if "payload_example" in haystack or "ca_next_action" in haystack:
            score = min(1.0, score + SCHEMA_HINT_PAYLOAD_BONUS)
        hit = row_to_hit(row, score, source="schema_hint_fast_path")
        hit["priority"] = max(int(hit.get("priority", 1)), 50)
        hit["schema_hint"] = {
            "matched_terms": matched,
            "fast_path": True,
            "candidate_only": True,
        }
        scored.append((score, hit))
    scored.sort(key=lambda item: (item[0], item[1].get("priority", 1)), reverse=True)
    return [hit for _, hit in scored[:top_k]]


def row_to_hit(row: sqlite3.Row, score: float, source: str) -> dict[str, Any]:
    hit = {
        "id": int(row["id"]),
        "raw_turn_id": int(row["raw_turn_id"]),
        "score": round(float(score), 4),
        "source": source,
        "writer": row["writer"],
        "project": row["project"],
        "subject": row["subject"],
        "subtopic": truncate_excerpt(clean_space(row["subtopic"]), 180),
        "snippet": truncate_excerpt(clean_space(row["chunk_text"]), 700),
        "source_ref": f"{row['source_path']}:{row['source_line_start']}",
        "mood": row["mood"],
        "priority": int(row["priority"] or 1),
    }
    # S12 carry-through (D-S12-1): row["id"] is the rag_chunks id on all
    # three call paths (fts/vector/schema_hint_fast_path). Flag-off leaves
    # the legacy shape byte-identical.
    if _askfix_s12_enabled():
        hit["chunk_id"] = int(row["id"])
    keys = set(row.keys())
    if "zone" in keys and row["zone"]:
        hit["zone"] = row["zone"]
    if "subzone" in keys and row["subzone"]:
        hit["subzone"] = row["subzone"]
    if "vector_namespace" in keys and row["vector_namespace"]:
        hit["vector_namespace"] = row["vector_namespace"]
    return hit


def _query_readability_terms(query: str) -> list[str]:
    terms: list[str] = []
    for raw in re.findall(r"[\w./:+@#%\\-]+", query, flags=re.UNICODE):
        candidates = [raw]
        if re.search(r"[./:]", raw):
            candidates.extend(re.findall(r"[\w@#%\\-]+", raw, flags=re.UNICODE))
        for candidate in candidates:
            term = candidate.casefold().strip("._-:/")
            if len(term) >= 2 and term not in QUERY_STOPWORDS and term not in terms:
                terms.append(term)
    return terms[:24]


def _clean_evidence(text: Any, limit: int = 500) -> str:
    cleaned = clean_space(text)
    cleaned = re.sub(r"(?i)\b(?:Memory point|Evidence)\s*:\s*", "", cleaned)
    # P0 surface (2026-07-14): stored distill wrappers inject pathy meta that
    # makes dialog hits look like "toàn path". Strip wrapper keys; keep body.
    # Example wrapper:
    #   Subject: X Subtopic: Y ... Writer: codex Project: C:\Users\... User intent: ...
    cleaned = re.sub(
        r"(?i)\b(?:Subject|Subtopic|Writer|Project|User intent|Zone|Source)\s*:\s*",
        " ",
        cleaned,
    )
    # Drop bare Windows/UNC absolute paths left after Project strip.
    # Paths may contain spaces (e.g. D:\0. TRIEN\1. DATA\...) — match path
    # components (no :*?"<>|) rather than "until first space" or whole line.
    cleaned = re.sub(
        r'(?i)\b[A-Z]:\\(?:[^\\/:*?"<>|\r\n]+\\){0,16}[^\\/:*?"<>|\r\n]{0,120}',
        " ",
        cleaned,
    )
    cleaned = re.sub(r"(?i)\b\\\\[^\s\n]{3,}(?:\\[^\s\n]+)*", " ", cleaned)
    # Q-1b (2026-07-12): stored chunks carry literal \n / \" escape sequences and
    # code fences; strip them from the CA/human-facing evidence snippet.
    cleaned = cleaned.replace("\\n", " ").replace("\\t", " ").replace('\\"', '"')
    cleaned = re.sub(r"`{1,3}", "", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if askfix_s06_enabled():
        return truncate_excerpt(cleaned, limit)
    if len(cleaned) <= limit:
        return cleaned
    cut = cleaned[:limit + 1]
    boundary = max(cut.rfind(" "), cut.rfind("."), cut.rfind(";"), cut.rfind(","))
    if boundary < 320:
        boundary = limit
    return cut[:boundary].rstrip(" ,.;")


def _one_sentence(text: Any, fallback: Any = "") -> str:
    src = clean_space(text) or clean_space(fallback)
    if not src:
        return ""
    # Avoid path/meta-looking first tokens as the primary one-liner.
    src = re.sub(r"(?i)\b(?:Subject|Subtopic|Writer|Project|User intent)\s*:\s*", " ", src)
    src = re.sub(
        r'(?i)\b[A-Z]:\\(?:[^\\/:*?"<>|\r\n]+\\){0,16}[^\\/:*?"<>|\r\n]{0,120}',
        " ",
        src,
    )
    src = re.sub(r"\s+", " ", src).strip()
    if not src:
        src = clean_space(fallback)
    match = re.search(r"^(.{1,180}?[.!?])(?:\s|$)", src)
    return (match.group(1) if match else truncate_excerpt(src, 180)).strip()


def _source_friendly(source_ref: Any, writer: Any = None) -> str:
    """Human label for provenance. Prefer actual writer; never hardcode Claude for all jsonl.
    P0 surface (2026-07-14): codex sessions used to render as \"Claude session ...\".
    """
    ref = clean_space(source_ref)
    writer_text = clean_space(writer).casefold()
    if not ref:
        return writer_text or "unknown"
    low = ref.casefold()
    if "manual_text" in low or writer_text == "manual_text":
        return "manual_text"
    path_part = ref
    line_part = ""
    if ":" in ref:
        maybe_path, maybe_line = ref.rsplit(":", 1)
        if maybe_line.isdigit():
            path_part, line_part = maybe_path, maybe_line
    # Infer writer from path when missing / mis-set.
    if not writer_text or writer_text in {"a", "unknown"}:
        if "\\.codex\\" in low or "/.codex/" in low or "\\codex\\" in low:
            writer_text = "codex"
        elif "\\.claude\\" in low or "/.claude/" in low or "claude-mem" in low:
            writer_text = "claude"
        elif "\\.zcode\\" in low or "/.zcode/" in low:
            writer_text = "zcode"
    name = Path(path_part).stem[:12] or Path(path_part).name or "unknown"
    if ".jsonl" in low or writer_text in {"claude", "codex", "zcode", "herm", "opencode", "comc"}:
        label = (writer_text or "session").capitalize()
        # Keep common agent casings readable.
        pretty = {
            "claude": "Claude",
            "codex": "Codex",
            "zcode": "ZCode",
            "herm": "Herm",
            "opencode": "OpenCode",
            "comc": "ComC",
        }.get(writer_text, label)
        return f"{pretty} session {name} line {line_part}" if line_part else f"{pretty} session {name}"
    file_name = Path(path_part).name or path_part
    return f"{file_name} line {line_part}" if line_part else file_name


def _score_explain(query: str, hit: dict[str, Any]) -> str:
    terms = _query_readability_terms(query)
    fields = {
        "snippet": clean_space(hit.get("snippet")).casefold(),
        "subject": clean_space(hit.get("subject")).casefold(),
        "subtopic": clean_space(hit.get("subtopic")).casefold(),
    }
    matched: list[str] = []
    matched_fields: set[str] = set()
    for term in terms:
        for name, haystack in fields.items():
            if term in haystack:
                matched.append(term)
                matched_fields.add(name)
                break
    source = clean_space(hit.get("source")) or "unknown"
    score = hit.get("score")
    return "matched_terms={}; fields={}; score_source={}; score={}".format(
        ",".join(matched) if matched else "none",
        ",".join(sorted(matched_fields)) if matched_fields else "none",
        source,
        score,
    )


def _distilled_points_by_raw(conn: sqlite3.Connection, raw_ids: list[int]) -> dict[int, str]:
    if not raw_ids:
        return {}
    tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    if "distilled_points" not in tables:
        return {}
    cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(distilled_points)").fetchall()}
    needed = {"raw_turn_id", "point", "verify_status"}
    if not needed.issubset(cols):
        return {}
    deleted_filter = "AND deleted_at IS NULL" if "deleted_at" in cols else ""
    out: dict[int, str] = {}
    # A global IN + ORDER BY can scan every live point through deleted_at.
    # Each equality lookup uses raw_turn_id and stops at its newest verified row.
    for raw_id in dict.fromkeys(raw_ids):
        cursor = conn.execute(
            "SELECT raw_turn_id, point FROM distilled_points "
            f"WHERE raw_turn_id=? AND verify_status=? {deleted_filter} "
            "ORDER BY id DESC LIMIT 1",
            (raw_id, "semantic_verified"),
        )
        try:
            row = cursor.fetchone()
        finally:
            cursor.close()
        if row is not None:
            out[int(row["raw_turn_id"])] = clean_space(row["point"])
    return out


def enrich_query_hits(conn: sqlite3.Connection, query: str, hits: list[dict[str, Any]]) -> list[dict[str, Any]]:
    raw_ids = sorted({int(hit.get("raw_turn_id") or 0) for hit in hits if hit.get("raw_turn_id")})
    distilled_by_raw = _distilled_points_by_raw(conn, raw_ids)
    raw_meta: dict[int, tuple[Any, Any]] = {}
    if raw_ids:
        # Q-6 (2026-07-12): zone + created_at on every hit so a reader can judge
        # category and freshness without a second lookup (zone_index has gaps).
        try:
            _ph = ",".join("?" * len(raw_ids))
            raw_meta = {int(r[0]): (r[1], r[2]) for r in conn.execute(
                "SELECT id, zone, created_at FROM raw_turns WHERE id IN (" + _ph + ")",
                raw_ids).fetchall()}
        except Exception:
            raw_meta = {}
    for hit in hits:
        raw_id = int(hit.get("raw_turn_id") or 0)
        hit["distilled"] = distilled_by_raw.get(raw_id)
        _zone_ts = raw_meta.get(raw_id)
        if _zone_ts:
            if not hit.get("zone") and _zone_ts[0]:
                hit["zone"] = _zone_ts[0]
            if not hit.get("created_at") and _zone_ts[1]:
                hit["created_at"] = _zone_ts[1]
        hit["score_explain"] = _score_explain(query, hit)
        hit["source_friendly"] = _source_friendly(hit.get("source_ref"), hit.get("writer"))
        # Prefer distilled point (dialog summary) over pathy wrappers when present.
        point_src = hit.get("distilled") or hit.get("subtopic") or hit.get("subject")
        hit["snippet_clean"] = {
            "point": _one_sentence(point_src, hit.get("subject")),
            "evidence": _clean_evidence(hit.get("snippet"), 500),
            "context": f"{clean_space(hit.get('subject'))} / {clean_space(hit.get('writer'))}".strip(" /"),
        }
        # Surface helper for consumers that still dump raw fields: primary_text is
        # dialog-first; source_ref/project stay provenance-only.
        hit["primary_text"] = hit["snippet_clean"]["point"] or hit["snippet_clean"]["evidence"]
    return hits


def _mermaid_label(text: Any, limit: int = 48) -> str:
    label = clean_space(text)[:limit]
    return label.replace('"', "'").replace("[", "(").replace("]", ")").replace("{", "(").replace("}", ")")


def graph_hits_to_mermaid(graph_hits: list[dict[str, Any]], max_nodes: int = 20) -> str:
    lines = ["graph LR"]
    node_ids: dict[tuple[str, str], str] = {}
    node_count = 0

    def node(kind: str, label: str) -> str | None:
        nonlocal node_count
        key = (kind, label)
        if key in node_ids:
            return node_ids[key]
        if node_count >= max_nodes:
            return None
        prefix = "S" if kind == "symbol" else "F"
        node_id = f"{prefix}{node_count}"
        node_count += 1
        node_ids[key] = node_id
        lines.append(f'{node_id}["{_mermaid_label(label)}"]')
        return node_id

    for hit in graph_hits:
        symbol = clean_space(hit.get("qualified_name") or hit.get("name") or hit.get("term") or "symbol")
        file_name = Path(clean_space(hit.get("file_path"))).name or "file"
        s_id = node("symbol", symbol)
        f_id = node("file", file_name)
        if not s_id or not f_id:
            break
        lines.append(f"{s_id} --> {f_id}")
    return "\n".join(lines)


def merge_hits(*groups: list[dict[str, Any]], top_k: int) -> list[dict[str, Any]]:
    merged: dict[int, dict[str, Any]] = {}
    for group in groups:
        for hit in group:
            existing = merged.get(hit["id"])
            if not existing or hit["score"] > existing["score"]:
                merged[hit["id"]] = hit
            elif existing:
                existing["source"] = existing["source"] + "+" + hit["source"]
    hits = list(merged.values())
    hits.sort(key=lambda hit: (hit.get("score", 0.0), hit.get("priority", 1)), reverse=True)
    return hits[:top_k]


def evaluate_hit_gate(hits: list[dict[str, Any]]) -> dict[str, Any]:
    if not hits:
        return {
            "accepted": False,
            "reason_code": "no_hits",
            "top_score": 0.0,
            "threshold": WEAK_HIT_SCORE_THRESHOLD,
        }
    top_score = max(float(hit.get("score") or 0.0) for hit in hits)
    if top_score < WEAK_HIT_SCORE_THRESHOLD:
        return {
            "accepted": False,
            "reason_code": "weak_top_score",
            "top_score": round(top_score, 4),
            "threshold": WEAK_HIT_SCORE_THRESHOLD,
        }
    return {
        "accepted": True,
        "reason_code": "accepted",
        "top_score": round(top_score, 4),
        "threshold": WEAK_HIT_SCORE_THRESHOLD,
    }


def _s17_narrowing_enabled() -> bool:
    """S17 flag (CLM_ASKFIX_S17, default off). Same truthy set as the other
    askfix sprint flags (ask_planner S03/S06/S10/S12/S15)."""
    raw = str(os.environ.get("CLM_ASKFIX_S17", "0") or "").strip().lower()
    return raw in ("1", "true", "on", "yes")


def negation_gate(query: str | None, hits: list[dict[str, Any]]) -> dict[str, Any]:
    if not isinstance(query, str):
        return {"flagged": False, "reason_code": "invalid_or_empty_query"}
    # S17 (B-A7): flag ON selects the narrowed pattern (intent markers and
    # Sino-Vietnamese compounds excluded); OFF keeps legacy byte-identical.
    # A2: collapse whitespace on the ON path only, so the fixed-width
    # refusal lookbehinds survive double spaces ("đừng  sửa", "hàng  không").
    if _s17_narrowing_enabled():
        pattern = NEGATION_QUERY_RE_S17
        query = re.sub(r"\s+", " ", query)
    else:
        pattern = NEGATION_QUERY_RE
    if not pattern.search(query):
        return {"flagged": False, "reason_code": "no_obvious_negation"}
    top_hit = hits[0] if hits else {}
    return {
        "flagged": True,
        "reason_code": "query_contains_obvious_negation",
        "adjudication": "candidate_only_not_verified",
        "top_hit_id": top_hit.get("id"),
    }


def _known_subzone_values(zone: str | None = None, conn: sqlite3.Connection | None = None) -> tuple[str, ...]:
    zone_text = clean_space(zone or "").upper()
    if zone_text:
        return SUBZONE_TAXONOMY_get(zone_text, conn)
    return ALL_SUBZONES_get(conn)


_SUBZONE_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")


def normalize_subzone(zone: str | None, value: Any, conn: sqlite3.Connection | None = None) -> str | None:
    # Free-form subzones (2026-07-13): accept any well-formed slug rather than
    # locking to a fixed per-zone taxonomy. Validation is shape-only now, so a
    # cold taxonomy cache can no longer reject a freshly-created zone's subzone
    # (the previous InvalidSubzone-on-new-zone bug). New subzones are auto-added
    # to the zone taxonomy at ingest time via register_subzone().
    text = clean_space(value or "").lower()
    if not text:
        return None
    if not _SUBZONE_RE.match(text):
        zone_text = clean_space(zone or "").upper() or "any"
        raise InvalidSubzone(
            f"invalid subzone for {zone_text}: {text}; must match ^[a-z0-9][a-z0-9_-]{{0,63}}$"
        )
    return text


def register_subzone(conn: sqlite3.Connection, zone: str | None, subzone: str | None) -> None:
    # Auto-register a free-form subzone into the zone's subzones_json so it shows
    # up in the taxonomy/UI and stays consistent with search filters. No-op if the
    # subzone is empty, the zone does not exist (orphan guard), the zones table is
    # missing (fresh DB), or the subzone is already known.
    if not subzone:
        return
    zt = clean_space(zone or "").upper()
    if not zt:
        return
    try:
        row = conn.execute("SELECT subzones_json FROM zones WHERE name=?", (zt,)).fetchone()
        if row is None:
            return
        try:
            subs = json.loads(row[0] or "[]")
            if not isinstance(subs, list):
                subs = []
        except Exception:
            subs = []
        if subzone in subs:
            return
        subs.append(subzone)
        conn.execute("UPDATE zones SET subzones_json=? WHERE name=?", (json.dumps(subs), zt))
        invalidate_zone_cache()
    except sqlite3.OperationalError:
        return


def _askfix_s03_enabled() -> bool:
    """S03 fold flag (CLM_ASKFIX_S03, default off). Same truthy set as
    routes_read._env_flag: 1/true/on/yes (case-insensitive)."""
    raw = str(os.environ.get("CLM_ASKFIX_S03", "0") or "").strip().lower()
    return raw in ("1", "true", "on", "yes")


def _askfix_s12_enabled() -> bool:
    """S12 identity flag (CLM_ASKFIX_S12, default off). Same truthy set as
    routes_read._env_flag: 1/true/on/yes (case-insensitive)."""
    raw = str(os.environ.get("CLM_ASKFIX_S12", "0") or "").strip().lower()
    return raw in ("1", "true", "on", "yes")


def _askfix_s15_enabled() -> bool:
    """S15 provenance/numbering flag (CLM_ASKFIX_S15, default off). Same
    truthy set as routes_read._env_flag: 1/true/on/yes
    (case-insensitive). Retirement: remove the flag + the gated branches
    ONLY after G3b PASS + coordinator disposition + full gate with the
    flag removed (S08/S11 convention)."""
    raw = str(os.environ.get("CLM_ASKFIX_S15", "0") or "").strip().lower()
    return raw in ("1", "true", "on", "yes")


def _askfix_s11_enabled() -> bool:
    """S11 latest-cap flag (CLM_ASKFIX_S11, default off). Same truthy set as
    routes_read._env_flag: 1/true/on/yes (case-insensitive)."""
    raw = str(os.environ.get("CLM_ASKFIX_S11", "0") or "").strip().lower()
    return raw in ("1", "true", "on", "yes")


def requested_zones(body: dict[str, Any]) -> list[str]:
    # S03 fold (D13): the requested_zones key is honored as a fallback
    # when the legacy zone/zones keys yield nothing. Flag-gated; flag
    # off (or key absent) leaves the legacy chain byte-identical.
    raw = body.get("zone") or body.get("zones") or (
        body.get("requested_zones") if _askfix_s03_enabled() else None
    )
    if raw is None:
        return []
    values = raw if isinstance(raw, (list, tuple, set)) else [raw]
    out: list[str] = []
    for value in values:
        text = clean_space(value or "")
        if text and text not in out:
            out.append(text)
    return out


def requested_subzones(body: dict[str, Any], zones: list[str] | None = None) -> list[str]:
    raw = body.get("subzone") or body.get("subzones")
    if raw is None:
        return []
    values = raw if isinstance(raw, (list, tuple, set)) else [raw]
    zone_for_validation = zones[0] if zones and len(zones) == 1 else None
    out: list[str] = []
    for value in values:
        text = normalize_subzone(zone_for_validation, value)
        if text and text not in out:
            out.append(text)
    return out


def _zone_index_available(conn: sqlite3.Connection) -> bool:
    try:
        tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    except (AttributeError, sqlite3.Error):
        # Availability probe: an endpoint that cannot answer at all (a stub
        # conn without .execute, or a DB erroring on the master read) counts
        # as "not available"; callers degrade to the pre-track serving law
        # for that request instead of failing it outright.
        return False
    return "zone_index" in tables



# ---------------------------------------------------------------------------
# Phase 1 serving track resolver (SERVING_DECISIONS SQ-1/SQ-2, 2026-11-09).
#
# Track convention, verified against the landed pkg 1/2 code (not invented
# here): a zone_index line's subzone is the FULL form "<base>+<track>", where
# <base> is the root's own subzone from watched_folders (e.g. "code",
# "skills") and <track> is one of legacy|draft|pin-candidate|quarantine --
# see tests/test_commit_tree_s2_mechanism_p1.py (TRACK_A="code",
# TRACK_B="code+pin-candidate") and watcher.ensure_track_membership, which
# stores the subzone verbatim. A subzone without a known "+track" suffix
# (NULL included; writer-name subzones of session rows included) is a MAIN
# line. "Live" = zone_index.deleted_at IS NULL, guarded by column presence
# exactly like watcher._track_live_predicate (a pre-S1 database has no
# deleted_at column and therefore no dead lines).
TRACK_MAIN = "main"
TRACK_LEGACY = "legacy"
TRACK_DRAFT = "draft"
TRACK_PIN_CANDIDATE = "pin-candidate"
TRACK_QUARANTINE = "quarantine"
_TRACK_SUFFIXES = (TRACK_LEGACY, TRACK_DRAFT, TRACK_PIN_CANDIDATE, TRACK_QUARANTINE)
_TRACK_PRIORITY = {
    TRACK_MAIN: 0,
    TRACK_LEGACY: 1,
    TRACK_DRAFT: 2,
    TRACK_PIN_CANDIDATE: 3,
    TRACK_QUARANTINE: 4,
}
ALL_SERVING_TRACKS = frozenset(_TRACK_PRIORITY)
DEFAULT_SERVED_TRACKS = frozenset({TRACK_MAIN, TRACK_LEGACY})
CORPUS_VIEWS = ("with_legacy", "pinned_only", "candidate_only", "with_draft")


def split_track(subzone: Any) -> tuple[str | None, str]:
    """Split a zone_index subzone into (base, track) per the convention above."""
    text = clean_space(subzone or "")
    if not text:
        return None, TRACK_MAIN
    if "+" in text:
        base, _, suffix = text.rpartition("+")
        if suffix in _TRACK_SUFFIXES:
            return (base or None), suffix
    return text, TRACK_MAIN


def _table_columns_set(conn: sqlite3.Connection, table: str) -> set[str]:
    try:
        return {str(r[1]) for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    except sqlite3.Error:
        return set()


def _zone_index_live_sql(conn: sqlite3.Connection, alias: str = "") -> str:
    """Guarded live predicate for zone_index (watcher._track_live_predicate)."""
    if "deleted_at" in _table_columns_set(conn, "zone_index"):
        return f" AND {alias}.deleted_at IS NULL" if alias else " AND deleted_at IS NULL"
    return ""


def _watched_roots(conn: sqlite3.Connection) -> list[tuple[str, str | None]]:
    """(path, base_subzone) pairs from watched_folders, longest path first."""
    cols = _table_columns_set(conn, "watched_folders")
    if not {"path", "subzone"}.issubset(cols):
        return []
    try:
        rows = conn.execute("SELECT path, subzone FROM watched_folders").fetchall()
    except sqlite3.Error:
        return []
    roots = [(str(r[0]), (str(r[1]) if r[1] else None)) for r in rows if r[0]]
    roots.sort(key=lambda item: len(item[0]), reverse=True)
    return roots


def _fold_path(value: Any) -> str:
    return str(value or "").replace("/", "\\").rstrip("\\").casefold()


def _path_under_root(source_path: Any, root_path: Any) -> bool:
    folded = _fold_path(source_path)
    root = _fold_path(root_path)
    return bool(root) and (folded == root or folded.startswith(root + "\\"))


def _root_base_for_path(roots: list[tuple[str, str | None]], source_path: Any) -> str | None:
    for root_path, base in roots:
        if _path_under_root(source_path, root_path):
            return base
    return None


def resolve_zone_lines(
    conn: sqlite3.Connection,
    raw_ids: list[int],
    zone_order: list[str] | None = None,
) -> dict[int, dict[str, Any]]:
    """Resolve zone_index lines for raw ids under the SQ-1 winner law.

    Returns {raw_id: {"has_lines": bool, "lines": [live line dicts, best
    first]}}. Only LIVE lines are listed; has_lines reports any line at all
    (live or dead), so callers can tell "never indexed" (raw_turns.zone
    fallback allowed) from "every line retired" (never served, no fallback).
    Winner law: track priority main > legacy > draft > pin-candidate >
    quarantine; within main, a line whose base is the root's own subzone
    beats a foreign base and a named subzone beats NULL; then the request's
    zone rank; then ingested_at DESC; then line id DESC.
    """
    out: dict[int, dict[str, Any]] = {
        int(r): {"has_lines": False, "lines": []} for r in raw_ids
    }
    ids = sorted(out)
    if not ids or not _zone_index_available(conn):
        return out
    raw_paths: dict[int, Any] = {}
    if "source_path" in _table_columns_set(conn, "raw_turns"):
        ph = ",".join("?" * len(ids))
        for row in conn.execute(
            f"SELECT id, source_path FROM raw_turns WHERE id IN ({ph})", ids
        ).fetchall():
            raw_paths[int(row[0])] = row[1]
    roots = _watched_roots(conn)
    zone_rank = {str(z): i for i, z in enumerate(zone_order or [])}
    has_deleted = "deleted_at" in _table_columns_set(conn, "zone_index")
    ph = ",".join("?" * len(ids))
    deleted_col = ", deleted_at" if has_deleted else ""
    for row in conn.execute(
        f"SELECT rowid, raw_turn_id, zone, subzone, ingested_at{deleted_col} "
        f"FROM zone_index WHERE raw_turn_id IN ({ph})",
        ids,
    ).fetchall():
        entry = out.get(int(row[1]))
        if entry is None:
            continue
        entry["has_lines"] = True
        if has_deleted and row[5] is not None:
            continue
        base, track = split_track(row[3])
        root_base = _root_base_for_path(roots, raw_paths.get(int(row[1])))
        base_mismatch = 1 if (root_base is not None and base is not None and base != root_base) else 0
        entry["lines"].append({
            "zone": row[2],
            "subzone": row[3],
            "base": base,
            "track": track,
            "ingested_at": row[4],
            "id": int(row[0]),
            "_prio": (
                _TRACK_PRIORITY[track],
                base_mismatch,
                0 if row[3] else 1,
                zone_rank.get(str(row[2] or ""), len(zone_rank)),
            ),
        })
    for entry in out.values():
        lines = entry["lines"]
        lines.sort(key=lambda ln: (str(ln["ingested_at"] or ""), int(ln["id"])), reverse=True)
        lines.sort(key=lambda ln: ln["_prio"])
        for ln in lines:
            ln.pop("_prio", None)
    return out


def serving_track_of(entry: dict[str, Any], allowed: frozenset[str]) -> str | None:
    """First (winning) track of a resolved raw inside an allowed-track set."""
    for line in entry.get("lines") or []:
        if line["track"] in allowed:
            return str(line["track"])
    return None


def allowed_tracks_for(tracks: Any = None, corpus_view: str | None = None) -> frozenset[str]:
    """Allowed track set of a serving context (SQ-2 / SQ-4)."""
    if corpus_view == "candidate_only":
        return frozenset({TRACK_PIN_CANDIDATE})
    if corpus_view == "pinned_only":
        return frozenset({TRACK_MAIN})
    if corpus_view == "with_draft":
        return frozenset({TRACK_MAIN, TRACK_LEGACY, TRACK_DRAFT})
    if corpus_view == "with_legacy":
        return frozenset({TRACK_MAIN, TRACK_LEGACY})
    allowed = set(DEFAULT_SERVED_TRACKS)
    for track in tracks or []:
        if track == TRACK_DRAFT:
            allowed.add(TRACK_DRAFT)
    return frozenset(allowed)


def _active_pin_roots(conn: sqlite3.Connection) -> list[str]:
    """Roots with an active pin, read straight from ingest_pins (SQ-4).

    Chosen over commit_tree.active_pin (per-root) because the pinned_only
    universe needs every active root at once; the column names are the real
    DDL ones (root, state) verified in bin/clm_lib/schema.py.
    """
    cols = _table_columns_set(conn, "ingest_pins")
    if not {"root", "state"}.issubset(cols):
        return []
    try:
        return [str(r[0]) for r in conn.execute(
            "SELECT root FROM ingest_pins WHERE state='active'").fetchall() if r[0]]
    except sqlite3.Error:
        return []


def resolve_serving_tracks(
    conn: sqlite3.Connection,
    raw_ids: list[int],
    *,
    tracks: Any = None,
    corpus_view: str | None = None,
    zone_order: list[str] | None = None,
) -> dict[int, str | None]:
    """Map raw_id -> serving track in the request context (None = not served).

    Law (SQ-1/SQ-2): a raw with live lines is served iff one live line's
    track is allowed in this context; its serving track is the winner law's
    first allowed line. A raw that was never indexed (no line at all) keeps
    the pre-track fallback and counts as MAIN -- except in the bench
    universes pinned_only/candidate_only, which are defined over lines and
    pins and exclude line-less raws by definition. A raw whose lines all
    died is never served. pinned_only additionally requires the raw's
    source_path to sit under a root holding an active ingest_pins row; with
    no active pin the universe is empty by definition.
    """
    ids = sorted({int(r) for r in raw_ids if r})
    result: dict[int, str | None] = {rid: None for rid in ids}
    if not ids:
        return result
    if not _zone_index_available(conn):
        if corpus_view in ("pinned_only", "candidate_only"):
            return result
        return {rid: TRACK_MAIN for rid in ids}
    allowed = allowed_tracks_for(tracks, corpus_view)
    resolved = resolve_zone_lines(conn, ids, zone_order)
    pin_roots: list[str] = []
    raw_paths: dict[int, Any] = {}
    if corpus_view == "pinned_only":
        pin_roots = _active_pin_roots(conn)
        if not pin_roots:
            return result
        if "source_path" in _table_columns_set(conn, "raw_turns"):
            ph = ",".join("?" * len(ids))
            for row in conn.execute(
                f"SELECT id, source_path FROM raw_turns WHERE id IN ({ph})", ids
            ).fetchall():
                raw_paths[int(row[0])] = row[1]
    for rid in ids:
        entry = resolved.get(rid) or {"has_lines": False, "lines": []}
        if not entry["has_lines"]:
            if corpus_view not in ("pinned_only", "candidate_only") and TRACK_MAIN in allowed:
                result[rid] = TRACK_MAIN
            continue
        track = serving_track_of(entry, allowed)
        if track is not None and corpus_view == "pinned_only":
            if not any(_path_under_root(raw_paths.get(rid), root) for root in pin_roots):
                track = None
        result[rid] = track
    return result


def filter_hits_by_track_scope(
    conn: sqlite3.Connection,
    hits: list[dict[str, Any]],
    *,
    tracks: Any = None,
    corpus_view: str | None = None,
    zone_order: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Keep the hits whose raw_turn is served in the track context (SQ-2).

    Hits without a raw_turn_id are outside the zone/track universe (they
    carry no membership line by construction) and pass through untouched;
    the zone filter remains the fail-closed layer for scoped requests.
    """
    if not hits:
        return hits
    raw_ids = sorted({int(h.get("raw_turn_id") or 0) for h in hits if h.get("raw_turn_id")})
    if not raw_ids:
        return hits
    serving = resolve_serving_tracks(
        conn, raw_ids, tracks=tracks, corpus_view=corpus_view, zone_order=zone_order,
    )
    return [
        h for h in hits
        if not h.get("raw_turn_id") or serving.get(int(h.get("raw_turn_id") or 0)) is not None
    ]


def add_zone_metadata(conn: sqlite3.Connection, hits: list[dict[str, Any]]) -> list[dict[str, Any]]:
    raw_ids = sorted({int(hit.get("raw_turn_id") or 0) for hit in hits if hit.get("raw_turn_id")})
    if not raw_ids:
        return hits
    metadata: dict[int, tuple[str | None, str | None]] = {}
    indexed: set[int] = set()
    if _zone_index_available(conn):
        # SQ-1: the label is the shared resolver's winner line (live lines
        # only, track-priority law). A raw whose lines all retired is in
        # `indexed` but receives no label and no raw_turns fallback.
        resolved = resolve_zone_lines(conn, raw_ids)
        for raw_turn_id, entry in resolved.items():
            if entry["has_lines"]:
                indexed.add(raw_turn_id)
            lines = entry["lines"]
            if lines:
                metadata[raw_turn_id] = (lines[0]["zone"], lines[0]["subzone"])
    cols = _table_columns_set(conn, "raw_turns")
    if "zone" in cols:
        missing = [raw_id for raw_id in raw_ids if raw_id not in metadata and raw_id not in indexed]
        if missing:
            missing_ph = ",".join("?" * len(missing))
            for row in conn.execute(f"SELECT id, zone FROM raw_turns WHERE id IN ({missing_ph})", missing).fetchall():
                metadata[int(row[0])] = (row[1], None)
    for hit in hits:
        zone, subzone = metadata.get(int(hit.get("raw_turn_id") or 0), (None, None))
        if zone:
            hit["zone"] = zone
        if subzone:
            hit["subzone"] = subzone
    return hits
def _upsert_zone_index(conn: sqlite3.Connection, raw_turn_id: int, zone: str, subzone: str | None, ingested_at: str) -> None:
    # Zone membership is additive: (raw_turn_id, zone, subzone) is the live-row
    # key (partial unique index, deleted_at IS NULL); a different subzone is a
    # NEW membership row, never a reassignment of the existing row.
    conn.execute(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?) "
        "ON CONFLICT(raw_turn_id, zone, COALESCE(subzone, '')) WHERE deleted_at IS NULL DO UPDATE SET "
        "ingested_at=excluded.ingested_at",
        (int(raw_turn_id), zone, subzone, ingested_at),
    )


def resolve_existing_zones(
    conn: sqlite3.Connection, zones: list[str] | None
) -> tuple[list[str], list[str], int | None]:
    """Split requested zones into (kept, dropped, null_zone_rows) by the
    raw_turns existence predicate (S03/D13; method in the S03 Step-0
    record).

    A zone EXISTS iff raw_turns holds a row whose zone equals it AND whose
    zone was explicitly recorded: rows carrying the schema-default pair
    (zone 'Z3', source_type 'manual') do not count, and NULL-zone rows
    count for no zone (their count is returned for the run record). The
    raw table wins over zone_index by construction: the index is never
    consulted here.

    Fail-safe: ANY error (stub conn, missing table) returns the requested
    zones unchanged with no drops, so a predicate failure never loses
    results. Callers MUST NOT treat a None null count as zero.
    """
    wanted = [str(z) for z in (zones or [])]
    try:
        null_rows = int(
            conn.execute(
                "SELECT COUNT(*) FROM raw_turns WHERE zone IS NULL"
            ).fetchone()[0]
        )
        if not wanted:
            return [], [], null_rows
        ph = ",".join("?" * len(wanted))
        found = {
            str(r[0])
            for r in conn.execute(
                "SELECT zone FROM raw_turns WHERE zone IN (" + ph + ") "
                "AND NOT (zone = 'Z3' AND source_type = 'manual') "
                "GROUP BY zone",
                wanted,
            ).fetchall()
        }
    except Exception:
        return list(zones or []), [], None
    kept = [z for z in wanted if z in found]
    dropped = [z for z in wanted if z not in found]
    return kept, dropped, null_rows


def filter_hits_by_zone(
    conn: sqlite3.Connection,
    hits: list[dict[str, Any]],
    zones: list[str],
    subzones: list[str] | None = None,
    *,
    tracks: list[str] | None = None,
    corpus_view: str | None = None,
) -> list[dict[str, Any]]:
    subzones = subzones or []
    if not hits:
        return hits
    if _askfix_s03_enabled():
        # S03 fold (D13): drop zones that do not exist in raw_turns
        # (explicit-only predicate; see resolve_existing_zones). The
        # helper fails safe to the requested zones, so a predicate
        # failure never loses results. If every zone is dropped, the
        # no-filter early return below serves hits unfiltered: a
        # nonexistent zone is NOT folded (plan rule), it must not
        # silently empty results.
        zones = resolve_existing_zones(conn, zones)[0]
    if not (zones or subzones or tracks or corpus_view):
        return hits
    raw_ids = sorted({int(hit.get("raw_turn_id") or 0) for hit in hits if hit.get("raw_turn_id")})
    if not raw_ids:
        return []
    raw_ph = ",".join("?" * len(raw_ids))
    if _zone_index_available(conn):
        if zones or subzones:
            params: list[Any] = list(raw_ids)
            where = f"raw_turn_id IN ({raw_ph})"
            where += _zone_index_live_sql(conn)
            if zones:
                where += " AND zone IN (" + ",".join("?" * len(zones)) + ")"
                params.extend(zones)
            if subzones:
                where += " AND subzone IN (" + ",".join("?" * len(subzones)) + ")"
                params.extend(subzones)
            allowed = {
                int(r[0])
                for r in conn.execute(f"SELECT raw_turn_id FROM zone_index WHERE {where}", params).fetchall()
            }
            # S15(a): one source of truth for a chunk's zone. A raw with
            # NO zone_index rows at all was never indexed; its only zone
            # signal is raw_turns.zone, which both label paths already
            # use (add_zone_metadata fallback, enrich gap-fill). Admit
            # it iff raw_turns.zone matches a pinned zone. A raw WITH
            # rows but all retired (zero live) is NEVER admitted here:
            # every line retired means never served, no fallback. A
            # never-indexed raw carries no subzone, so it cannot satisfy
            # a subzone pin -- fail closed (not admitted). Bounded to the
            # raw_ids in play, never a whole-table scan. Flag-off keeps
            # the legacy behavior byte-identical.
            if _askfix_s15_enabled() and not subzones:
                indexed_among = {
                    int(r[0])
                    for r in conn.execute(
                        f"SELECT raw_turn_id FROM zone_index WHERE raw_turn_id IN ({raw_ph}) GROUP BY raw_turn_id",
                        raw_ids,
                    ).fetchall()
                }
                never_ids = [r for r in raw_ids if r not in indexed_among]
                if never_ids:
                    nph = ",".join("?" * len(never_ids))
                    zph = ",".join("?" * len(zones))
                    allowed |= {
                        int(r[0])
                        for r in conn.execute(
                            f"SELECT id FROM raw_turns WHERE id IN ({nph}) AND zone IN ({zph})",
                            (*never_ids, *zones),
                        ).fetchall()
                    }
        else:
            allowed = set(raw_ids)
        # SQ-2 track law, applied only when the caller names a track
        # context (tracks/corpus_view): a raw then passes only when a LIVE
        # line of a track served in that context backs it. With no track
        # context named, this filter stays the SQ-1 zone/subzone filter
        # (live lines only) and the routes layer applies eligibility --
        # several callers bind this function with its historical signature.
        if tracks is not None or corpus_view is not None:
            serving = resolve_serving_tracks(
                conn, sorted(allowed), tracks=tracks, corpus_view=corpus_view,
                zone_order=zones or None,
            )
            allowed = {raw_id for raw_id in allowed if serving.get(raw_id) is not None}
        return [hit for hit in hits if int(hit.get("raw_turn_id") or 0) in allowed]

    if corpus_view in ("pinned_only", "candidate_only"):
        # Bench universes are defined over zone_index lines/pins; a pre-track
        # database has neither, so the universe is empty by definition.
        return []
    if subzones:
        return []
    cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(raw_turns)").fetchall()}
    if "zone" not in cols:
        return hits
    if not zones:
        return hits
    zone_ph = ",".join("?" * len(zones))
    allowed = {
        int(r[0])
        for r in conn.execute(
            f"SELECT id FROM raw_turns WHERE id IN ({raw_ph}) AND zone IN ({zone_ph})",
            (*raw_ids, *zones),
        ).fetchall()
    }
    return [hit for hit in hits if int(hit.get("raw_turn_id") or 0) in allowed]


def raw_latest_responses_query(
    conn: sqlite3.Connection,
    query: str,
    top_k: int,
    zones: list[str] | None = None,
    subzones: list[str] | None = None,
) -> list[dict[str, Any]]:
    writer = "codex" if re.search(r"\bcodex\b", query, re.I) else None
    zones = zones or []
    subzones = subzones or []
    params: list[Any] = []
    cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(raw_turns)").fetchall()}
    where = "length(assistant_response) > 0"
    if "deleted_at" in cols:
        where += " AND deleted_at IS NULL"
    if writer:
        where += " AND writer = ?"
        params.append(writer)
    if _zone_index_available(conn) and (zones or subzones):
        zi_parts: list[str] = ["zi.raw_turn_id = raw_turns.id"]
        if "deleted_at" in _table_columns_set(conn, "zone_index"):
            zi_parts.append("zi.deleted_at IS NULL")
        if zones:
            zi_parts.append("zi.zone IN (" + ",".join("?" * len(zones)) + ")")
            params.extend(zones)
        if subzones:
            zi_parts.append("zi.subzone IN (" + ",".join("?" * len(subzones)) + ")")
            params.extend(subzones)
        where += " AND EXISTS (SELECT 1 FROM zone_index zi WHERE " + " AND ".join(zi_parts) + ")"
    elif zones and "zone" in cols:
        where += " AND zone IN (" + ",".join("?" * len(zones)) + ")"
        params.extend(zones)
    elif subzones:
        return []
    rows = conn.execute(
        f"""
        SELECT id, writer, session_id, project, source_path, source_line_start,
               source_line_end, turn_index, user_timestamp, assistant_timestamp,
               user_prompt, assistant_response
        FROM raw_turns
        WHERE {where}
        ORDER BY COALESCE(assistant_timestamp, created_at) DESC, id DESC
        LIMIT ?
        """,
        (*params, top_k),
    ).fetchall()
    hits = []
    for row in rows:
        snippet = (
            f"User prompt: {truncate_excerpt(clean_space(row['user_prompt']), 260)} "
            f"Assistant response: {truncate_excerpt(clean_space(row['assistant_response']), 900)}"
        )
        hits.append(
            {
                "id": int(row["id"]),
                "raw_turn_id": int(row["id"]),
                "score": 0.5 if _askfix_s11_enabled() else 1.0,  # S11 cap: contract §1.4 degenerate 0.5 (was fabricated 1.0)
                "source": "raw_latest_responses",
                "writer": row["writer"],
                "project": row["project"],
                "subject": "latest-assistant-response",
                "subtopic": f"turn {row['turn_index']} at {row['assistant_timestamp'] or row['user_timestamp']}",
                "snippet": snippet,
                "source_ref": f"{row['source_path']}:{row['source_line_start']}",
                "mood": "neutral",
                "priority": 1 if _askfix_s11_enabled() else 20,  # S11 cap: schema default 1 (was 20)
                "session_id": row["session_id"],
                "turn_index": int(row["turn_index"]),
                "assistant_timestamp": row["assistant_timestamp"],
                "user_prompt": row["user_prompt"],
                "assistant_response": row["assistant_response"],
            }
        )
    return hits

def query_is_latest_responses(query: str) -> bool:
    return bool(LATEST_RESPONSE_RE.search(query) and re.search(r"session|codex|user|assistant|response|trả\s*lời|tra\s*loi", query, re.I))


def should_pre_search(body: dict[str, Any]) -> tuple[bool, str, str, list[str], dict[str, Any]]:
    planned_action = clean_space(body.get("planned_action") or body.get("action") or "")
    from clm_lib.retrieval_contract import query_text
    prompt = query_text(body)
    if not planned_action and not prompt:
        raise ValueError("missing required field: one of planned_action, action, prompt, prompt_or_intent, q, query")
    gate_text = f"{planned_action}\n{prompt}".strip()
    memory_query = prompt or planned_action
    chunks = split_query_chunks(memory_query)
    planned_is_search = bool(SEARCH_ACTION_RE.search(planned_action))
    prompt_is_search = bool(SEARCH_ACTION_RE.search(prompt))
    gate_is_search = bool(SEARCH_ACTION_RE.search(gate_text))
    heuristic_needed = gate_is_search and (not planned_action or planned_is_search or prompt_is_search)
    gatekeeper = local_librarian_gatekeeper(gate_text, memory_query)
    if gatekeeper.get("available"):
        gate_query = clean_space(gatekeeper.get("query") or memory_query)[:MAX_QUERY_CHARS]
        gate_chunks = split_query_chunks(gate_query)
        if gatekeeper.get("decision") == "search":
            return True, gate_query, "local_librarian_search", gate_chunks, gatekeeper
        return False, gate_query, "local_librarian_no", gate_chunks, gatekeeper
    gatekeeper = openrouter_gatekeeper(gate_text, memory_query)
    if gatekeeper.get("available"):
        gate_query = clean_space(gatekeeper.get("query") or memory_query)[:MAX_QUERY_CHARS]
        gate_chunks = split_query_chunks(gate_query)
        if gatekeeper.get("decision") == "search":
            return True, gate_query, "llm_gatekeeper_search", gate_chunks, gatekeeper
        return False, gate_query, "llm_gatekeeper_no", gate_chunks, gatekeeper
    if heuristic_needed:
        fallback = {"available": False, "mode": "heuristic", "decision": "search", "reason": gatekeeper.get("reason", "llm_unavailable")}
        return True, memory_query[:MAX_QUERY_CHARS], "heuristic_data_gathering_gate", chunks, fallback
    # CHURN2707: both gatekeepers unavailable (e.g. missing_openrouter_api_key) must NOT
    # block memory retrieval — that made /ask always return no_context ("không tìm thấy
    # câu trả lời") even when the memory clearly has hits. Fail OPEN to search: when the
    # gatekeeper cannot decide, retrieve (relevance scoring still filters the hits).
    fallback = {"available": False, "mode": "heuristic", "decision": "search", "reason": gatekeeper.get("reason", "llm_unavailable")}
    return True, memory_query[:MAX_QUERY_CHARS], "heuristic_fail_open_search", chunks, fallback







def machine_cluster_report_help_contract() -> dict[str, Any]:
    return {
        "required_any": ["raw_ids", "raw_turn_ids", "raw_id", "raw_turn_id", "query", "q"],
        "read_only": True,
        "candidate_only": True,
        "returns": ["ok", "result", "version", "generated_at", "cluster_id", "query", "raw_ids", "distilled_point_ids", "rag_chunk_ids", "vector_chunk_ids", "coverage", "retrieval_quality", "warnings", "selection_policy", "issue_class_coverage", "objects", "candidate_only", "apply_status", "read_only", "query_only", "schema_issues", "elapsed_ms"],
    }



def librarian_adjudication_help_contract() -> dict[str, Any]:
    return {
        "required": ["machine_report", "qwen_final"],
        "accepted_aliases": {"local_llm_final": "qwen_final", "qwen3_final": "qwen_final"},
        "read_only": True,
        "candidate_only": True,
        "returns": ["ok", "result", "version", "generated_at", "cluster_id", "adjudicator_mode", "raw_vs_machine_gaps", "raw_vs_local_llm_gaps", "raw_vs_Qwen3_gaps", "hallucination_risk", "approved_candidates", "rejected_candidates", "improvement_candidates", "candidate_only", "apply_status", "read_only", "elapsed_ms"],
    }



_TEXT_EXT_ALLOWLIST = {
    ".txt", ".md", ".markdown", ".json", ".jsonl", ".yaml", ".yml", ".csv",
    ".log", ".py", ".js", ".ts", ".tsx", ".jsx", ".html", ".css",
    ".xml", ".toml", ".ini", ".cfg", ".ps1", ".bat", ".sh", ".sql",
}

# Binary extensions that must always be rejected even if accidentally added
# to the allowlist — consistent with guardrail report exclusions.
_EXCLUDE_SUFFIXES: set[str] = {
    ".exe", ".dll", ".so", ".dylib", ".bin", ".dat", ".db", ".sqlite",
    ".png", ".jpg", ".jpeg", ".gif", ".bmp", ".ico", ".webp", ".svg",
    ".mp3", ".mp4", ".avi", ".mov", ".mkv", ".flac", ".wav", ".ogg",
    ".zip", ".tar", ".gz", ".bz2", ".xz", ".7z", ".rar",
    ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx",
    ".woff", ".woff2", ".ttf", ".otf", ".eot",
}


_INGEST_JOBS: dict[str, dict[str, Any]] = {}
MAX_INGEST_JOBS = 64

def _register_job(job_id: str, status: str, progress_pct: int, inserted: int, skipped: int, errors: int, source_type: str, zone: str) -> None:
    """Register/update an ingest job in the in-memory tracking dict."""
    _INGEST_JOBS[job_id] = {
        "job_id": job_id,
        "status": status,
        "progress_pct": progress_pct,
        "inserted": inserted,
        "skipped": skipped,
        "errors": errors,
        "source_type": source_type,
        "zone": zone,
        "updated_at": utc_now(),
    }
    if len(_INGEST_JOBS) > MAX_INGEST_JOBS:
        oldest = sorted(_INGEST_JOBS.keys(), key=lambda k: _INGEST_JOBS[k].get("updated_at", ""))[0]
        del _INGEST_JOBS[oldest]





_SKIP_DIRS = {".git", "node_modules", "__pycache__", "venv", ".venv", ".tox", ".mypy_cache", ".pytest_cache"}
_BINARY_EXT = {
    ".exe", ".dll", ".so", ".dylib", ".bin", ".dat", ".db", ".sqlite",
    ".png", ".jpg", ".jpeg", ".gif", ".bmp", ".ico", ".webp", ".svg",
    ".mp3", ".mp4", ".avi", ".mov", ".mkv", ".flac", ".wav", ".ogg",
    ".zip", ".tar", ".gz", ".bz2", ".xz", ".7z", ".rar",
    ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx",
    ".woff", ".woff2", ".ttf", ".otf", ".eot", ".pyc", ".pyo", ".class",
}


def _walk_allowed_files(
    root: Path,
    recursive: bool,
    allowlist: set[str] | None = None,
    exclude: set[str] | None = None,
    max_file_mb: float = 5.0,
    max_files: int = 500,
    max_total_mb: float = 200.0,
) -> tuple[list[Path], list[dict[str, Any]]]:
    """Walk *root* yielding allowed text files.

    Skips symlinks, common cache dirs, and binary extensions.
    Returns ``(accepted_paths, skip_errors)``.
    """
    if allowlist is None:
        allowlist = _TEXT_EXT_ALLOWLIST
    if exclude is None:
        exclude = _EXCLUDE_SUFFIXES
    if isinstance(max_files, bool) or not isinstance(max_files, int) or max_files < 0:
        raise ValueError("max_files must be a nonnegative integer")
    for value in (max_file_mb, max_total_mb):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
            raise ValueError("file size budgets must be finite nonnegative numbers")
    max_bytes = int(max_file_mb * 1024 * 1024)
    max_total_bytes = int(max_total_mb * 1024 * 1024)
    accepted: list[Path] = []
    skipped: list[dict[str, Any]] = []
    total_bytes = 0
    if not root.is_dir():
        skipped.append({"path": str(root), "error": "not a directory", "error_name": "NotADirectory"})
        return accepted, skipped
    from clm_lib.ingest_paths import walk_contained
    def on_walk_error(exc):
        skipped.append({"path": str(root), "error": str(exc), "error_name": "INGEST_PATH_REJECTED"})
    walker = walk_contained(root, recursive=recursive, onerror=on_walk_error)
    for dirpath, dirnames, filenames in walker:
        dirnames[:] = [d for d in dirnames if d not in _SKIP_DIRS and not d.startswith(".")]
        for fname in filenames:
            fpath = Path(dirpath) / fname
            if fpath.is_symlink():
                skipped.append({"path": str(fpath), "error": "symlink skipped", "error_name": "SymlinkSkipped"})
                continue
            if not fpath.is_file():
                continue
            suffix = fpath.suffix.lower()
            if suffix in exclude or suffix not in allowlist:
                continue
            try:
                size = fpath.stat().st_size
            except OSError:
                skipped.append({"path": str(fpath), "error": "stat failed", "error_name": "StatFailed"})
                continue
            if size > max_bytes:
                skipped.append({
                    "path": str(fpath), "error": f"exceeds max_file_mb ({max_file_mb})",
                    "error_name": "FileTooLarge", "size_bytes": size,
                })
                continue
            if total_bytes + size > max_total_bytes:
                skipped.append({
                    "path": str(fpath), "error": "would exceed max_total_mb limit",
                    "error_name": "TotalSizeExceeded",
                })
                continue
            if len(accepted) >= max_files:
                skipped.append({"path": str(fpath), "error": "max_files limit reached", "error_name": "MaxFilesReached"})
                return accepted, skipped
            accepted.append(fpath)
            total_bytes += size
    return accepted, skipped


def _chunk_text_for_ingest(
    text: str,
    max_chars: int = 10000,
    chunk_chars: int = 2000,
) -> list[dict[str, Any]]:
    """Split *text* into chunks with content and line ranges.

    If the text is <= *max_chars*, returns a single chunk.
    Otherwise splits into chunks of ~*chunk_chars* chars preferring
    paragraph (double-newline) boundaries.
    """
    if not isinstance(text, str):
        raise ValueError("text must be a string")
    if any(isinstance(n, bool) or not isinstance(n, int) or n <= 0 for n in (max_chars, chunk_chars)):
        raise ValueError("max_chars and chunk_chars must be positive integers")
    if not text:
        return []
    if len(text) <= max_chars:
        lines = text[:-1].count("\n") + 1
        return [{"content": text, "line_start": 1, "line_end": lines}]
    chunks: list[dict[str, Any]] = []
    pos = 0
    current_line = 1
    while pos < len(text):
        end = min(pos + chunk_chars, len(text))
        if end < len(text):
            para_break = text.rfind("\n\n", pos, end)
            if para_break > pos:
                end = para_break + 2
        chunk_text = text[pos:end]
        chunk_lines = chunk_text.count("\n")
        line_start = current_line
        line_end = current_line + chunk_text[:-1].count("\n")
        chunks.append({"content": chunk_text, "line_start": line_start, "line_end": line_end})
        current_line += chunk_lines
        pos = end
    return chunks


def _structured_ingest_error(error: str, error_name: str, **extra: Any) -> dict[str, Any]:
    out = {"ok": False, "result": "error", "error": error, "error_name": error_name}
    out.update(extra)
    return out


def file_extension_allowed(suffix: str) -> bool:
    """Return True if *suffix* is in the text allowlist and NOT in the exclude set."""
    s = suffix.lower()
    return s in _TEXT_EXT_ALLOWLIST and s not in _EXCLUDE_SUFFIXES


def validate_ingest_file(file_path: Path, max_bytes: int, *, max_file_mb: float | None = None) -> dict[str, Any]:
    """Pure helper: validate a single file for ingest readiness.

    Returns ``{"ok": True, "content": str, "size": int, "source_path": str}``
    on success, or a structured error dict with ``error_name`` on rejection.
    Never raises — all checks produce structured skip/error names.
    """
    if not file_path.exists():
        return _structured_ingest_error("path not found", "PathNotFound", path=str(file_path))
    if file_path.is_dir():
        return _structured_ingest_error("folder path is not supported", "FolderPathNotSupported", path=str(file_path))
    if not file_extension_allowed(file_path.suffix):
        return _structured_ingest_error(
            "file extension is not allowlisted", "FileTypeNotAllowed",
            path=str(file_path), suffix=file_path.suffix,
        )
    size = file_path.stat().st_size
    if size > max_bytes:
        mb = max_file_mb if max_file_mb is not None else max_bytes / (1024 * 1024)
        return _structured_ingest_error(
            "file exceeds max_file_mb", "FileTooLarge",
            path=str(file_path), size_bytes=size, max_file_mb=mb,
        )
    from clm_lib.ingest_paths import IngestPathError, capture_contained
    try:
        data, source_path = capture_contained(file_path, max_bytes)
    except (OSError, IngestPathError) as exc:
        return _structured_ingest_error(str(exc), "INGEST_PATH_REJECTED", path=str(file_path))
    if not file_extension_allowed(Path(source_path).suffix):
        return _structured_ingest_error("file extension is not allowlisted", "FileTypeNotAllowed",
                                        path=source_path, suffix=Path(source_path).suffix)
    if b"\x00" in data:
        return _structured_ingest_error("binary/null-byte file rejected", "BinaryFileRejected", path=str(file_path))
    try:
        content = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return _structured_ingest_error("file is not valid utf-8 text", "DecodeError", path=str(file_path))
    return {"ok": True, "content": content, "size": len(data), "source_path": source_path}



def candidate_queue_preview_help_contract() -> dict[str, Any]:
    return {
        "required": ["adjudication"],
        "read_only": True,
        "candidate_only": True,
        "returns": ["ok", "result", "version", "cluster_id", "items", "count", "candidate_only", "apply_status", "read_only", "elapsed_ms"],
    }




# _UI_ASSET_ROOT đã gỡ (thư mục bin/toolq_ui không còn dứng sau khi gỡ UI workbench cũ).


# UI workbench cũ (_BROWSE_HTML + route /dashboard) đã gỡ bỏ 2026-08-19: UI duy nhất là UI/Qwen_html*.html serve qua _serve_ui_v7 tại /. 


def _ensure_review_table(conn) -> None:
    """Run canonical DDL only when this database has not reached our schema version."""
    try:
        row = conn.execute("SELECT max(version) FROM schema_versions").fetchone()
        if row and row[0] is not None and int(row[0]) >= SCHEMA_VERSION:
            return
    except sqlite3.OperationalError as exc:
        if "no such table" not in str(exc).casefold():
            raise
    ensure_schema(conn)
    conn.commit()

def _default_queue_dir() -> str:
    return str(HOME / "qsleep" / "queue")



def _run_ops_bat(name: str) -> dict[str, Any]:
    """Launch QSleep.bat / QWake.bat detached (UI control button). Local only.

    2026-07-11 fix (qwake 'không hoạt động'): the bats call bare `python`,
    but the HighIL service PATH has no python -> the bat printed into a
    vanishing console and did NOTHING. Now: (a) pass this API's own
    interpreter via CLM_PY env (bats prefer it), (b) capture output into
    ledger/ops_bat.log instead of a throwaway console so failures leave
    evidence."""
    import os as _os
    import subprocess as _sp
    import sys as _sys
    bat = Path(__file__).resolve().parents[1] / "qsleep" / name
    if not bat.exists():
        return {"ok": False, "result": "error", "error_name": "NOT_FOUND", "error": str(bat)}
    log = HOME / "qsleep" / "ledger" / "ops_bat.log"
    try:
        env = dict(_os.environ)
        env["CLM_PY"] = _sys.executable
        log.parent.mkdir(parents=True, exist_ok=True)
        with open(log, "ab") as fh:
            fh.write(f"\n=== {datetime.now(timezone.utc).isoformat()} {name} ===\n".encode())
            _sp.Popen(["cmd", "/c", str(bat)], cwd=str(Path(__file__).resolve().parents[1] / "qsleep"), env=env,
                      stdout=fh, stderr=fh,
                      creationflags=getattr(_sp, "CREATE_NO_WINDOW", 0))
        return {"ok": True, "result": "ops", "launched": name,
                "log": str(log), "note": "output ghi vao ledger/ops_bat.log"}
    except Exception as exc:
        return {"ok": False, "result": "error", "error_name": "LAUNCH_FAILED", "error": err_type_and_tail(exc, 160)}



def _apply_log(line):
    try:
        p = HOME / "qsleep" / "ledger" / "apply.log"
        with open(p, "a", encoding="utf-8") as f:
            f.write("[%s] %s%s" % (datetime.now(timezone.utc).isoformat(), line, chr(10)))
    except Exception:
        pass



# === Zone management handlers (Feature 3: dynamic zones) ===

import re as _re_zone_name




_PROVIDER_CONTROL_POST = frozenset(
    prefix + route for prefix in ("", "/api")
    for route in ("/qagent_save", "/qagent_probe", "/qagent_mode", "/qnight_backend")
) | {"/qagent_control_lock"}


class _SseReceiptSink:
    """Minimal receipt surface for the SSE lease reaper (F-02)."""
    def __init__(self):
        self.receipts = {}
    def stamp(self, name, value=None):
        import time as _t
        self.receipts[name] = _t.monotonic() if value is None else value


class Handler(BaseHTTPRequestHandler):
    server_version = "clm-librarian-api/0.1"
    protocol_version = "HTTP/1.1"

    def do_HEAD(self) -> None:  # noqa: N802
        # Monitoring/proxy clients commonly probe health with HEAD. Reuse GET
        # routing while suppressing the body so readiness checks do not report
        # a false API disconnect (BaseHTTPRequestHandler otherwise returns 501).
        self._head_only = True
        try:
            self.do_GET()
        finally:
            self._head_only = False
    def _log_client_disconnect(self, exc: BaseException) -> None:
        log_event({
            "kind": "client_disconnect",
            "path": urlparse(self.path).path,
            "method": self.command,
            "error_name": type(exc).__name__,
        })

    def _write_response(
        self,
        status: int,
        raw: bytes,
        content_type: str,
        extra_headers: dict[str, str] | None = None,
    ) -> bool:
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("X-Content-Type-Options", "nosniff")
            for name, value in (extra_headers or {}).items():
                self.send_header(name, value)
            self.end_headers()
            if not getattr(self, "_head_only", False):
                self.wfile.write(raw)
            self.wfile.flush()
            return True
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as exc:
            self._log_client_disconnect(exc)
            return False

    def _send(self, status: int, payload: dict[str, Any]) -> bool:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        return self._write_response(status, raw, "application/json; charset=utf-8")

    def _send_html(self, status: int, html: str) -> bool:
        raw = html.encode("utf-8")
        csp = (
            "default-src 'self'; "
            "script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; "
            "style-src 'self' 'unsafe-inline'; "
            "connect-src 'self' http://127.0.0.1:8082 http://127.0.0.1:8088 http://127.0.0.1:8089; "
            "img-src 'self' data: blob:; font-src 'self' data:; "
            "object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
        )
        return self._write_response(
            status,
            raw,
            "text/html; charset=utf-8",
            {"Content-Security-Policy": csp, "Referrer-Policy": "no-referrer"},
        )

    def _read_json(self, max_bytes: int = MAX_BODY_BYTES) -> dict[str, Any]:
        # Only restore keep-alive once the complete, valid body is consumed.
        was_closing = getattr(self, "close_connection", True)
        self.close_connection = True
        ctype = clean_space(self.headers.get("Content-Type") or "").casefold().split(";", 1)[0].strip()
        if ctype and not (ctype == "application/json" or (ctype.startswith("application/") and ctype.endswith("+json"))):
            raise UnsupportedMediaTypeError(f"unsupported Content-Type {ctype!r}; expected application/json")
        if self.headers.get("Transfer-Encoding"):
            raise ValueError("Transfer-Encoding is not supported; send Content-Length")
        lengths = self.headers.get_all("Content-Length") if hasattr(self.headers, "get_all") else [self.headers.get("Content-Length")]
        if not lengths or len(lengths) != 1:
            raise ValueError("exactly one Content-Length is required")
        length_text = str(lengths[0] or "").strip()
        if not length_text or not length_text.isascii() or not length_text.isdigit():
            raise ValueError("Content-Length must be a positive integer")
        length = int(length_text)
        if length > max_bytes:
            raise PayloadTooLargeError("request body too large")
        if length <= 0:
            raise ValueError("missing JSON body")
        raw = self.rfile.read(length)
        if len(raw) != length:
            raise ValueError("incomplete request body")
        def finite_float(value):
            number = float(value)
            if not __import__("math").isfinite(number):
                raise ValueError("JSON numbers must be finite")
            return number
        def invalid_constant(value):
            raise ValueError("invalid JSON numeric constant: " + value)
        def clean_json(value: Any) -> Any:
            if isinstance(value, str):
                if utf8_roundtrip_ok(value):
                    return value
                return "".join("\ufffd" if "\ud800" <= char <= "\udfff" else char for char in value)
            if isinstance(value, list):
                return [clean_json(item) for item in value]
            if isinstance(value, dict):
                return {clean_json(key): clean_json(item) for key, item in value.items()}
            return value

        try:
            parsed = json.loads(raw.decode("utf-8"), parse_constant=invalid_constant, parse_float=finite_float)
            if not isinstance(parsed, dict):
                raise ValueError(f"JSON body must be an object, got {type(parsed).__name__}")
            parsed = clean_json(parsed)
        except RecursionError as exc:
            raise ValueError("JSON body nested too deeply") from exc
        self.close_connection = was_closing
        return parsed

    _HOST_ALLOWED = {"127.0.0.1", "localhost", "::1"}

    def _control_origin_ok(self) -> bool:
        """The browser capability is valid only on the actual loopback listener."""
        from urllib.parse import urlsplit
        address = self.server.server_address
        if not isinstance(address, tuple) or len(address) < 2:
            return False
        bound_host, port = address[:2]
        if bound_host not in self._HOST_ALLOWED or self.client_address[0] not in self._HOST_ALLOWED:
            return False
        # Validate the request authority even when the general Host guard is disabled.
        origins = self.headers.get_all("Origin", [])
        hosts = self.headers.get_all("Host", [])
        sites = self.headers.get_all("Sec-Fetch-Site", [])
        if len(hosts) != 1 or len(origins) > 1 or len(sites) > 1:
            return False
        if sites and sites[0].strip().lower() != "same-origin":
            return False
        try:
            authority = urlsplit("http://" + hosts[0].strip())
            if (authority.hostname not in self._HOST_ALLOWED or (authority.port or 80) != port
                    or authority.username is not None or authority.password is not None
                    or any(c in hosts[0] for c in "/?#@")):
                return False
            if not origins:
                return bool(sites)
            origin = origins[0].strip()
            parsed = urlsplit(origin)
            return (parsed.scheme == "http" and parsed.hostname == authority.hostname
                    and parsed.port == port and parsed.username is None and parsed.password is None
                    and not parsed.path and not parsed.query and not parsed.fragment
                    and "?" not in origin and "#" not in origin)
        except ValueError:
            return False

    def _host_ok(self) -> bool:
        # H3 fix (2026-07-12 stress-test): DNS-rebinding / cross-origin guard.
        # Server binds loopback only, but a malicious web page can still POST to it
        # via a DNS name rebinded to 127.0.0.1. Reject any request whose Host header
        # hostname is not loopback. Absent Host (HTTP/1.0 / internal) stays lenient.
        # Toggle off with CLM_HOST_GUARD=0.
        if os.environ.get("CLM_HOST_GUARD", "1").strip() == "0":
            return True
        # Host alone does not stop a foreign page POSTing directly to localhost.
        # Browser Origin is unforgeable by page JavaScript. No-Origin clients are
        # trusted local automation; local ToolA/UI origins remain compatible.
        origin = self.headers.get("Origin")
        if origin is not None:
            from urllib.parse import urlsplit
            try:
                parsed = urlsplit(origin.strip())
                if (parsed.scheme not in ("http", "https")
                        or parsed.hostname not in self._HOST_ALLOWED
                        or parsed.username is not None or parsed.password is not None
                        or parsed.path or parsed.query or parsed.fragment):
                    return False
                _ = parsed.port  # validate malformed/out-of-range ports
            except ValueError:
                return False
        raw = (self.headers.get("Host") or "").strip().lower()
        if not raw:
            return True
        if raw.startswith("["):            # IPv6 literal e.g. [::1]:8082
            hostname = raw[1:raw.find("]")] if "]" in raw else raw[1:]
        else:
            hostname = raw.rsplit(":", 1)[0] if ":" in raw else raw
        return hostname in self._HOST_ALLOWED

    @staticmethod
    def _probe_local_service(port: int, path: str, timeout: float = 1.5) -> dict[str, Any]:
        """Probe local HTTP without collapsing HTTP errors into transport errors.

        A 503 is loading only when its bounded response body explicitly says
        'Loading model'. This keeps overload/proxy 503 responses fail-closed.
        """
        url = f"http://127.0.0.1:{port}{path}"
        status: int | None = None
        raw = ""
        try:
            with urlrequest.urlopen(url, timeout=timeout) as response:
                raw = response.read(4096).decode("utf-8", errors="replace")
                status = int(response.status)
        except urlerror.HTTPError as exc:
            status = int(exc.code)
            try:
                raw = exc.read(4096).decode("utf-8", errors="replace")
            except Exception:
                raw = ""
        except urlerror.URLError as exc:
            return {
                "ok": False,
                "status": None,
                "model": "",
                "url": url,
                "state": "down",
                "loading": False,
                "reason": "CONNECTION_ERROR",
                "body_preview": "",
                "error": err_type_and_tail(exc, 120),
            }
        except Exception as exc:
            return {
                "ok": False,
                "status": None,
                "model": "",
                "url": url,
                "state": "unknown",
                "loading": False,
                "reason": "PROBE_ERROR",
                "body_preview": "",
                "error": err_type_and_tail(exc, 120),
            }

        payload: dict[str, Any] = {}
        if raw.strip():
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, dict):
                    payload = parsed
            except json.JSONDecodeError:
                if status is not None and 200 <= status < 300:
                    preview = clean_space(raw)[:240]
                    return {
                        "ok": False,
                        "status": status,
                        "model": "",
                        "url": url,
                        "state": "unknown",
                        "loading": False,
                        "reason": "INVALID_JSON",
                        "body_preview": preview,
                        "error": "HTTP success returned invalid JSON",
                    }

        models = payload.get("data")
        model = models[0].get("id", "") if isinstance(models, list) and models and isinstance(models[0], dict) else ""
        ok = status is not None and 200 <= status < 300
        preview = clean_space(raw)[:240] if not ok else ""
        loading = status == 503 and "loading model" in raw.casefold()
        state = "loading" if loading else ("ready" if ok else "down")
        reason = "LOADING_MODEL" if loading else ("READY" if ok else f"HTTP_{status}")
        result: dict[str, Any] = {
            "ok": ok,
            "status": status,
            "model": model,
            "url": url,
            "state": state,
            "loading": loading,
            "reason": reason,
            "body_preview": preview,
        }
        if not ok:
            detail: Any = payload.get("error")
            if isinstance(detail, dict):
                detail = detail.get("message") or detail.get("type")
            result["error"] = _display_error_text(clean_space(str(detail or preview or reason))) or reason
        return result

    @staticmethod
    def _probe_gateway_health(port: int, timeout: float = 1.5) -> dict[str, Any]:
        """Fetch the full /health payload from a q_agent gateway (8088/8090).

        Returns both the LOCAL probe verdict (is the gateway process alive and
        serving HTTP 2xx) AND the UPSTREAM verdict (is the LTNAI provider
        reachable, per the q_agent background probe cached in the payload).
        This split is what lets the UI say "Local API: chạy / Upstream: lỗi"
        when the gateway is up but the cloud provider is down.
        """
        url = f"http://127.0.0.1:{port}/health"
        try:
            with urlrequest.urlopen(url, timeout=timeout) as response:
                raw = response.read(8192).decode("utf-8", errors="replace")
                status = response.status
            payload = json.loads(raw) if raw.strip() else {}
            if not isinstance(payload, dict):
                payload = {}
        except Exception as exc:
            return {"local_ok": False, "url": url,
                    "error": err_type_and_tail(exc, 120)}
        local_ok = 200 <= status < 300
        # upstream_ok from the q_agent background probe: True / False / None.
        # None = unknown-at-startup; do not fail the tile on it (probe may still
        # be on its first cycle), but DO surface the text so the UI can say
        # "đang kiểm tra...". stale=True = cache older than 90s, lower trust.
        upstream_ok = payload.get("upstream_ok")
        upstream_stale = bool(payload.get("upstream_stale"))
        upstream_error = payload.get("upstream_last_error") or payload.get("upstream_error_class")
        return {
            "local_ok": local_ok,
            "status": status,
            "url": url,
            "upstream_present": "upstream_ok" in payload,
            "upstream_ok": upstream_ok,
            "upstream_stale": upstream_stale,
            "upstream_last_check_ts": payload.get("upstream_last_check_ts"),
            "upstream_last_success_ts": payload.get("upstream_last_success_ts"),
            "upstream_error_class": payload.get("upstream_error_class"),
            # Sanitize: the gateway already returns a redacted upstream_last_error;
            # we additionally pass it through _display_error_text so an HTML
            # error page from the upstream can never reach a tile verbatim:
            # HTML documents become a short HTTP-code label, plain text is
            # kept, and the result stays within the 120-char budget so a
            # misbehaving upstream cannot stuff a long blob into the tile.
            "upstream_last_error": _display_error_text(upstream_error, payload.get("upstream_error_class")),
        }

    def _service_health(self) -> dict[str, Any]:
        api_health = handle_health()
        qwen_local = self._probe_local_service(8088, "/v1/models")
        bge_local = self._probe_local_service(8089, "/v1/models")
        bge_8094 = self._probe_local_service(8094, "/v1/models")
        reranker_local = self._probe_local_service(8093, "/v1/models")
        # For gateway-served services (qwen=8088 cloud drop-in, qgen=8090 gen
        # gateway) ALSO fetch the upstream verdict from the q_agent background
        # probe. A service tile is "ok" only when BOTH the local process is
        # alive AND the upstream provider is reachable. If the local probe
        # failed we do not even ask the gateway (it is down).
        qgen_gw = self._probe_gateway_health(8090)
        qwen_tile: dict[str, Any] = dict(qwen_local)
        # For a local llama 503, HTTP text alone is not enough to trust ownership.
        # Reuse the P1-A PID/start/model state machine; a foreign or unverifiable
        # owner must never be presented as a harmless loading generation.
        qwen_owner: dict[str, Any] = {}
        try:
            from mode_manager import llama_status as inspect_llama

            qwen_owner = inspect_llama()
        except Exception as exc:
            qwen_tile["owner_probe_error"] = err_type_and_tail(exc, 120)
        owner_state = str(qwen_owner.get("state") or "")
        local_state = str(qwen_local.get("state") or "")
        if local_state == "loading":
            if owner_state == "loading":
                for key in (
                    "pid",
                    "generation",
                    "process_name",
                    "model_expected",
                    "model_observed",
                ):
                    if qwen_owner.get(key) is not None:
                        qwen_tile[key] = qwen_owner.get(key)
                qwen_tile["reason"] = qwen_owner.get("reason") or "LOADING_MODEL"
            else:
                qwen_tile.update({
                    "ok": False,
                    "loading": False,
                    "state": owner_state if owner_state in {"down", "foreign", "unknown"} else "unknown",
                    "reason": qwen_owner.get("reason") or "LOADING_OWNER_UNVERIFIED",
                    "error": qwen_owner.get("reason") or "loading owner could not be verified",
                })
        elif local_state == "ready" and owner_state == "ready":
            for key in (
                "pid",
                "generation",
                "process_name",
                "model_expected",
                "model_observed",
            ):
                if qwen_owner.get(key) is not None:
                    qwen_tile[key] = qwen_owner.get(key)
        if qwen_local.get("ok"):
            # When the local port serves /v1/models (local Qwen OR cloud gateway),
            # only the cloud gateway also exposes /health with upstream_ok. Probe
            # it: if /health answers with a parsed payload, prefer its verdict;
            # otherwise treat upstream as unknown (legacy local Qwen) so we do
            # NOT flash a red tile on a healthy local server.
            qwen_gw = self._probe_gateway_health(8088)
            if qwen_gw.get("local_ok"):
                qwen_tile.update({
                    "local_only": owner_state == "ready" and local_state == "ready"
                                  and qwen_gw.get("upstream_present") is False,
                    "upstream_ok": qwen_gw.get("upstream_ok"),
                    "upstream_stale": qwen_gw.get("upstream_stale"),
                    "upstream_error_class": qwen_gw.get("upstream_error_class"),
                    "upstream_last_error": qwen_gw.get("upstream_last_error"),
                })
                if qwen_gw.get("upstream_ok") is False:
                    qwen_tile["ok"] = False
                    qwen_tile["error"] = qwen_gw.get("upstream_last_error") or "upstream down"
        qgen_tile: dict[str, Any] = {
            "ok": bool(qgen_gw.get("local_ok")) and qgen_gw.get("upstream_ok") is not False,
            "status": qgen_gw.get("status"),
            "url": qgen_gw.get("url"),
            "model": "qgen-gateway" if qgen_gw.get("local_ok") else "",
            "upstream_ok": qgen_gw.get("upstream_ok"),
            "upstream_stale": qgen_gw.get("upstream_stale"),
            "upstream_error_class": qgen_gw.get("upstream_error_class"),
            "upstream_last_error": qgen_gw.get("upstream_last_error"),
        }
        if not qgen_gw.get("local_ok") and qgen_gw.get("error"):
            qgen_tile["error"] = qgen_gw.get("error")
        elif qgen_gw.get("local_ok") and qgen_gw.get("upstream_ok") is False:
            qgen_tile["error"] = qgen_gw.get("upstream_last_error") or "upstream down"
        # PkgC-a (residual (a) cua Q-5): handle_health khai status CHU
        # ("healthy" / "degraded" / "unavailable", routes_read.handle_health);
        # "degraded" van giu ok=True o do (tien trinh api van tra loi, chi
        # lop semantic/retrieval bi degraded). Tile khong duoc lam phang
        # thanh ok day du: giu status chu tren tile, tach ma so ra
        # http_status, va dem degraded la khong-ok de header FE
        # ("{ok}/6 đầu kiểm tra sức khỏe", chi dem tile theo `ok`) nhat quan.
        api_ok_raw = bool(api_health.get("ok"))
        api_status_text = str(api_health.get("status") or "").strip().lower()
        if api_status_text not in ("healthy", "degraded", "unavailable"):
            api_status_text = "healthy" if api_ok_raw else "unavailable"
        api_degraded = api_status_text == "degraded"
        api_tile: dict[str, Any] = {
            "ok": api_ok_raw and not api_degraded,
            "status": api_status_text,
            "http_status": 200 if api_ok_raw else 503,
            "state": "degraded" if api_degraded else ("ready" if api_ok_raw else "down"),
            "degraded": api_degraded,
        }
        return {"ok": True, "services": {
            "api": api_tile,
            "qwen": qwen_tile,
            "bge": bge_local,
            "bge_8094": bge_8094,
            "qgen": qgen_tile,
            "reranker": reranker_local,
        }}

    def _serve_ui_v7(self) -> None:
        """Serve newest Qwen_html_*.html (UI v7) - shared by /, /ui, /ui/v7. Thu muc UI = toolQ_UI."""
        ui_v7_root = Path(__file__).resolve().parent.parent / "toolQ_UI"
        try:
            ui_v7_files = sorted(
                ui_v7_root.glob("Qwen_html_*.html"),
                key=lambda p: p.stat().st_mtime,
                reverse=True,
            )
            ui_v7_html = ui_v7_files[0].read_bytes() if ui_v7_files else None
        except OSError:
            ui_v7_html = None
        if ui_v7_html is None:
            self._send(404, {"ok": False, "error": "UI asset not found", "error_name": "UI_ASSET_NOT_FOUND"})
            return
        self._write_response(200, ui_v7_html, "text/html; charset=utf-8", {
            "Cache-Control": "no-cache", "Content-Security-Policy": "frame-ancestors 'none'",
        })

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        dispatch_reached = False
        try:
            if not self._host_ok():
                self._send(403, {
                    "ok": False,
                    "error": "forbidden host (loopback only)",
                    "error_name": "HOST_NOT_ALLOWED",
                })
                return
            dispatch_reached = True
            if path == "/qagent_control_token":
                if not self._control_origin_ok():
                    self._send(403, {"ok": False, "error_name": "HOST_NOT_ALLOWED"})
                    return
                raw = json.dumps({"ok": True, "control_token": qagent_control_token()}).encode()
                self._write_response(200, raw, "application/json; charset=utf-8", {"Cache-Control": "no-store"})
                return
            if path in ("/", "/ui", "/ui/v7"):
                self._serve_ui_v7()
                return
            if path in ("/ask_pref", "/api/ask_pref"):
                self._send(200, handle_ask_pref({}))
                return
            if path in ("/zones", "/ui/zones_page"):
                self._write_response(302, b"", "text/plain; charset=utf-8", {"Location": "/"})
                return
            if path == "/ui/zones":
                self._send(200, handle_ui_zones())
                return
            if path == "/ui/watched":
                self._send(200, handle_ui_watched())
                return
            if path == "/health":
                payload = handle_health()
                self._send(200 if payload.get("ok") else 503, payload)
                return
            if path == "/service_health":
                self._send(200, self._service_health())
                return
            if path == "/help":
                self._send(200, handle_help())
                return
            if path in ("/review_ingest/outcome", "/api/review_ingest/outcome"):
                from urllib.parse import parse_qs
                from clm_lib.review_outcomes import OutcomeStore, send_outcome
                params = parse_qs(urlparse(self.path).query, keep_blank_values=True)
                if (len(params) != 1 or not set(params) <= {"client_key", "defer_id"}
                        or any(len(values) != 1 for values in params.values())):
                    self._send(400, {"ok": False, "error_name": "INVALID_OUTCOME_HANDLE"})
                    return
                handles = {key: values[0] for key, values in params.items()}
                send_outcome(self, OutcomeStore(HOME).get(**handles))
                return
            if path in ("/ingest_status", "/api/ingest_status"):
                from urllib.parse import parse_qs
                qs = parse_qs(urlparse(self.path).query)
                body = {"job_id": (qs.get("job_id", [""])[0]).strip()}
                self._send(200, handle_ingest_status(body))
                return
            if path in ("/zone/list", "/api/zone/list"):
                self._send(200, handle_zone_list({}))
                return
            if path in ("/ops_progress", "/api/ops_progress"):
                self._send(200, handle_ops_progress({}))
                return
            if path in ("/ops_diagnose", "/api/ops_diagnose"):
                self._send(200, handle_ops_diagnose({}))
                return
            self._send(404, {"ok": False, "error": "not_found"})
            return
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as exc:
            self.close_connection = True
            self._log_client_disconnect(exc)
        except Exception as exc:
            self.close_connection = True
            log_event(exception_event("request_error", exc, path=path, method="GET"))
            if dispatch_reached:
                _record_handler_error(path, type(exc).__name__, degraded=False)
            self._send(500, {"ok": False, "result": "error", "error": "internal_server_error",
                             "error_name": type(exc).__name__})

    def _ask_stream_local(self, body, *, from_ask=False) -> None:
        """Stream local Ask; /ask opt-in preserves JSON token and backend policy."""
        import json as _json
        import math as _math
        import os as _os
        import socket as _sock
        import threading as _threading
        import time as _t
        import urllib.error as _ue
        import urllib.request as _ur
        from clm_lib.routes_read import ask_prepare, _ASK_MAX_IMAGES
        from clm_lib.admission import AdmissionRejected, get_pool

        self.close_connection = True
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("Connection", "close")
        self.end_headers()

        def _emit(ev, data):
            try:
                self.wfile.write(("event: %s\ndata: %s\n\n" % (ev, _json.dumps(data, ensure_ascii=False))).encode("utf-8"))
                self.wfile.flush()
                return True
            except Exception:
                return False

        _ticket = None
        resp = None
        deadline_timer = None
        deadline_expired = _threading.Event()
        error_name = "ASK_STREAM_ERROR"
        _local_lease = None
        _sse_intent = None
        _lease_mod = None
        completed = False
        start = _t.perf_counter()
        try:
            _stream_url = "http://127.0.0.1:8088/v1/chat/completions"
            _stream_headers = {"Content-Type": "application/json"}
            if from_ask:
                from clm_lib.backend_guard import resolve_backend
                target = str(body.get("model_target") or body.get("target") or "qnight").strip().lower()
                if target not in ("qnight", "qsleep"):
                    error_name = "ASK_TARGET_INVALID"
                    raise ValueError("model_target must be qnight or qsleep")
                decision = resolve_backend("ask", target=target, backend_override="local")
                if decision["cloud"]:
                    error_name = "ASK_STREAM_REQUIRES_LOCAL"
                    raise ValueError("resolved backend is not local; use JSON /ask for this backend")
                _stream_url = decision["url"]
                _stream_headers.update(decision["headers"])
            # R12-N01 GRANT-AT-ENTRY (SSE): ONE atomic epoch+lease decision at
            # handler entry, BEFORE ask_prepare/retrieval, under the SAME _LOCK
            # as the JSON leg. The flag is snapshotted ONCE here; an OFF flip
            # during retrieval cannot turn this ON-started stream into an OFF
            # caller (audit R11-N01 measured posts=["json","sse"] max=2). The
            # lease is held through retrieval AND generation.
            # R12-N02: a clean OFF (no holder, no drain) goes through
            # grant_at_entry(want_on=False), which closes a stale drained-ON
            # epoch AND registers the legacy intent atomically -- byte-equal
            # HEAD semantics (two concurrent OFF streams, no /slots probe),
            # exactly like the JSON clean-OFF fix (R11-N04). A live holder or
            # an in-progress drain still refuses: rollback fence preserved.
            from clm_lib import p3_local_lease as _lease_mod
            from clm_lib.routes_read import _env_flag as _sse_env_flag
            _sse_contract_on = _sse_env_flag("CLM_ASK_P3_CONTRACT", False)
            _gst, _gpay = _lease_mod.grant_at_entry(_stream_url, "ask_sse",
                                                    want_on=_sse_contract_on)
            if _gst == _lease_mod.ACQUIRED and isinstance(_gpay, _lease_mod.LocalLease):
                _local_lease = _gpay
                _local_lease.mark_intent()
            elif _gst == _lease_mod.INACTIVE and isinstance(_gpay, str):
                _sse_intent = _gpay
            else:
                error_name = "ASK_LOCAL_BUSY"
                raise ValueError("local generation lease held by another owner")
            if not _emit("status", {"stage": "retrieval"}):
                return
            prep = ask_prepare(body)
            if not isinstance(prep, dict) or not prep.get("ok"):
                _emit("error", {"error_name": prep.get("error_name") if isinstance(prep, dict) else "INVALID_PREPARATION",
                                "error": prep.get("error") if isinstance(prep, dict) else "invalid preparation"})
                _emit("done", {"ok": False})
                return
            if prep.get("result") == "no_context":
                if _emit("sources", {"sources": []}):
                    _emit("done", {"ok": True, "result": "no_context", "note": prep.get("note")})
                return
            # R6-N02 (kept): an OFF-era intent revalidates right before POST;
            # a stale one (epoch re-opened meanwhile) is completed and the
            # decision re-taken atomically -- never POST on a dead OFF right.
            if _sse_intent is not None and not _lease_mod.inactive_still_valid(_sse_intent):
                _lease_mod.complete_legacy_intent(_sse_intent)
                _sse_intent = None
                _st2, _res2 = _lease_mod.acquire_if_active(_stream_url, owner="ask_sse")
                if _st2 == _lease_mod.REFUSED:
                    error_name = "ASK_LOCAL_BUSY"
                    raise ValueError("local generation lease held by another owner")
                if _st2 == _lease_mod.ACQUIRED and isinstance(_res2, _lease_mod.LocalLease):
                    _local_lease = _res2
                    _local_lease.mark_intent()
                elif _st2 == _lease_mod.INACTIVE:
                    _sse_intent = _res2 if isinstance(_res2, str) else None
            if not _emit("sources", {"sources": prep.get("sources") or []}):
                return
            _ticket = get_pool().acquire("ask_stream")
            try:
                idle_sec = min(600, max(1, int(_os.environ.get("CLM_ASK_LOCAL_IDLE_SEC") or 120)))
            except (TypeError, ValueError):
                idle_sec = 120
            if from_ask:
                # /ask keeps its JSON token policy; legacy /ask_stream keeps its own.
                try:
                    max_tokens = min(8192, max(128, int(_os.environ.get("CLM_ASK_MAX_TOKENS") or 2048)))
                except (TypeError, ValueError):
                    max_tokens = 2048
            else:
                try:
                    max_tokens = min(32768, max(1, int(_os.environ.get("CLM_ASK_LOCAL_MAX_TOKENS") or _os.environ.get("CLM_ASK_MAX_TOKENS") or 3072)))
                except (TypeError, ValueError):
                    max_tokens = 3072

            def _remaining():
                remaining = float(_ticket.remaining())
                if not _math.isfinite(remaining) or remaining <= 0 or deadline_expired.is_set():
                    raise TimeoutError("ASK_LOCAL_BUDGET_EXCEEDED")
                return remaining

            # Match the existing /ask image contract, including HTTP(S) URLs.
            _image_urls = body.get("images") or body.get("image_urls") or []
            if isinstance(_image_urls, str):
                _image_urls = [_image_urls]
            if not isinstance(_image_urls, list):
                raise ValueError("images must be a list or URL string")
            _images = [u.strip() for u in _image_urls[:_ASK_MAX_IMAGES] if isinstance(u, str)
                       and u.strip().startswith(("data:image/", "http://", "https://"))
                       and (not u.strip().startswith("data:image/") or len(u.strip()) <= 1_500_000)]
            _uc = prep["user_prompt"]
            if _images:
                _parts = [{"type": "text", "text": _uc}]
                for _k, _u in enumerate(_images, 1):
                    _parts.append({"type": "text", "text": "[anh %d]" % _k})
                    _parts.append({"type": "image_url", "image_url": {"url": _u}})
                _uc = _parts
            payload = {"model": "qwen-local",
                       "messages": [{"role": "system", "content": prep["sys_prompt"]},
                                    {"role": "user", "content": _uc}],
                       "temperature": 0.3, "max_tokens": max_tokens, "stream": True,
                       "chat_template_kwargs": {"enable_thinking": True}}
            req = _ur.Request(_stream_url,
                              data=_json.dumps(payload).encode("utf-8"),
                              headers=_stream_headers, method="POST")
            # R12-N01/N02: the fence decision was made AT ENTRY under _LOCK
            # (grant_at_entry), before ask_prepare. It is NOT re-decided here:
            # re-reading the flag after retrieval let an ON-started stream run
            # OFF discipline (max_inflight=2, audit R11-N01), and
            # acquire_if_active on clean OFF left a drained-ON epoch open
            # (audit R11-N02). Here we only mark the POST on the entry lease.
            if _local_lease is not None:
                _local_lease.mark_post()
            # start includes retrieval and admission, not only model generation.
            error_name = "QWEN_UNAVAILABLE"
            resp = _ur.urlopen(req, timeout=min(idle_sec, _remaining()))
            error_name = "ASK_STREAM_ERROR"
            if getattr(resp, "status", 200) != 200:
                raise ValueError("upstream returned an unsuccessful HTTP status")
            upstream_socket = getattr(getattr(getattr(resp, "fp", None), "raw", None), "_sock", None)
            if upstream_socket is not None:
                # Interrupt a peer trickling bytes without a complete SSE line.
                # Keep descriptor ownership with resp until the timer is joined.
                def _expire():
                    deadline_expired.set()
                    try:
                        upstream_socket.shutdown(_sock.SHUT_RDWR)
                    except OSError:
                        pass
                deadline_timer = _threading.Timer(_remaining(), _expire)
                deadline_timer.daemon = True
                deadline_timer.start()
            answer_chars, wire_bytes, output_chars = 0, 0, 0
            reason_tail = ""
            completed = False
            while True:
                remaining = _remaining()
                if upstream_socket is not None:
                    upstream_socket.settimeout(min(idle_sec, remaining))
                line = resp.readline(262145)
                _remaining()
                wire_bytes += len(line)
                if len(line) > 262144 or wire_bytes > 8 * 1024 * 1024:
                    raise ValueError("upstream stream exceeds size budget")
                if not line:
                    break
                text = line.decode("utf-8").strip()
                if not text or not text.startswith("data:"):
                    continue
                data = text[5:].strip()
                if data == "[DONE]":
                    completed = True
                    break
                obj = _json.loads(data)
                if not isinstance(obj, dict) or obj.get("error"):
                    raise ValueError("invalid upstream stream object or error")
                choices = obj.get("choices")
                if choices == [] and isinstance(obj.get("usage"), dict):
                    continue
                if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
                    raise ValueError("invalid upstream choices")
                delta = choices[0].get("delta") or {}
                if not isinstance(delta, dict):
                    raise ValueError("invalid upstream delta")
                rc, ct = delta.get("reasoning_content"), delta.get("content")
                if any(value is not None and not isinstance(value, str) for value in (rc, ct)):
                    raise ValueError("upstream tokens must be text")
                output_chars += len(rc or "") + len(ct or "")
                if output_chars > 4 * 1024 * 1024:
                    raise ValueError("upstream output exceeds size budget")
                if rc:
                    reason_tail = (reason_tail + rc)[-1500:]
                    if not _emit("reasoning", {"t": rc}):
                        return
                if ct:
                    answer_chars += len(ct)
                    if not _emit("answer", {"t": ct}):
                        return
                finish = choices[0].get("finish_reason")
                if finish is not None:
                    if finish != "stop":
                        raise ValueError("upstream incomplete finish: " + str(finish)[:80])
                    completed = True
                    break
            if not completed:
                raise ValueError("upstream ended without completion")
            _akind = "final"
            if answer_chars == 0 and reason_tail.strip():
                fallback = "(model chua chot cau tra loi cuoi - phan suy luan):\n" + reason_tail.strip()
                if not _emit("answer", {"t": fallback, "answer_kind": "reasoning_fallback"}):
                    return
                answer_chars = len(fallback)
                _akind = "reasoning_fallback"
            if not answer_chars:
                raise ValueError("upstream completed without answer")
            _emit("done", {"ok": True, "result": "answer", "backend": "local",
                           "model": "qwen-local", "answer_chars": answer_chars, "answer_kind": _akind,
                           "elapsed_ms": int((_t.perf_counter() - start) * 1000)})
        except Exception as exc:
            if isinstance(exc, _ue.HTTPError):
                exc.close()
            if isinstance(exc, AdmissionRejected):
                error_name = exc.error_name
            elif deadline_expired.is_set():
                error_name = "ASK_LOCAL_BUDGET_EXCEEDED"
            elif isinstance(exc, _sock.timeout):
                error_name = "ASK_LOCAL_BUDGET_EXCEEDED" if deadline_expired.is_set() or str(exc) == "ASK_LOCAL_BUDGET_EXCEEDED" else "ASK_LOCAL_IDLE_TIMEOUT"
            from clm_lib.error_format import err_type_and_tail
            from clm_lib.backend_guard import BackendConflictError, backend_error_packet
            if isinstance(exc, BackendConflictError):
                error_name = exc.error_name
                _emit("error", backend_error_packet(exc))
            else:
                _emit("error", {"error_name": error_name, "error": err_type_and_tail(exc, 500)})
            _emit("done", {"ok": False, "result": "error", "error_name": error_name})
        finally:
            if deadline_timer is not None:
                deadline_timer.cancel()
                deadline_timer.join(1)
            if resp is not None:
                try:
                    resp.close()
                except Exception:
                    pass
            if _sse_intent is not None and _lease_mod is not None:
                # R6-N02: complete the SSE legacy intent after transport close
                # so an epoch-open drain knows this OFF-era stream is done.
                try:
                    _lease_mod.complete_legacy_intent(_sse_intent)
                except Exception:
                    pass
            if _local_lease is not None and _lease_mod is not None and isinstance(_local_lease, _lease_mod.LocalLease):
                if _local_lease.post_at is None:
                    # R12-N01: the entry lease was granted before retrieval but
                    # this request never POSTed (no_context, prep error, busy
                    # raise, client gone). No transport existed -> safe direct
                    # release (same 3-state rule as the JSON wrapper R10-N01);
                    # never fabricate an idle probe for work that never ran.
                    try:
                        _local_lease.note_transport_closed()
                        _local_lease.idle_proof = True
                        _local_lease.idle_at = _t.monotonic()
                        _local_lease.release()
                    except Exception:
                        pass
                else:
                    # F-02: EOF -- and even a DONE/finish line -- is NOT proof the
                    # server stopped generating. Release ONLY on transport-closed
                    # AND an explicit /slots idle proof; a failed probe keeps the
                    # fence for a bounded reaper (never a fake release).
                    try:
                        _local_lease.note_transport_closed()
                        if _local_lease.wait_idle():
                            _local_lease.release()
                        else:
                            from clm_lib.p3_seam import _schedule_lease_reaper
                            _schedule_lease_reaper(_local_lease, _SseReceiptSink())
                    except Exception:
                        pass
            if _ticket is not None:
                try:
                    _ticket.release()
                except Exception:
                    pass

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        if not self._host_ok():
            self.close_connection = True
            self._send(403, {"ok": False, "error": "forbidden host (loopback only)",
                             "error_name": "HOST_NOT_ALLOWED"})
            return
        # Sprint 4 (2026-10-09): graceful shutdown endpoint (loopback-only).
        # Runner calls this before Stop-Process -Force so in-flight requests
        # finish and audit rows are not orphaned.
        if path in ("/shutdown", "/api/shutdown"):
            import threading
            threading.Thread(target=self.server.shutdown, daemon=True).start()
            self._send(200, {"ok": True, "shutting_down": True})
            return
        # check the token bucket BEFORE reading the request body, so a
        # flooding client cannot make the server parse large payloads.
        from clm_lib import rate_limit as _rate_limit
        if _rate_limit.canonical_route(path) is not None:
            # client_address always exists on a real BaseHTTPRequestHandler;
            # the getattr fallback keeps synthetic/test handlers working and
            # still rate-limits them under one shared key (fail-closed).
            _rl_client = getattr(self, "client_address", None)
            _rl_ip = _rl_client[0] if _rl_client else "unknown"
            _rl_allowed, _rl_retry_after = _rate_limit.check_ingest_limit(
                _rl_ip, path)
            if not _rl_allowed:
                self.close_connection = True
                self._send(429, {"ok": False, "error_name": "RATE_LIMITED",
                                 "reason": "ingest rate limit exceeded for this client and route",
                                 "route": path,
                                 "retry_after_ms": int(_rl_retry_after * 1000)})
                return
        dispatch_reached = False
        try:
            # /ask and /ask_stream can carry base64 images -> larger body cap.
            _max_body = MAX_ASK_BODY_BYTES if path in ("/ask", "/api/ask", "/ask_stream", "/api/ask_stream") else MAX_BODY_BYTES
            body = self._read_json(_max_body)
            # Persist intent before dispatch: post-commit diagnostics cannot undo
            # a mutation, and must not turn a successful commit into a retry.
            # Sprint 2 (2026-10-09): audit path has its own timeout so a slow/hung
            # DB write cannot block request dispatch. "timeout" -> fail-open
            # (warning already on stderr); "failed" keeps the old fail-closed 503.
            _log_status = _log_event_with_timeout({"kind": "request_intent", "method": "POST",
                          "path": path, "request_id": uuid.uuid4().hex},
                         durable=True)
            if _log_status == "failed":
                self._send(503, {"ok": False, "result": "degraded",
                                 "error": "audit persistence unavailable; request not executed",
                                 "error_name": "AUDIT_UNAVAILABLE"})
                return
            if self.headers.get("Sec-Fetch-Site", "").strip().lower() == "cross-site" and path in _PROVIDER_CONTROL_POST:
                self._send(403, {"ok": False, "error_name": "HOST_NOT_ALLOWED"})
                return
            dispatch_reached = True
            if path == "/qagent_control_lock":
                self._send(200, lock_qagent_control(self.headers.get("X-ToolQ-Control-Token", "")))
                return
            if path in ("/pre_search", "/api/pre_search"):
                from clm_lib.interactive_hold import InteractiveHold
                with InteractiveHold("pre_search", db_path=DB_PATH) as _hold:
                    _yield = _hold.wait_for_writer_yield()
                    # D3 (F2 MAP): reader_yield telemetry — fail-open, never gates admission.
                    _log_event_with_timeout(
                        {"kind": "reader_yield", "route": "pre_search",
                         "yield_handshake": _yield},
                        durable=False)
                    if _yield.get("safe") is not True or _yield.get("fail_open"):
                        self._send(503, {"ok": False, "result": "degraded",
                                         "error_name": "WRITER_YIELD_UNAVAILABLE",
                                         "reason": _yield["reason"], "yield_handshake": _yield})
                        return
                    _result = handle_pre_search(body)
                    if _yield.get("fail_open"):
                        _result = dict(_result, result="degraded", degraded=True, reason=_yield["reason"])
                    _lease = _hold.check_lease()
                    if not _lease.get("safe"):
                        self._send(503, {"ok": False, "result": "degraded",
                                         "reason": _lease["reason"], "yield_handshake": _lease})
                        return
                    self._send(200, dict(_result, yield_handshake=_yield))
                return
            if path in ("/query", "/api/query"):
                from clm_lib.interactive_hold import InteractiveHold
                with InteractiveHold("query", db_path=DB_PATH) as _hold:
                    _yield = _hold.wait_for_writer_yield()
                    # D3 (F2 MAP): reader_yield telemetry — fail-open, never gates admission.
                    _log_event_with_timeout(
                        {"kind": "reader_yield", "route": "query",
                         "yield_handshake": _yield},
                        durable=False)
                    if _yield.get("safe") is not True or _yield.get("fail_open"):
                        self._send(503, {"ok": False, "result": "degraded",
                                         "error_name": "WRITER_YIELD_UNAVAILABLE",
                                         "reason": _yield["reason"], "yield_handshake": _yield})
                        return
                    _result = handle_query(body)
                    if _yield.get("fail_open"):
                        _result = dict(_result, result="degraded", degraded=True, reason=_yield["reason"])
                    _lease = _hold.check_lease()
                    if not _lease.get("safe"):
                        self._send(503, {"ok": False, "result": "degraded",
                                         "reason": _lease["reason"], "yield_handshake": _lease})
                        return
                    self._send(200, dict(_result, yield_handshake=_yield))
                return
            if path in ("/qwen_feedback", "/api/qwen_feedback"):
                self._send(200, handle_qwen_feedback(body))
                return
            if path in ("/machine_cluster_report", "/api/machine_cluster_report"):
                self._send(200, handle_machine_cluster_report(body))
                return
            if path in ("/graph3d", "/api/graph3d"):
                self._send(200, handle_graph3d(body))
                return
            # JSON remains compatible; streaming must be an explicit boolean opt-in.
            _ask_stream_optin = path in ("/ask", "/api/ask") and body.get("stream") is True
            if _ask_stream_optin and str(body.get("backend") or "").strip().lower() != "local":
                self._send(400, {"ok": False, "error_name": "ASK_STREAM_REQUIRES_LOCAL",
                                 "error": "stream=true requires backend=local; api/cli/auto streaming is not supported"})
                return
            if path in ("/ask_stream", "/api/ask_stream") or _ask_stream_optin:
                from clm_lib.interactive_hold import InteractiveHold
                with InteractiveHold("ask", db_path=DB_PATH) as _hold:
                    _yield = _hold.wait_for_writer_yield()
                    # D3 (F2 MAP): reader_yield telemetry — fail-open, never gates admission.
                    _log_event_with_timeout(
                        {"kind": "reader_yield", "route": "ask_stream",
                         "yield_handshake": _yield},
                        durable=False)
                    if _yield.get("safe") is not True or _yield.get("fail_open"):
                        self._send(503, {"ok": False, "result": "degraded",
                                         "error_name": "WRITER_YIELD_UNAVAILABLE",
                                         "reason": _yield["reason"], "yield_handshake": _yield})
                        return
                    if _yield.get("fail_open"):
                        self._send(503, {"ok": False, "result": "degraded",
                                         "reason": _yield["reason"], "yield_handshake": _yield})
                        return
                    self._hold_lease_check = _hold.check_lease
                    try:
                        if _ask_stream_optin:
                            self._ask_stream_local(body, from_ask=True)
                        else:
                            self._ask_stream_local(body)
                    finally:
                        self._hold_lease_check = None
                return
            if path in ("/ask", "/api/ask"):
                from clm_lib.interactive_hold import InteractiveHold
                with InteractiveHold("ask", db_path=DB_PATH) as _hold:
                    _yield = _hold.wait_for_writer_yield()
                    # D3 (F2 MAP): reader_yield telemetry — fail-open, never gates admission.
                    _log_event_with_timeout(
                        {"kind": "reader_yield", "route": "ask",
                         "yield_handshake": _yield},
                        durable=False)
                    if _yield.get("safe") is not True or _yield.get("fail_open"):
                        self._send(503, {"ok": False, "result": "degraded",
                                         "error_name": "WRITER_YIELD_UNAVAILABLE",
                                         "reason": _yield["reason"], "yield_handshake": _yield})
                        return
                    _result = handle_ask(body)
                    if _yield.get("fail_open"):
                        _result = dict(_result, result="degraded", degraded=True, reason=_yield["reason"])
                    _lease = _hold.check_lease()
                    if not _lease.get("safe"):
                        self._send(503, {"ok": False, "result": "degraded",
                                         "reason": _lease["reason"], "yield_handshake": _lease})
                        return
                    self._send(200, dict(_result, yield_handshake=_yield))
                return
            if path in ("/librarian_adjudication", "/api/librarian_adjudication"):
                self._send(200, handle_librarian_adjudication(body))
                return
            if path in ("/candidate_queue_preview", "/api/candidate_queue_preview"):
                self._send(200, handle_candidate_queue_preview(body))
                return
            if path in ("/capture", "/api/capture"):
                self._send(200, handle_capture(body))
                return
            if path in ("/ingest_path", "/api/ingest_path"):
                self._send(200, handle_ingest_path(body))
                return
            if path in ("/browse", "/api/browse"):
                self._send(200, handle_browse(body))
                return
            if path in ("/observability", "/api/observability"):
                self._send(200, handle_observability(body))
                return
            if path in ("/provenance", "/api/provenance"):
                self._send(200, handle_provenance(body))
                return
            if path in ("/maintenance_diagnostics", "/api/maintenance_diagnostics"):
                self._send(200, handle_maintenance_diagnostics(body))
                return
            if path in ("/qagent_status", "/api/qagent_status"):
                self._send(200, handle_qagent_status(body))
                return
            if path in ("/qagent_models", "/api/qagent_models"):
                self._send(200, handle_qagent_models(body))
                return
            if path in ("/qagent_save", "/api/qagent_save"):
                self._send(200, handle_qagent_save(body, control_token=self.headers.get("X-ToolQ-Control-Token", "")))
                return
            if path in ("/qagent_probe", "/api/qagent_probe"):
                self._send(200, handle_qagent_probe(body, control_token=self.headers.get("X-ToolQ-Control-Token", "")))
                return
            if path in ("/qagent_mode", "/api/qagent_mode"):
                self._send(200, handle_qagent_mode(body, control_token=self.headers.get("X-ToolQ-Control-Token", "")))
                return
            if path in ("/qnight_backend", "/api/qnight_backend"):
                self._send(200, handle_qnight_backend(body, control_token=self.headers.get("X-ToolQ-Control-Token", "")))
                return
            if path in ("/ask_pref", "/api/ask_pref"):
                self._send(200, handle_ask_pref(body))
                return
            if path in ("/review_ingest", "/api/review_ingest"):
                from clm_lib.review_outcomes import send_outcome
                send_outcome(self, handle_review_ingest(body))
                return
            if path in ("/review_list", "/api/review_list"):
                self._send(200, handle_review_list(body))
                return
            if path in ("/review_apply", "/api/review_apply"):
                self._send(200, handle_review_apply(body))
                return
            if path in ("/review_reject", "/api/review_reject"):
                self._send(200, handle_review_reject(body))
                return
            if path in ("/ops_qsleep", "/api/ops_qsleep"):
                self._send(200, handle_ops_qsleep(body))
                return
            if path in ("/ops_qwake", "/api/ops_qwake"):
                self._send(200, handle_ops_qwake(body))
                return
            if path in ("/ops_mode_status", "/api/ops_mode_status"):
                self._send(200, handle_ops_mode_status(body))
                return
            if path in ("/ops_set_mode", "/api/ops_set_mode"):
                self._send(200, handle_ops_set_mode(body))
                return
            if path in ("/ops_bm25", "/api/ops_bm25"):
                self._send(200, handle_ops_bm25(body))
                return
            if path in ("/fts_maintain", "/api/fts_maintain"):
                self._send(200, handle_fts_maintain(body))
                return
            if path in ("/ops_qpause", "/api/ops_qpause"):
                self._send(200, handle_ops_qpause(body))
                return
            if path in ("/ingest_status", "/api/ingest_status"):
                self._send(200, handle_ingest_status(body))
                return
            if path in ("/ops_progress", "/api/ops_progress"):
                self._send(200, handle_ops_progress(body))
                return
            if path in ("/ops_diagnose", "/api/ops_diagnose"):
                self._send(200, handle_ops_diagnose(body))
                return
            if path in ("/ops_log_translate", "/api/ops_log_translate"):
                self._send(200, handle_ops_log_translate(body))
                return
            if path in ("/filter_preview", "/api/filter_preview"):
                self._send(200, handle_filter_preview(body))
                return
            if path in ("/filter_delete", "/api/filter_delete"):
                self._send(200, handle_filter_delete(body))
                return
            if path in ("/filter_undo", "/api/filter_undo"):
                self._send(200, handle_filter_undo(body))
                return
            if path in ("/filter_purge", "/api/filter_purge"):
                self._send(200, handle_filter_purge(body))
                return
            if path in ("/qjobs/run", "/api/qjobs/run"):
                self._send(200, handle_qjobs_run(body))
                return
            if path in ("/qjobs/run_qnight", "/api/qjobs/run_qnight"):
                self._send(200, handle_qjobs_run_qnight(body))
                return
            if path in ("/qjobs/pause", "/api/qjobs/pause"):
                out = handle_qjobs_pause(body)
                status = 400 if (isinstance(out, dict) and not out.get("ok")
                                 and out.get("error_name") in {"SOURCE_REQUIRED", "SOURCE_NOT_ALLOWED"}) else 200
                self._send(status, out)
                return
            if path in ("/qjobs/resume", "/api/qjobs/resume"):
                self._send(200, handle_qjobs_resume(body))
                return
            if path in ("/qjobs/status", "/api/qjobs/status"):
                self._send(200, handle_qjobs_status(body))
                return
            if path in ("/qjobs/finals", "/api/qjobs/finals"):
                self._send(200, handle_qjobs_finals(body))
                return
            if path in ("/qjobs/finals_view", "/api/qjobs/finals_view"):
                self._send(200, handle_qjobs_finals_view(body))
                return
            if path in ("/qjobs/apply_all", "/api/qjobs/apply_all"):
                self._send(200, handle_qjobs_apply_all(body))
                return
            if path in ("/zone/create", "/api/zone/create"):
                self._send(200, handle_zone_create(body))
                return
            if path in ("/zone/delete", "/api/zone/delete"):
                self._send(200, handle_zone_delete(body))
                return
            if path in ("/zone/watch", "/api/zone/watch"):
                self._send(200, handle_zone_watch(body))
                return
            if path in ("/zone/unwatch", "/api/zone/unwatch"):
                self._send(200, handle_zone_unwatch(body))
                return
            if path in ("/clear_zone", "/api/clear_zone"):
                self._send(200, handle_clear_zone(body))
                return
            self._send(404, {"ok": False, "error": "not_found"})
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as exc:
            self._log_client_disconnect(exc)
            return
        except Exception as exc:
            if isinstance(exc, (BackendConflictError, CloudNotAllowedForPipeline)):
                self._send(409, backend_error_packet(exc))
                return
            log_event(exception_event(
                "request_error",
                exc,
                path=path,
                method="POST",
                content_length=self.headers.get("Content-Length") or "0",
            ))
            if isinstance(exc, PayloadTooLargeError):
                status = 413
                public_error = str(exc)
            elif isinstance(exc, UnsupportedMediaTypeError):
                status = 415
                public_error = str(exc)
            elif isinstance(exc, ValueError):
                status = 400
                public_error = str(exc)
                if dispatch_reached:
                    _record_handler_error(path, type(exc).__name__, degraded=False)
            else:
                status = 500
                public_error = "internal_server_error"
                if dispatch_reached:
                    _record_handler_error(path, type(exc).__name__, degraded=False)
            error_packet = {
                "ok": False,
                "result": "error",
                "error": public_error,
                "error_name": type(exc).__name__,
            }
            if path in (
                "/librarian_adjudication",
                "/api/librarian_adjudication",
                "/candidate_queue_preview",
                "/api/candidate_queue_preview",
            ):
                error_packet.update({
                    "candidate_only": True,
                    "apply_status": "candidate_only",
                    "read_only": True,
                })
            self._send(status, error_packet)

    def log_message(self, fmt: str, *args: Any) -> None:
        ua = (self.headers.get("User-Agent") or "")[:160]
        cl = self.headers.get("Content-Length") or "0"
        log_event({"kind": "access", "client": self.client_address[0],
                   "user_agent": ua, "content_length": cl, "message": fmt % args})


def _api_schema_ready(conn: sqlite3.Connection) -> bool:
    required_tables = {
        "zones",
        "watched_folders",
        "rule_bridge_index",
        "schema_versions",
        "zone_index",
        "filter_events",
        *FILTER_TABLES,
    }
    tables = {str(row[0]) for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    ).fetchall()}
    if not required_tables.issubset(tables):
        return False
    filter_columns = {"deleted_at", "deleted_by", "deleted_reason"}
    if any(not filter_columns.issubset(_table_columns(conn, table)) for table in FILTER_TABLES):
        return False
    return {"zone", "source_type"}.issubset(_table_columns(conn, "raw_turns"))


def _prepare_startup_database() -> str:
    # Prove readiness without a writer slot. Optional warm-start maintenance must
    # never queue behind QNight and outlive the launcher's readiness deadline.
    schema_ready = False
    if DB_PATH.exists():
        with closing(connect_readonly()) as reader:
            schema_ready = _api_schema_ready(reader)
            if schema_ready:
                subzone_taxonomy(reader)
    try:
        with closing(connect(timeout=0.0) if schema_ready else connect()) as conn:
            try:
                status = "ready"
                if not schema_ready:
                    ensure_api_tables(conn)
                    ensure_filter_schema(conn)
                    schema_ready = _api_schema_ready(conn)
                    if not schema_ready:
                        raise RuntimeError("database schema remains incomplete after migration")
                    status = "migrated"
                refresh_rule_bridge(conn)
                subzone_taxonomy(conn)
                return status
            except BaseException:
                conn.rollback()
                raise
    except sqlite3.OperationalError as exc:
        from clm_lib.writer_admission import WriterBusy
        code = getattr(exc, "sqlite_errorcode", 0) or 0
        contention = (
            isinstance(exc, WriterBusy)
            or (code & 255) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
            or "locked" in str(exc).casefold()
        )
        if not schema_ready or not contention:
            raise
        log_event({
            "kind": "startup_rule_bridge_deferred",
            "error_name": type(exc).__name__,
            "reason": "database_locked",
        })
        return "rule_bridge_deferred"


def _retry_startup_rule_bridge(stop) -> None:
    """Retry optional maintenance outside the HTTP accept/request threads."""
    from clm_lib.writer_admission import WriterBusy
    delay = 5.0
    while not stop.wait(delay):
        try:
            with closing(connect(timeout=0.0)) as conn:
                try:
                    stats = refresh_rule_bridge(conn)
                except BaseException:
                    conn.rollback()
                    raise
            log_event({"kind": "startup_rule_bridge_ready", "stats": stats})
            return
        except Exception as exc:
            code = getattr(exc, "sqlite_errorcode", 0) or 0
            contention = isinstance(exc, WriterBusy) or (
                isinstance(exc, sqlite3.OperationalError) and (
                    (code & 255) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                    or "locked" in str(exc).casefold()))
            if not contention:
                log_event({"kind": "startup_rule_bridge_failed",
                           "error_name": type(exc).__name__, "error": err_type_and_tail(exc, 200)})
                return
            log_event({"kind": "startup_rule_bridge_deferred",
                       "error_name": type(exc).__name__, "reason": "database_locked"})
            delay = min(60.0, delay * 2.0)


class ToolQHTTPServer(ThreadingHTTPServer):
    # TCPServer defaults to a backlog of five, which rejects normal short bursts
    # before worker threads can accept them.
    request_queue_size = 128
    daemon_threads = True
    # Windows SO_REUSEADDR permits a second listener to bind the same port silently.
    # HTTPServer enables reuse by default, so explicitly disable it here.
    allow_reuse_address = False


def main() -> int:
    global P3_ASK_ADAPTER
    database_status = _prepare_startup_database()
    from clm_lib.p3_ask_adapter import install_trusted_p3_ask_adapter
    P3_ASK_ADAPTER = install_trusted_p3_ask_adapter()
    # A UI capability may only be issued to a same-origin page on loopback.
    initialize_qagent_control()
    httpd = ToolQHTTPServer((DEFAULT_HOST, DEFAULT_PORT), Handler)
    refresh_stop = threading.Event()
    refresh_thread = None
    if database_status == "rule_bridge_deferred":
        refresh_thread = threading.Thread(
            target=_retry_startup_rule_bridge, args=(refresh_stop,),
            name="startup-rule-bridge", daemon=True)
        refresh_thread.start()
    try:
        print(
            f"clm-librarian-api listening on http://{DEFAULT_HOST}:{DEFAULT_PORT} "
            f"database={database_status} p3_ask_adapter={'on' if P3_ASK_ADAPTER is not None else 'off'}",
            flush=True,
        )
        httpd.serve_forever()
    finally:
        refresh_stop.set()
        if refresh_thread is not None:
            refresh_thread.join(1.0)
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
