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

# Process-local cloud gatekeeper circuit breaker. A single probe is admitted
# after the open interval; concurrent requests keep using the local fallback.
GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD = 3
GATEKEEPER_CIRCUIT_OPEN_SEC = 30.0
GATEKEEPER_CIRCUIT_HALF_OPEN_COOLDOWN_SEC = 30.0
_GATEKEEPER_CIRCUIT_LOCK = threading.Lock()
_GATEKEEPER_CIRCUIT_FAILURES = 0
_GATEKEEPER_CIRCUIT_OPENED_UNTIL = 0.0
_GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT = False
if not str(getattr(sys.stdout, "encoding", "") or "").lower().replace("-", "").startswith("utf8"):
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")


from clm_lib.config import (
    ACTOR_MAX_CHARS,
    ANGRY_LEXICAL_BONUS,
    BIN_PATH,
    BM25_WEIGHT_CHUNK_TEXT,
    BM25_WEIGHT_SUBJECT,
    BM25_WEIGHT_SUBTOPIC,
    BM25_WEIGHT_TAGS,
    DATA_NOUN_RE,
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
    MAX_ASK_BODY_BYTES,
    MAX_BODY_BYTES,
    MAX_QUERY_CHARS,
    NEGATION_QUERY_RE,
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
from clm_lib.schema import SCHEMA_VERSION, ensure_schema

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


# I1 phân luồng (2026-08-14, Anh): mỗi /query|/pre_search|/ask (interactive) chạm
# interactive_gate.json với until = now + cooldown. Distill (qnight/qsleep, process
# riêng) đọc gate qua qpause_requested() -> tự nhường CPU + slot Qwen :8088 trong
# lúc phục vụ. Chỉ ghi ở HTTP layer nên distill nội bộ không tự trigger. Fail-open.
_INTERACTIVE_GATE_HOME = Path(os.environ.get("CLAUDE_MEM_HOME")
                             or r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ")
_INTERACTIVE_GATE_PATH = _INTERACTIVE_GATE_HOME / "qsleep" / "ledger" / "interactive_gate.json"


def touch_interactive_gate(reason: str = "query") -> None:
    try:
        cooldown = clamp_int(os.environ.get("CLM_INTERACTIVE_COOLDOWN_SEC"), 45, 5, 600)
        payload = {"until": time.time() + cooldown, "reason": reason, "ts": utc_now()}
        tmp = _INTERACTIVE_GATE_PATH.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload), encoding="utf-8")
        os.replace(tmp, _INTERACTIVE_GATE_PATH)
    except Exception:
        pass  # fail-open: gate là tối ưu, không được làm hỏng request


def source_sha256() -> str:
    try:
        return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    except Exception:
        return ""


RUNTIME_SOURCE_SHA256 = source_sha256()


def clean_space(text: str) -> str:
    return re.sub(r"\s+", " ", str(text or "")).strip()


_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def quote_ident(name: str) -> str:
    """STT-24: validate + double-quote a SQL identifier (table/index/column).

    Guards the few f-string identifier interpolations against unsafe names even
    though current callers only pass code-controlled constants."""
    if not _IDENT_RE.match(str(name or "")):
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return '"' + str(name) + '"'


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
        return json.loads(settings_path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _gatekeeper_circuit_enter() -> tuple[bool, str]:
    global _GATEKEEPER_CIRCUIT_OPENED_UNTIL, _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT
    now = time.monotonic()
    with _GATEKEEPER_CIRCUIT_LOCK:
        if now < _GATEKEEPER_CIRCUIT_OPENED_UNTIL:
            return False, "gatekeeper_circuit_open"
        if _GATEKEEPER_CIRCUIT_FAILURES >= GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD:
            if not _GATEKEEPER_CIRCUIT_OPENED_UNTIL:
                return False, "gatekeeper_circuit_open"
            if _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT:
                return False, "gatekeeper_circuit_half_open"
            _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT = True
            return True, "half_open_probe"
        return True, "closed"


def _gatekeeper_circuit_succeed() -> None:
    global _GATEKEEPER_CIRCUIT_FAILURES, _GATEKEEPER_CIRCUIT_OPENED_UNTIL, _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT
    with _GATEKEEPER_CIRCUIT_LOCK:
        _GATEKEEPER_CIRCUIT_FAILURES = 0
        _GATEKEEPER_CIRCUIT_OPENED_UNTIL = 0.0
        _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT = False


def _gatekeeper_circuit_fail() -> None:
    global _GATEKEEPER_CIRCUIT_FAILURES, _GATEKEEPER_CIRCUIT_OPENED_UNTIL, _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT
    with _GATEKEEPER_CIRCUIT_LOCK:
        _GATEKEEPER_CIRCUIT_FAILURES += 1
        _GATEKEEPER_CIRCUIT_PROBE_IN_FLIGHT = False
        if _GATEKEEPER_CIRCUIT_FAILURES >= GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD:
            _GATEKEEPER_CIRCUIT_OPENED_UNTIL = time.monotonic() + GATEKEEPER_CIRCUIT_OPEN_SEC


def _gatekeeper_timeout_s() -> float:
    return max(0.1, _env_float("CLM_LIBRARIAN_GATEKEEPER_TIMEOUT_SEC", GATEKEEPER_TIMEOUT_SEC))


def _gatekeeper_breaker_threshold() -> int:
    try:
        return max(1, int(os.environ.get("CLM_LIBRARIAN_GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD", GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD)))
    except (TypeError, ValueError):
        return GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD


def openrouter_gatekeeper(gate_text: str, memory_query: str) -> dict[str, Any]:
    global GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD, GATEKEEPER_CIRCUIT_OPEN_SEC
    GATEKEEPER_CIRCUIT_FAILURE_THRESHOLD = _gatekeeper_breaker_threshold()
    GATEKEEPER_CIRCUIT_OPEN_SEC = max(0.1, _env_float("CLM_LIBRARIAN_GATEKEEPER_CIRCUIT_OPEN_SEC", 30.0))
    settings = load_settings()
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
        "max_tokens": 120,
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
    allowed, circuit_state = _gatekeeper_circuit_enter()
    if not allowed:
        return {"available": False, "mode": "fallback", "decision": "", "reason": circuit_state}
    try:
        with urlrequest.urlopen(req, timeout=_gatekeeper_timeout_s()) as response:
            data = json.loads(response.read().decode("utf-8", errors="replace"))
        content = data.get("choices", [{}])[0].get("message", {}).get("content")
        if not isinstance(content, str) or not content.strip():
            raise ValueError("openrouter_gatekeeper_empty_content")
        parsed = json.loads(content)
        decision = clean_space(parsed.get("decision", "")).casefold()
        if decision not in {"search", "no"}:
            decision = "search" if SEARCH_ACTION_RE.search(gate_text) else "no"
        query = clean_space(parsed.get("query") or memory_query)[:MAX_QUERY_CHARS]
        reason = clean_space(parsed.get("reason") or "llm_gatekeeper")
        _gatekeeper_circuit_succeed()
        return {
            "available": True,
            "mode": "openrouter",
            "model": model,
            "decision": decision,
            "query": query,
            "reason": reason[:240],
        }
    except (urlerror.URLError, TimeoutError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
        _gatekeeper_circuit_fail()
        log_event({"kind": "gatekeeper_error", "mode": "openrouter", "model": model, "circuit_state": circuit_state, "error": str(exc)[:500]})
        return {"available": False, "mode": "fallback", "decision": "", "reason": f"gatekeeper_error: {type(exc).__name__}"}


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


def log_event(event: dict[str, Any]) -> None:
    try:
        if event.get("kind") == "access":
            msg = event.get("message", "")
            if any(pr in msg for pr in LOG_POLLING_ROUTES):
                return
        rotate_log_if_needed()
        LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        event = {"ts": utc_now(), **event}
        with LOG_PATH.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(event, ensure_ascii=False) + "\n")
    except Exception as exc:
        record_log_event_failure(f"{type(exc).__name__}: {exc}")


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
    out: list[int] = []
    if values is None:
        return out
    items = values if isinstance(values, (list, tuple, set)) else [values]
    for v in items:
        try:
            out.append(int(v))
        except Exception:
            continue
    return out


def resolve_filter_targets(conn: sqlite3.Connection, body: dict[str, Any]) -> tuple[dict[str, list[int]], list[int], str]:
    """Resolve a selector (raw_turn_ids / chunk_ids / query text) into per-table
    soft-deletable ids. Only rows not already soft-deleted are returned."""
    raw_turn_ids: set[int] = set(_int_list(body.get("raw_turn_ids")))
    raw_turn_ids.update(_int_list(body.get("raw_turn_id")))
    explicit_chunk_ids: set[int] = set(_int_list(body.get("chunk_ids")))
    explicit_chunk_ids.update(_int_list(body.get("id")))
    query = clean_space(body.get("query") or body.get("q") or "")
    if query:
        like = f"%{query}%"
        for r in conn.execute(
            "SELECT id FROM raw_turns WHERE deleted_at IS NULL "
            "AND (user_prompt LIKE ? OR assistant_response LIKE ?)",
            (like, like),
        ):
            raw_turn_ids.add(int(r[0]))
        for r in conn.execute(
            "SELECT raw_turn_id FROM rag_chunks WHERE deleted_at IS NULL AND raw_turn_id IS NOT NULL "
            "AND (subject LIKE ? OR subtopic LIKE ? OR chunk_text LIKE ?)",
            (like, like, like),
        ):
            raw_turn_ids.add(int(r[0]))
        for r in conn.execute(
            "SELECT raw_turn_id FROM distilled_points WHERE deleted_at IS NULL AND raw_turn_id IS NOT NULL "
            "AND (subject LIKE ? OR subtopic LIKE ? OR point LIKE ? OR evidence_snippet LIKE ?)",
            (like, like, like, like),
        ):
            raw_turn_ids.add(int(r[0]))

    targets: dict[str, set[int]] = {t: set() for t in FILTER_TABLES}
    if raw_turn_ids:
        ids = list(raw_turn_ids)
        ph = ",".join("?" * len(ids))
        for r in conn.execute(f"SELECT id FROM raw_turns WHERE deleted_at IS NULL AND id IN ({ph})", ids):
            targets["raw_turns"].add(int(r[0]))
        for r in conn.execute(f"SELECT id FROM distilled_points WHERE deleted_at IS NULL AND raw_turn_id IN ({ph})", ids):
            targets["distilled_points"].add(int(r[0]))
        for r in conn.execute(f"SELECT id FROM rag_chunks WHERE deleted_at IS NULL AND raw_turn_id IN ({ph})", ids):
            targets["rag_chunks"].add(int(r[0]))
        for r in conn.execute(f"SELECT id FROM vector_chunks WHERE deleted_at IS NULL AND raw_turn_id IN ({ph})", ids):
            targets["vector_chunks"].add(int(r[0]))
    if explicit_chunk_ids:
        ids = list(explicit_chunk_ids)
        ph = ",".join("?" * len(ids))
        for r in conn.execute(f"SELECT id FROM rag_chunks WHERE deleted_at IS NULL AND id IN ({ph})", ids):
            targets["rag_chunks"].add(int(r[0]))
        for r in conn.execute(f"SELECT id FROM vector_chunks WHERE deleted_at IS NULL AND chunk_id IN ({ph})", ids):
            targets["vector_chunks"].add(int(r[0]))
    # cascade vector_chunks linked by chunk_id to any targeted rag_chunks
    if targets["rag_chunks"]:
        ids = list(targets["rag_chunks"])
        ph = ",".join("?" * len(ids))
        for r in conn.execute(f"SELECT id FROM vector_chunks WHERE deleted_at IS NULL AND chunk_id IN ({ph})", ids):
            targets["vector_chunks"].add(int(r[0]))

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
                    "snippet": clean_space(r["chunk_text"])[:300],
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
                    "snippet": (clean_space(r["user_prompt"])[:160] + " || " + clean_space(r["assistant_response"])[:160]),
                }
            )
    return samples


from clm_lib.sparse import sparse_query

from clm_lib.routes_read import (
    handle_health,
    handle_maintenance_diagnostics,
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
    handle_ops_log_translate,
    handle_qjobs_status,
    handle_qjobs_finals,
    handle_qjobs_finals_view,
    handle_zone_list,
    handle_ui_zones,
    handle_ui_watched,
)


from clm_lib.routes_write import (
    handle_qagent_status,
    handle_qagent_models,
    handle_qagent_save,
    handle_qagent_probe,
    handle_qagent_mode,
    handle_qnight_backend,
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
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": str(exc)[:200]}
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
            log_event({"kind": "rule_paths_override_error", "error": str(exc)[:300]})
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
    for term in (*forced, *raw_terms, *camel_terms):
        key = term.casefold()
        if key in seen_lower:
            continue
        seen_lower.add(key)
        ordered.append(term)
    terms = ordered[:16]
    if not terms:
        return []
    important_terms = important_query_terms(query)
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
    qwen_filter_where = ""
    vector_deleted_filter = "AND v.deleted_at IS NULL" if "deleted_at" in vector_cols else ""
    if "qwen_verify_status" in dp_cols:
        qwen_filter_where = "AND COALESCE(dp.qwen_verify_status, '') NOT IN ('rejected', 'quarantine')"
    rows = conn.execute(
        f"""
        SELECT r.id, r.raw_turn_id, r.writer, r.project, r.subject, r.subtopic,
               r.chunk_text, r.source_path, r.source_line_start,
               COALESCE(v.mood, 'neutral') AS mood,
               COALESCE(v.priority, 1) AS priority,
               {_bm25_rank_expr(weighted)} AS rank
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
        ORDER BY rank
        LIMIT ?
        """,
        (match_query, top_k),
    ).fetchall()
    hits = []
    for row in rows:
        score = lexical_score(important_terms, row)
        if score > 0:
            hit = row_to_hit(row, score, source="fts")
            if weighted:
                # P4 hunt BUG-1: only weighted mode adds bm25_rank so the
                # flag-off hit shape stays identical to the locked baseline.
                hit["bm25_rank"] = round(float(row["rank"]), 4)
            hits.append(hit)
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
    try:
        ensure_bin_path()
        import clm_librarian_vector as lv  # type: ignore

        qvec = lv.embed(query)
        scored: list[tuple[float, int, sqlite3.Row]] = []
        seen_chunks: set[int] = set()
        for table, model, namespace_rank in lv.vector_search_sources(conn):
            vector_cols = {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
            legacy_delete_filter = "AND v.deleted_at IS NULL" if "deleted_at" in vector_cols else ""
            rows = conn.execute(
                """
                SELECT v.vector_blob, v.mood, v.priority, r.id, r.raw_turn_id, r.writer, r.project,
                       r.subject, r.subtopic, r.chunk_text, r.source_path, r.source_line_start,
                       ? AS vector_namespace
                FROM {table} v
                JOIN rag_chunks r ON r.id = v.chunk_id
                JOIN distilled_points dp ON dp.id = r.point_id
                JOIN raw_turns rt ON rt.id = r.raw_turn_id
                WHERE v.model = ?
                  {legacy_delete_filter}
                  AND r.deleted_at IS NULL
                  AND dp.deleted_at IS NULL
                  AND rt.deleted_at IS NULL
                """.format(table=table, legacy_delete_filter=legacy_delete_filter),
                ("qwen_v2" if namespace_rank == 0 else "legacy", model),
            ).fetchall()
            for row in rows:
                chunk_id = int(row["id"])
                if chunk_id in seen_chunks:
                    continue
                seen_chunks.add(chunk_id)
                score = lv.dot(qvec, lv.blob_to_vec(row["vector_blob"]))
                if row["mood"] == "angry" and lv.detect_mood(query) == "angry":
                    score *= VECTOR_ANGRY_BOOST
                if score >= VECTOR_SCORE_MIN:
                    scored.append((score, namespace_rank, row))
        scored.sort(key=lambda item: item[0], reverse=True)
        return add_zone_metadata(conn, [row_to_hit(row, score, source="vector") for score, _rank, row in scored[:top_k]])
    except Exception as exc:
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
          AND rt.deleted_at IS NULL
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
        "subtopic": clean_space(row["subtopic"])[:180],
        "snippet": clean_space(row["chunk_text"])[:700],
        "source_ref": f"{row['source_path']}:{row['source_line_start']}",
        "mood": row["mood"],
        "priority": int(row["priority"] or 1),
    }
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
    return (match.group(1) if match else src[:180]).strip()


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
    ph = ",".join("?" * len(raw_ids))
    out: dict[int, str] = {}
    for row in conn.execute(
        "SELECT raw_turn_id, point FROM distilled_points "
        f"WHERE raw_turn_id IN ({ph}) AND verify_status=? {deleted_filter} "
        "ORDER BY id DESC",
        (*raw_ids, "semantic_verified"),
    ).fetchall():
        rid = int(row["raw_turn_id"])
        if rid not in out:
            out[rid] = clean_space(row["point"])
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


def negation_gate(query: str | None, hits: list[dict[str, Any]]) -> dict[str, Any]:
    if not isinstance(query, str):
        return {"flagged": False, "reason_code": "invalid_or_empty_query"}
    if not NEGATION_QUERY_RE.search(query):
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


def requested_zones(body: dict[str, Any]) -> list[str]:
    raw = body.get("zone") or body.get("zones")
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
    tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    return "zone_index" in tables



def add_zone_metadata(conn: sqlite3.Connection, hits: list[dict[str, Any]]) -> list[dict[str, Any]]:
    raw_ids = sorted({int(hit.get("raw_turn_id") or 0) for hit in hits if hit.get("raw_turn_id")})
    if not raw_ids:
        return hits
    ph = ",".join("?" * len(raw_ids))
    metadata: dict[int, tuple[str | None, str | None]] = {}
    if _zone_index_available(conn):
        for row in conn.execute(
            f"SELECT raw_turn_id, zone, subzone FROM zone_index WHERE raw_turn_id IN ({ph})",
            raw_ids,
        ).fetchall():
            raw_turn_id = int(row[0])
            if raw_turn_id not in metadata:
                metadata[raw_turn_id] = (row[1], row[2])
    cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(raw_turns)").fetchall()}
    if "zone" in cols:
        missing = [raw_id for raw_id in raw_ids if raw_id not in metadata or not metadata[raw_id][0]]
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
    conn.execute("DELETE FROM zone_index WHERE raw_turn_id=?", (int(raw_turn_id),))
    conn.execute(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?)",
        (int(raw_turn_id), zone, subzone, ingested_at),
    )


def filter_hits_by_zone(
    conn: sqlite3.Connection,
    hits: list[dict[str, Any]],
    zones: list[str],
    subzones: list[str] | None = None,
) -> list[dict[str, Any]]:
    subzones = subzones or []
    if not (zones or subzones) or not hits:
        return hits
    raw_ids = sorted({int(hit.get("raw_turn_id") or 0) for hit in hits if hit.get("raw_turn_id")})
    if not raw_ids:
        return []
    raw_ph = ",".join("?" * len(raw_ids))
    if _zone_index_available(conn):
        params: list[Any] = list(raw_ids)
        where = f"raw_turn_id IN ({raw_ph})"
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
        return [hit for hit in hits if int(hit.get("raw_turn_id") or 0) in allowed]

    if subzones:
        return []
    cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(raw_turns)").fetchall()}
    if "zone" not in cols:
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
            f"User prompt: {clean_space(row['user_prompt'])[:260]} "
            f"Assistant response: {clean_space(row['assistant_response'])[:900]}"
        )
        hits.append(
            {
                "id": int(row["id"]),
                "raw_turn_id": int(row["id"]),
                "score": 1.0,
                "source": "raw_latest_responses",
                "writer": row["writer"],
                "project": row["project"],
                "subject": "latest-assistant-response",
                "subtopic": f"turn {row['turn_index']} at {row['assistant_timestamp'] or row['user_timestamp']}",
                "snippet": snippet,
                "source_ref": f"{row['source_path']}:{row['source_line_start']}",
                "mood": "neutral",
                "priority": 20,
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
    prompt = clean_space(body.get("prompt") or body.get("prompt_or_intent") or body.get("q") or body.get("query") or "")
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
    max_bytes = int(max_file_mb * 1024 * 1024)
    max_total_bytes = int(max_total_mb * 1024 * 1024)
    accepted: list[Path] = []
    skipped: list[dict[str, Any]] = []
    total_bytes = 0
    if not root.is_dir():
        skipped.append({"path": str(root), "error": "not a directory", "error_name": "NotADirectory"})
        return accepted, skipped
    walker = os.walk(root) if recursive else [(str(root), [], os.listdir(str(root)))]
    for dirpath, dirnames, filenames in walker:
        dirnames[:] = [d for d in dirnames if d not in _SKIP_DIRS and not d.startswith(".")]
        for fname in filenames:
            fpath = Path(dirpath) / fname
            if fpath.is_symlink():
                skipped.append({"path": str(fpath), "error": "symlink skipped", "error_name": "SymlinkSkipped"})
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
                continue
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
    if len(text) <= max_chars:
        lines = text.count("\n") + 1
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
        line_end = current_line + chunk_lines
        chunks.append({"content": chunk_text, "line_start": line_start, "line_end": line_end})
        current_line = line_end + 1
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
    data = file_path.read_bytes()
    if b"\x00" in data:
        return _structured_ingest_error("binary/null-byte file rejected", "BinaryFileRejected", path=str(file_path))
    try:
        content = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return _structured_ingest_error("file is not valid utf-8 text", "DecodeError", path=str(file_path))
    return {"ok": True, "content": content, "size": size, "source_path": str(file_path)}



def candidate_queue_preview_help_contract() -> dict[str, Any]:
    return {
        "required": ["adjudication"],
        "read_only": True,
        "candidate_only": True,
        "returns": ["ok", "result", "version", "cluster_id", "items", "count", "candidate_only", "apply_status", "read_only", "elapsed_ms"],
    }




_UI_ASSET_ROOT = Path(__file__).resolve().parent / "toolq_ui"


_BROWSE_HTML = '''<!doctype html>
<html lang="vi">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>ToolQ Memory</title>
<!-- Offline-safe system fonts; external font loads are intentionally omitted. -->
<link rel="stylesheet" href="/assets/toolq-ui/tokens.css">
<link rel="stylesheet" href="/assets/toolq-ui/workbench.css">
<script src="/assets/toolq-ui/workbench.js" defer></script>
</head>
<body data-workspace="memory">
<a class="skip-link" href="#workspace-main">Đi tới khu vực làm việc</a>
<header class="app-topbar">
<a class="brand" href="/" aria-label="ToolQ - Không gian trí nhớ">
<span class="brand__mark" aria-hidden="true">Q</span>
<span class="brand__copy"><h1>ToolQ</h1><span class="brand__subtitle">Không gian trí nhớ</span></span>
</a>
<div class="counts" id="counts" role="status" aria-live="polite"><div class="skeleton"></div></div>
<div class="topbar-actions">
<span class="badge badge-warn" id="modebadge">Chế độ: ?</span>
<span class="run-dot" id="runDot" title="" role="status" aria-live="polite"><span class="pulse" aria-hidden="true"></span><span id="runDotLabel">đang chạy</span></span>
<details class="system-menu" id="systemMenu">
<summary class="system-trigger"><span class="health-indicator" id="systemHealthIndicator" data-state="unknown" aria-hidden="true"></span><span class="system-trigger__label" id="systemSummaryState">Đang kiểm tra hệ thống</span><span class="visually-hidden">Mở trạng thái hệ thống</span></summary>
<div class="system-popover">
<p class="system-popover__title">Trạng thái dịch vụ</p>
<div class="server-status" role="status" aria-live="polite">
<span class="srv unknown" id="srv-8088"><span class="srv-name">Qwen 8088</span><span class="srv-dot" aria-hidden="true">â—</span></span>
<span class="srv unknown" id="srv-8089"><span class="srv-name">BGE-M3 8089</span><span class="srv-dot" aria-hidden="true">â—</span></span>
<span class="srv unknown" id="srv-8082"><span class="srv-name">Q API 8082</span><span class="srv-dot" aria-hidden="true">â—</span></span>
<span class="srv unknown" id="srv-8090"><span class="srv-name">Gen API/CLI 8090</span><span class="srv-dot" aria-hidden="true">â—</span></span>
<span class="srv unknown" id="srv-8093"><span class="srv-name">Reranker 8093</span><span class="srv-dot" aria-hidden="true">*</span></span>
<span class="srv-progress" id="srv-distill"><span class="srv-name">Distill kho</span><span class="srv-meter" aria-hidden="true"><span class="srv-meter__fill" id="srvDistillFill"></span></span><b class="srv-pct" id="srvDistillPct">—</b></span>
<span class="last-update" id="srv-update" aria-hidden="true">Chưa cập nhật</span>
</div>
</div>
</details>
<button class="btn" id="globalRefresh" onclick="loadBrowse();loadMode()">Làm mới</button>
</div>
</header>
<nav class="workspace-nav" aria-label="Khu vực làm việc">
<p class="workspace-nav__label">Không gian</p>
<button type="button" class="workspace-nav__item" data-workspace-target="memory" aria-current="page"><span>Bộ nhớ</span><span class="workspace-nav__meta">Alt 1</span></button>
<button type="button" class="workspace-nav__item" data-workspace-target="explore"><span>Khám phá</span><span class="workspace-nav__meta">Alt 2</span></button>
<button type="button" class="workspace-nav__item" data-workspace-target="ingest"><span>Nhập liệu</span><span class="workspace-nav__meta">Alt 3</span></button>
<button type="button" class="workspace-nav__item" data-workspace-target="operations"><span>Vận hành</span><span class="workspace-nav__meta">Alt 4</span></button>
<p class="workspace-nav__note">Dùng Alt + 1 đến 4 để chuyển nhanh giữa các khu vực.</p>
</nav>
<div class="panel-bar" id="panelBar" hidden aria-hidden="true"><button type="button" id="btnToggleSide">Ẩn cột</button><button type="button" id="btnCollapseAll">Thu gọn</button><button type="button" id="btnExpandAll">Mở rộng</button><button type="button" id="btnResetPanels">Đặt lại</button></div>
<main class="layout" id="layoutRoot" tabindex="-1">
<section class="workspace-intro" id="workspace-main" tabindex="-1" aria-labelledby="workspaceTitle"><h2 id="workspaceTitle">Bộ nhớ</h2><p id="workspaceDescription">Hỏi, tìm và rà soát tri thức đã lưu.</p></section>
<div class="main-col">
<section class="card" data-panel="ask" id="panel-ask"><h2>H&#7887;i &#273;&#225;p &mdash; Th&#7911; th&#432;</h2>
<div class="status-grid"><div class="status-item"><span>Truy xu&#7845;t</span><b>Th&#7911; th&#432; / pre_search</b></div><div class="status-item"><span>Model tr&#7843; l&#7901;i</span><b id="askRouteSummary">&#272;ang t&#7843;i c&#7845;u h&#236;nh...</b></div></div>
<div class="form-row"><textarea id="askQ" placeholder="V&#237; d&#7909;: Council routing ho&#7841;t &#273;&#7897;ng th&#7871; n&#224;o?"></textarea></div>
<div class="form-row">
<select id="askZone"><option value="">T&#7845;t c&#7843; v&#249;ng</option></select>
<input id="askK" type="number" value="6" min="1" max="10" title="S&#7889; ngu&#7891;n ng&#7919; c&#7843;nh">
<select id="askTarget" title="Ch&#7885;n model slot &#273;&#7897;c l&#7853;p cho ph&#7847;n tr&#7843; l&#7901;i" onchange="loadAskRoute()">
<option value="qnight" selected>Model QNight</option>
<option value="qsleep">Model QSleep</option>
</select>
<select id="askBackend" title="Auto d&#249;ng &#273;&#250;ng backend &#273;&#227; c&#7845;u h&#236;nh trong slot" onchange="loadAskRoute()">
<option value="auto" selected>Auto (theo slot)</option>
<option value="api">API</option>
<option value="cli">CommandCode</option>
<option value="local">Local Qwen</option>
</select>
<button class="btn btn-primary" onclick="doAsk()" id="askBtn">Ask</button>
</div>
<div id="askOut">
<div id="askAnswer"></div>
<div id="askSources"></div>
</div>
<div id="askStatus" class="muted"></div>
</section>
<section class="card" data-panel="recall" id="panel-recall"><h2>Recall / inspect</h2>
<div class="form-row"><input id="q" placeholder="Từ khoá"><select id="fZone"><option value="">Tất cả vùng</option></select><input id="fSubzone" placeholder="Vùng con"></div>
<div class="btn-group"><button class="btn" onclick="doPre()">pre_search</button><button class="btn btn-primary" onclick="doQ()">query</button><button class="btn" onclick="doCluster()">cluster</button></div>
<div id="outFmt"></div>
<details><summary class="muted">Dữ liệu JSON</summary><pre id="out"></pre></details></section>
<section class="card" data-panel="graph3d" id="panel-graph3d"><h2>Data Graph 3D (interactive)</h2>
<div class="form-row">
<input id="g3q" placeholder="Từ khoá, có thể để trống">
<select id="g3zone"><option value="">all zones</option></select>
<input id="g3limit" type="number" value="60" min="5" max="3000" title="Giới hạn lượt nguồn">
</div>
<div class="btn-group">
<button class="btn btn-primary" onclick="g3Render()">Render 3D</button>
<button class="btn" onclick="g3Render(true)">2D (zoom to read)</button>
<label><input type="checkbox" id="g3cluster" checked> Nhóm theo vùng</label>
<label><input type="checkbox" id="g3live" onchange="g3Live()"> Cập nhật mỗi 5 giây</label>
<button class="btn" onclick="g3Clear()">Xoá biểu đồ</button>
</div>
<div class="graph-legend"><span><span class="dot dot--source"></span>Lượt nguồn</span><span><span class="dot dot--memory"></span>Tri thức chắt lọc</span><span><span class="dot dot--rag"></span>Mảnh RAG</span></div>
<div id="g3wrap" role="region" aria-label="Khung biểu đồ quan hệ dữ liệu">
<p id="g3instructions" class="graph-instructions">Bàn phím: dùng phím mũi tên để duyệt nút, Home/End đến đầu/cuối, Enter hoặc Space để đưa nút vào tâm.</p>
<div id="g3d" role="application" tabindex="0" aria-roledescription="biểu đồ quan hệ" aria-label="Bản đồ quan hệ dữ liệu tương tác" aria-describedby="g3instructions g3stats g3detail" aria-keyshortcuts="ArrowLeft ArrowRight ArrowUp ArrowDown Home End Enter Space"></div>
</div>
<div id="g3detail" role="status" aria-live="polite"></div>
<div id="g3stats" class="graph-stats"></div>
</section>
<section class="card" data-panel="dist" id="panel-dist"><h2>Recent distilled_points <select id="distZone" onchange="loadBrowse()"><option value="">Tất cả vùng</option></select></h2>
<div id="dist"><div class="skeleton"></div><div class="skeleton"></div><div class="skeleton"></div></div></section>
<section class="card" data-panel="raws" id="panel-raws"><h2>Recent raw_turns</h2>
<div id="raws"><div class="skeleton"></div><div class="skeleton"></div></div></section>
<section class="card" data-panel="filter" id="panel-filter"><h2>Filter delete / hard purge</h2>
<div class="form-row"><input id="fpQuery" placeholder="Điều kiện tìm"><input id="fpRaw" placeholder="Raw IDs"><input id="fpChunk" placeholder="Chunk IDs"></div>
<div class="form-row"><input id="fpEvent" placeholder="Event ID"></div>
<div class="btn-group"><button class="btn" onclick="filterPreview()">preview</button><button class="btn btn-warn" onclick="filterDelete()">soft delete</button><button class="btn" onclick="filterUndo()">undo</button><button class="btn btn-danger" onclick="filterPurgeEvent()">purge event</button><button class="btn btn-danger" onclick="filterPurgeAll()">purge ALL</button></div>
<pre id="fpOut"></pre></section>
<section class="card" data-panel="activity" id="panel-activity"><h2>Model activity (live 2.5s)</h2>
<div class="metric-grid" id="actGrid"></div>
<div id="actstatus" class="muted actline">loading...</div>
<details class="actlog-wrap" open><summary class="muted">Nhật ký hoạt động (theo phase)</summary><div id="actlog" class="livelog"></div></details></section>
</div>
<div class="col-resizer" id="colResizer" title="Drag to resize right column width"></div>
<div class="side-col">
<section class="card" data-panel="gpu" id="panel-gpu"><h2>Low mode + BGE-M3 control</h2>
<div class="status-item"><span>GPU policy</span><b>LOW only · Mid/Full locked</b></div>
<div class="btn-group"><button class="btn btn-safe" onclick="setMode('low')">Ensure Low</button><button class="btn btn-safe" onclick="ops('qsleep')">QSleep</button><button class="btn" onclick="runBM25()">Run BM25</button><button class="btn btn-danger" onclick="qpause()">QPause</button><button class="btn btn-safe" onclick="ops('qwake')">QWake</button></div>
<div id="modeout" class="muted"></div></section>
<section class="card" data-panel="cloudprovider" id="panel-cloudprovider"><h2>Nhà cung cấp Cloud (LTNAI)</h2>
<div id="qaSummary" class="status-grid"><div class="status-item muted">Chưa tải trạng thái.</div></div>
<div class="btn-group"><button class="btn" onclick="qaLoad()">Trạng thái</button><button class="btn" onclick="qaModels()">Lấy danh sách model</button><button class="btn" onclick="qaProbe()">Probe</button></div>
<div class="form-row"><label for="qaBase">Base URL</label><input id="qaBase" placeholder="https://host/v1" autocomplete="off"></div>
<div class="form-row"><label for="qaKey">API key (write-only — bỏ trống = giữ key cũ)</label><input id="qaKey" type="password" placeholder="sk-..." autocomplete="new-password"></div>
<div class="form-row"><label for="qaModel">Model</label><select id="qaModel"></select></div>
<div class="btn-group"><button class="btn btn-primary" onclick="qaSave()">Lưu (probe hết mới lưu)</button><button class="btn btn-safe" onclick="qaMode('cloud')">Bật Cloud (:8088)</button><button class="btn btn-danger" onclick="qaMode('local')">Về Local</button></div>
<pre id="qaOut"></pre></section>
<section class="card" data-panel="diagnostics" id="panel-diagnostics"><h2>Maintenance diagnostics</h2>
<div class="btn-group"><button class="btn btn-primary" onclick="loadDiagnostics()">Run read-only checks</button><button class="btn" onclick="loadAcceptedReview()">Accepted review</button></div>
<div id="diagSummary" class="status-grid"><div class="status-item muted">Chưa chạy kiểm tra.</div></div>
<pre id="diagOut"></pre></section>
<section class="card" data-panel="qnight" id="panel-qnight"><h2>Q-night jobs</h2>
<div class="subgroup qnight-config"><h3 class="subgroup__title">QNIGHT · P1–P5</h3>
<div class="btn-group qnight-backend-switch" role="group" aria-label="Chọn backend QNight"><button class="btn" type="button" onclick="pipeBackend('qnight','local')" id="qnightBeLocal">Local (Qwen)</button><button class="btn" type="button" onclick="pipeBackend('qnight','api')" id="qnightBeApi">API</button><button class="btn" type="button" onclick="pipeBackend('qnight','cli')" id="qnightBeCli">CommandCode</button><button class="btn btn-secondary" type="button" onclick="pipeBackendLoad('qnight')">Làm mới</button></div>
<div class="qnight-fields"><label class="field" for="qnightModelId"><span class="field__label">Model ID QNight</span><input id="qnightModelId" placeholder="provider/model-id" autocomplete="off"><span class="field__feedback">P1–P5 dùng model này.</span></label><label class="field" id="qnightApiKeyRow" for="qnightApiKey"><span class="field__label">API key</span><input id="qnightApiKey" type="password" placeholder="sk-..." autocomplete="new-password"><span class="field__feedback">Chỉ dùng cho API; bỏ trống giữ key cũ.</span></label></div>
<div id="qnightBeStat" class="status-grid qnight-status"><div class="status-item muted">Chưa tải QNight.</div></div></div>
<div class="subgroup qnight-config"><h3 class="subgroup__title">QSLEEP · phase cuối trong QNight</h3>
<div class="btn-group qnight-backend-switch" role="group" aria-label="Chọn backend QSleep"><button class="btn" type="button" onclick="pipeBackend('qsleep','local')" id="qsleepBeLocal">Local (Qwen)</button><button class="btn" type="button" onclick="pipeBackend('qsleep','api')" id="qsleepBeApi">API</button><button class="btn" type="button" onclick="pipeBackend('qsleep','cli')" id="qsleepBeCli">CommandCode</button><button class="btn btn-secondary" type="button" onclick="pipeBackendLoad('qsleep')">Làm mới</button></div>
<div class="qnight-fields"><label class="field" for="qsleepModelId"><span class="field__label">Model ID QSleep</span><input id="qsleepModelId" placeholder="provider/model-id" autocomplete="off"><span class="field__feedback">QRemer/QDreamer dùng riêng model này.</span></label><label class="field" id="qsleepApiKeyRow" for="qsleepApiKey"><span class="field__label">API key</span><input id="qsleepApiKey" type="password" placeholder="sk-..." autocomplete="new-password"><span class="field__feedback">Chỉ dùng cho API; bỏ trống giữ key cũ.</span></label></div>
<div id="qsleepBeStat" class="status-grid qnight-status"><div class="status-item muted">Chưa tải QSleep.</div></div></div>
<div class="subgroup"><h3 class="subgroup__title">Tác vụ theo pha</h3>
<div class="btn-group"><button class="btn" onclick="qrun('metadata')">P1 Metadata</button><button class="btn" onclick="qrun('dedup')">P2 Khử trùng</button><button class="btn" onclick="qrun('rerank')">P3 Xếp hạng</button><button class="btn" onclick="qrun('purge')">P4 Dọn dữ liệu</button><button class="btn btn-primary" onclick="qrunNight()">Chạy QNight</button></div></div>
<div class="subgroup"><h3 class="subgroup__title">Điều khiển</h3>
<div class="btn-group"><button class="btn btn-danger" onclick="qpause2()">Tạm dừng</button><button class="btn btn-safe" onclick="qresume2()">Tiếp tục</button><button class="btn" onclick="loadQjobs()">Làm mới</button></div></div>
<div class="subgroup"><h3 class="subgroup__title">Trạng thái tác vụ</h3>
<div id="qjstat" class="status-grid"></div></div>
<!-- Legacy duplicate graph removed; the Explore workspace owns both 2D and 3D views. -->
</section>
<section class="card" data-panel="addmem" id="panel-addmem"><h2>Add memory (manual)</h2>
<div class="form-row"><input id="msub" placeholder="Chủ đề"></div>
<div class="form-row"><textarea id="mbody" placeholder="Nội dung ghi nhớ"></textarea></div>
<div class="btn-group"><button class="btn btn-primary" onclick="addMem()">Add memory</button></div>
<div id="maddr" class="muted"></div></section>
<section class="card" data-panel="ingest" id="panel-ingest"><h2>Ingest path</h2>
<div class="form-row"><select id="igType" onchange="igToggle()"><option value="manual_text">Nhập văn bản</option><option value="file">Tệp</option><option value="folder">Thư mục</option></select><select id="igZone" required><option value="">Select zone...</option></select><input id="igSubzone" placeholder="Vùng con"></div>
<div id="igFileWrap"><div class="form-row"><input id="igPath" placeholder="Đường dẫn"><input id="igMaxMb" type="number" value="50" title="Giới hạn MB"></div></div>
<div class="form-row"><textarea id="igContent" placeholder="Dán nội dung cần nhập"></textarea></div>
<div class="btn-group"><button class="btn btn-primary" onclick="doIngest()">Ingest</button></div>
<div id="igResult" class="muted"></div></section>
<section class="card" data-panel="igstatus" id="panel-igstatus"><h2>Ingest status</h2>
<div class="form-row"><input id="igJob" placeholder="Job ID"><button class="btn" onclick="checkIngestStatus()">Kiểm tra</button></div>
<pre id="igStatusOut"></pre></section>
<section class="card" data-panel="zones" id="panel-zones"><h2>Zones (manage)</h2>
<table id="zoneTable"><thead><tr><th>Zone</th><th>Description</th><th>Subzones</th><th>Auto</th><th>Rank</th><th>Actions</th></tr></thead><tbody></tbody></table>
<div id="zoneResult" class="muted"></div></section>
<section class="card" data-panel="createzone" id="panel-createzone"><h2>Create zone + Watch folder</h2>
<div class="form-row"><input id="zName" placeholder="Z4"><input id="zDesc" placeholder="Mục đích của vùng"></div>
<div class="form-row"><input id="zSub" placeholder="docs, notes, code"><input id="zRank" type="number" value="9" min="1" max="99"><label><input id="zAuto" type="checkbox" checked> Tự động cập nhật</label></div>
<div class="btn-group"><button class="btn btn-primary" onclick="createZone()">Create Zone</button></div>
<div id="createResult" class="muted"></div>
<hr>
<div class="form-row"><select id="wZone"></select></div>
<div class="form-row"><input id="wPath" placeholder="Đường dẫn thư mục"></div>
<div class="form-row"><input id="wSub" placeholder="Ví dụ: archive"><label><input id="wRec" type="checkbox" checked> Bao gồm thư mục con</label><input id="wTtl" type="number" placeholder="TTL giờ"></div>
<div class="btn-group"><button class="btn" onclick="watchFolder()">Attach Watcher</button></div>
<div id="watchResult" class="muted"></div></section>
<section class="card" data-panel="watched" id="panel-watched"><h2>Watched folders</h2>
<table id="watchTable"><thead><tr><th>Zone</th><th>Subzone</th><th>Path</th><th>Rec</th><th>TTL</th></tr></thead><tbody></tbody></table></section>
</div>
</main>
<!-- Legacy Mermaid dependency removed; graph libraries load only when requested. -->
<script>
const USE_SNIPPET_CLEAN=true;
/* Visualization tokens are resolved lazily by the shared 2D/3D graph. */

async function requestJson(path,options){
 try{
  const response=await fetch(path,options||{});
  const text=await response.text();
  let data;
  try{data=JSON.parse(text);}
  catch(e){return {ok:false,http_status:response.status,error:'non-json HTTP '+response.status+': '+text.slice(0,200),error_name:'NON_JSON_RESPONSE'};}
  if(!data||typeof data!=='object')data={ok:false,error:'invalid JSON response',error_name:'INVALID_RESPONSE'};
  if(!response.ok||data.ok!==true){
   data.ok=false;
   data.http_status=response.status;
   if(!data.error)data.error=data.reason||data.error_name||(response.ok?'application error (ok:false)':('HTTP '+response.status));
  }
  return data;
 }catch(e){
  return {ok:false,http_status:0,error:'network error: '+String((e&&e.message)||e),error_name:(e&&e.name)||'NETWORK_ERROR'};
 }
}
async function post(path,body){return requestJson(path,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body||{})});}
async function getJson(path){return requestJson(path,{method:'GET',cache:'no-cache'});}
function errorText(d,fallback){const e=d&&(d.error||d.reason||d.error_name);if(e&&typeof e==='object')return String(e.message||e.code||d.error_name||fallback||'unknown error');return String(e||fallback||'unknown error')}
function esc(x){return (x==null?"":String(x)).replace(/[&<>"'\\/]/g,function(c){if(c==="&")return "&amp;";if(c==="<")return "&lt;";if(c===">")return "&gt;";if(c==='"')return "&quot;";if(c==="'")return "&#39;";if(c==="/")return "&#47;";return c})}
function tbl(rows,cols){if(!rows||!rows.length)return '<span class="muted">Chưa có dữ liệu</span>';const MAX={point:90,up:70,ar:70,air:70,subject:36,session_id:28,status:18,evidence:90,context:80,snippet:90,path:48,description:40,writer:14,zone:8,confidence:6,rag_indexed:4,id:8,turn_index:5};let h='<table><thead><tr>'+cols.map(function(c){return '<th scope="col">'+c+'</th>'}).join('')+'</tr></thead><tbody>';for(const r of rows){h+='<tr>'+cols.map(function(c){let raw=String(r[c]==null?'':r[c]);var bs=String.fromCharCode(92);raw=raw.split(String.fromCharCode(10)).join(' ').split(String.fromCharCode(13)).join(' ').split(String.fromCharCode(9)).join(' ');raw=raw.split(bs+'n').join(' ').split(bs+'r').join(' ').split(bs+'t').join(' ');while(raw.indexOf('  ')>=0)raw=raw.split('  ').join(' ');raw=raw.trim();const full=esc(raw);const lim=MAX[c]||48;const shown=raw.length>lim?esc(raw.slice(0,lim))+'…':full;return '<td title="'+full+'">'+shown+'</td>'}).join('')+'</tr>'}return h+'</tbody></table>'}
function recallOut(d){if(!USE_SNIPPET_CLEAN||!d||!Array.isArray(d.hits)||!d.hits.some(h=>h&&h.snippet_clean))return JSON.stringify(d,null,2);const c=JSON.parse(JSON.stringify(d));c.hits=c.hits.map(function(h){if(!h.snippet_clean)return h;h.point=h.snippet_clean.point;h.evidence=h.snippet_clean.evidence;h.context=h.snippet_clean.context;h.snippet=h.snippet_clean.evidence;return h});return JSON.stringify(c,null,2)}
/* 2026-07-11: human-readable recall rendering (Anh: ket qua tra ra chua human read) */
function chip(k,v){return '<span class="badge hit-chip">'+esc(k)+': '+esc(v)+'</span>'}
function cleanText(s){s=String(s==null?'':s);s=s.replace(/<\\/?(?:observed_from_primary_session|what_happened|occurred_at|working_directory|parameters|fact|tool_call|tool_result)[^>]*>/gi,' ');s=s.replace(/\\s+/g,' ').trim();return s}
function pickHitBody(h){const sc=h.snippet_clean||{};const cands=[h.primary_text,sc.point,h.point,sc.evidence,h.evidence,h.snippet,sc.context];for(let i=0;i<cands.length;i++){const t=cleanText(cands[i]||'');if(t&&t.length>8)return t}return cleanText(h.subject||'')||'(no text)'}
function renderHit(h,i){const sc=h.snippet_clean||{};const title=cleanText(h.subject||sc.context||h.project||h.source_friendly||'result')||'result';const body=pickHitBody(h);const friendly=h.source_friendly||'';const context=cleanText(sc.context||h.context||'');let meta='';
 if(h.zone)meta+=chip('zone',h.zone);if(h.subzone)meta+=chip('sub',h.subzone);
 if(h.score!=null)meta+=chip('score',typeof h.score==='number'?h.score.toFixed(3):h.score);
 if(h.rerank_score!=null)meta+=chip('rerank',typeof h.rerank_score==='number'?h.rerank_score.toFixed(3):h.rerank_score);
 if(h.source)meta+=chip('src',h.source);if(friendly)meta+=chip('from',friendly);
 if(h.writer)meta+=chip('writer',h.writer);if(h.raw_turn_id!=null)meta+=chip('raw',h.raw_turn_id);
 if(h.chunk_id!=null)meta+=chip('chunk',h.chunk_id);if(h.point_id!=null)meta+=chip('point',h.point_id);
 const extra=(context&&context!==title&&context!==body)?'<div class="muted hit-context">'+esc(String(context).slice(0,240))+'</div>':'';
 return '<div class="hit-card">'
  +'<div class="hit-title"><span class="n">#'+(i+1)+'</span> <span>'+esc(String(title).slice(0,160))+'</span>'
  +(friendly?' <span class="hit-src" title="'+esc(friendly)+'">'+esc(String(friendly).slice(0,80))+'</span>':'')
  +'</div>'
  +'<div class="hit-body">'+esc(String(body).slice(0,700))+'</div>'
  +extra
  +(meta?'<div class="hit-meta">'+meta+'</div>':'')+'</div>'}
function renderGraphHits(gh){if(!gh||!gh.length)return '';const rows=gh.map(function(g){return {name:g.name||g.qualified_name||'',kind:g.kind||'',file:(g.file_path||'')+(g.start_line?':'+g.start_line:''),term:g.term||''}});return '<div class="result-group"><b>Kết quả code graph ('+gh.length+')</b>'+tbl(rows,['name','kind','file','term'])+'</div>'}
function showRecall(d,label){const box=document.getElementById('outFmt');document.getElementById('out').textContent=recallOut(d);
 if(!d||d.ok===false){box.innerHTML='<span class="qw">FAIL: '+esc((d&&(d.error||d.reason))||'unknown')+'</span>';return}
 const hits=d.hits||[];let head='<b>'+esc(label||'result')+'</b>: '+hits.length+' hits';
 if(d.elapsed_ms!=null)head+=' · '+d.elapsed_ms+'ms';
 if(d.graph_status)head+=' · graph: <span class="badge">'+esc(d.graph_status)+'</span>'+(d.graph_degraded_reason?' <span class="muted">('+esc(d.graph_degraded_reason)+')</span>':'');
 let html='<div>'+head+'</div>';
 if(!hits.length)html+='<div class="muted result-group">Không tìm thấy kết quả. Hãy đổi từ khoá hoặc bỏ bộ lọc vùng.</div>';
 html+=hits.map(renderHit).join('');html+=renderGraphHits(d.graph_hits);box.innerHTML=html}
function _tile(label,o){o=o||{};const st=o.state||'idle';
 let h='<div class="metric-tile'+(o.hero?' metric-tile--hero':'')+'" data-state="'+st+'"'+(o.title?(' title="'+esc(o.title)+'"'):'')+'>';
 h+='<div class="metric-tile__head"><span class="metric-tile__label">'+esc(label)+'</span>';
 if(o.chip)h+='<span class="chip chip--'+(o.chipTone||'idle')+'">'+esc(o.chip)+'</span>';
 h+='</div>';
 if(o.value!=null)h+='<div class="metric-tile__value">'+o.value+'</div>';
        if(o.pct!=null){const p=Math.max(0,Math.min(100,o.pct));h+='<div class="meter'+(st==='run'?' meter--live':'')+'"><span class="meter__fill" style="--pct:'+p+'%"></span></div>';}
 if(o.sub)h+='<div class="metric-tile__sub">'+o.sub+'</div>';
 return h+'</div>';}
function _distillHero(dist){
 const scope=window._distillScope||'';
 if(!dist)return _tile('Distill toàn kho',{hero:true,chip:'n/a',sub:'<span class="muted">chưa đo được</span>'});
 const zones=dist.by_zone?Object.keys(dist.by_zone).sort():[];
 let cur={pct:dist.pct,distilled:dist.distilled,total:dist.total_raw},label='Distill toàn kho';
 if(scope&&dist.by_zone&&dist.by_zone[scope]){const z=dist.by_zone[scope];cur={pct:z.pct,distilled:z.distilled,total:z.total};label='Distill · '+scope;}
 let opts='<option value=""'+(scope===''?' selected':'')+'>Toàn bộ</option>';
 opts+=zones.map(function(z){return '<option value="'+esc(z)+'"'+(scope===z?' selected':'')+'>'+esc(z)+' ('+dist.by_zone[z].pct+'%)</option>'}).join('');
 const selHtml='<select class="tile-select" onchange="setDistillScope(this.value)" aria-label="Phạm vi distill">'+opts+'</select>';
 return _tile(label,{hero:true,state:'ok',pct:cur.pct,value:'<span class="hero-row"><b class="metric-big">'+esc(cur.pct)+'%</b>'+selHtml+'</span>',sub:esc(cur.distilled+' / '+cur.total+' lượt nguồn đã chắt lọc')});
}
function setDistillScope(v){window._distillScope=v;loadProgress();}
function _setHtml(el,html){if(el&&el.__h!==html){el.__h=html;el.innerHTML=html;}}
function _setTxt(el,txt){if(el&&el.__t!==txt){el.__t=txt;el.textContent=txt;}}
async function loadProgress(){
 const d=await post('/ops_progress',{});
 const status=document.getElementById('actstatus');
 const grid=document.getElementById('actGrid');
 const runDot=document.getElementById('runDot');
 if(!d.ok){
  status.textContent='STALE - progress error: '+(d.error||'unknown');
  status.className='qw';
  if(grid)grid.innerHTML='';
  runDot.style.display='none';
  document.getElementById('actlog').textContent='status unavailable; last values are stale';
  return;
 }
 status.className='muted actline';
 const tiles=[];
 const dist=d.distill||null;
 tiles.push(_distillHero(dist));
 const hb=d.qgen||{};
 const hbUp=!!hb.gateway_alive;
 tiles.push(_tile('Heartbeat API/CLI',{state:hbUp?'run':'down',chip:hbUp?'ALIVE':'OFF',chipTone:hbUp?'ok':'down',
  value:'<span class="hb"><span class="hb-dot'+(hbUp?' hb-dot--on':'')+'" aria-hidden="true"></span>'+esc((hb.backend||'local').toUpperCase())+(hb.gateway_model?' · '+esc(hb.gateway_model):'')+'</span>',
  sub:esc('Ask: '+(hb.backend||'local')+(hb.model?' ('+hb.model+')':'')+' · QNight: '+(hb.qnight_backend||'local'))}));
 tiles.push(_tile('Lõi Qwen local',{state:d.llama_alive?'run':'idle',chip:d.llama_alive?'ON':'OFF',chipTone:d.llama_alive?'ok':'idle',value:esc('mode: '+(d.mode||'?')),sub:d.paused?'<span class="qw">QNight đang tạm dừng</span>':''}));
 const bm=d.bm25;
 if(bm)tiles.push(_tile('BM25',{state:bm.running?'run':'idle',chip:bm.running?'RUN':(bm.finished?'DONE':'—'),chipTone:bm.running?'run':(bm.finished?'ok':'idle'),pct:bm.total?Math.round(100*(bm.done||0)/bm.total):null,sub:esc((bm.done||0)+' / '+(bm.total||0)+' lượt')}));
 const qs=d.qsleep;
 if(qs)tiles.push(_tile('QSleep',{state:qs.running?'run':'idle',chip:qs.running?'RUN':(qs.step?'LAST':'—'),chipTone:qs.running?'run':'idle',value:esc(qs.step||'—'),sub:esc(String(qs.cluster||'').slice(0,26)+(qs.loop?' · loop '+qs.loop:''))}));
 const jobNames={metadata:'P1 Metadata',dedup:'P2 Khử trùng',rerank:'P3 Xếp hạng',purge:'P4 Dọn dữ liệu'};
 for(const j of ['metadata','dedup','rerank','purge']){
  const p=d[j];if(!p)continue;
  const pc=p.total?Math.round(100*(p.done||0)/p.total):(p.pct!=null?p.pct:null);
  tiles.push(_tile(jobNames[j],{state:p.running?'run':'idle',chip:p.running?'RUN':(p.finished?'DONE':'—'),chipTone:p.running?'run':(p.finished?'ok':'idle'),pct:pc,sub:esc(p.running?('cl='+(p.last_cluster||'?')+' · '+(p.done||0)+'/'+(p.total||0)):(p.finished&&p.final?String(p.final).slice(-24):'chờ'))}));
 }
 const qn=d.qnight;
 if(qn)tiles.push(_tile('QNight',{state:(qn.current&&!qn.finished)?'run':'idle',chip:qn.finished?'DONE':(qn.current?'RUN':'—'),chipTone:qn.finished?'ok':(qn.current?'run':'idle'),value:esc(qn.current||(qn.finished?'hoàn tất':'—'))}));
 if(grid)_setHtml(grid,tiles.join(''));
 let s='llama:'+(d.llama_alive?'on':'off')+' mode:'+(d.mode||'?');
 if(bm&&bm.running){s+=' | BM25 '+bm.pct+'% ('+bm.done+'/'+bm.total+')';}
 else if(bm&&bm.finished){s+=' | BM25 done '+bm.done+'/'+bm.total;}
 if(qs&&qs.running){s+=' | QSleep '+(qs.step||'?')+' '+(qs.cluster||'')+' loop'+(qs.loop||'');}
 else if(qs&&qs.step){s+=' | QSleep(last):'+qs.step+' '+String(qs.cluster||'').slice(0,24);}
 for(const j of ['metadata','dedup','rerank','purge']){const p=d[j];if(!p)continue;if(p.running)s+=' | '+j.toUpperCase()+' cl='+(p.last_cluster||'?')+' '+(p.done||0)+'/'+(p.total||0)+' '+(p.pct||0)+'%';else if(p.finished&&p.final)s+=' | '+j+' done '+String(p.final).slice(-26);}
 if(d.qnight){const qn2=d.qnight;s+=' | QNIGHT:'+(qn2.current||(qn2.finished?'done':'-'));}
 if(d.paused)s+=' | PAUSED';
 _setTxt(status,(d.job_running?'[RUN] ':'[idle] ')+s);
 const running=[];
 if(d.qnight&&d.qnight.current&&!d.qnight.finished)running.push('QNight: '+d.qnight.current);
 if(d.qsleep&&d.qsleep.running)running.push('QSleep');
 for(const j of ['metadata','dedup','rerank','purge']){if(d[j]&&d[j].running)running.push(j);}
 if(d.bm25&&d.bm25.running)running.push('BM25');
 if(!running.length&&d.job_running)running.push('background job');
 if(running.length){runDot.style.display='inline-flex';runDot.title=running.join(' - ');document.getElementById('runDotLabel').textContent=running[0]+(running.length>1?(' +'+(running.length-1)):'');}
 else{runDot.style.display='none';}
 const srvG=document.getElementById('srv-8090');
 if(srvG){srvG.classList.remove('unknown','up','down');srvG.classList.add(hbUp?'up':'down');}
 const fill=document.getElementById('srvDistillFill');
 const pctEl=document.getElementById('srvDistillPct');
 if(fill)fill.style.width=(dist?Math.max(0,Math.min(100,dist.pct)):0)+'%';
 if(pctEl)pctEl.textContent=dist?(dist.pct+'% ('+dist.distilled+'/'+dist.total_raw+')'):'—';
 _setHtml(document.getElementById('actlog'),renderLiveLog(d));
}
async function loadMode(){const d=await post('/ops_mode_status',{});const badge=document.getElementById('modebadge');if(!d.ok){badge.textContent='mode: STALE';badge.title=d.error||'mode status failed';badge.className='badge badge-warn';return;}const st=d.state||{};badge.textContent='mode: '+(st.mode||'?')+' | llama:'+(d.llama_alive?'on':'off')+(d.job_running?' | JOB':'');badge.title='';}
async function loadDiagnostics(){const box=document.getElementById('diagSummary');const out=document.getElementById('diagOut');box.innerHTML='<div class="status-item muted">Đang kiểm tra...</div>';const d=await post('/maintenance_diagnostics',{});out.textContent=JSON.stringify(d,null,2);const coverage=d.coverage||{};const orphans=d.orphans||{};const cards=[['Trạng thái',d.status||'?'],['Raw',((d.counts||{}).raw_turns||0)],['Unknown source',((d.contamination||{}).unknown_source||0)],['Orphan total',((d.contamination||{}).orphan_total||0)]];for(const key of Object.keys(orphans)){if(orphans[key])cards.push(['orphan '+key,orphans[key]])}for(const key of Object.keys(coverage)){const m=coverage[key]||{};cards.push([key,m.ratio==null?'n/a':Math.round(m.ratio*100)+'%'])}const fk=(d.foreign_key_violations||{}).count||0;if(fk)cards.push(['FK violations',fk]);let banner='';const why=(d.failures&&d.failures.length?d.failures.join(', '):'')||d.error||((d.schema_issues||[]).join(', '));if(!d.ok||d.status==='failed'){banner='<div class="status-item qw">FAILED: '+esc(why||'integrity failure')+'</div>'}else if(d.status==='degraded'){banner='<div class="status-item qw">DEGRADED: '+esc(why||'coverage below threshold')+'</div>'}box.innerHTML=banner+cards.map(function(x){return '<div class="status-item"><span>'+esc(x[0])+'</span> <b>'+esc(x[1])+'</b></div>'}).join('')}
async function qaLoad(){const box=document.getElementById('qaSummary');const out=document.getElementById('qaOut');box.innerHTML='<div class="status-item muted">Đang tải...</div>';const d=await post('/qagent_status',{});out.textContent=JSON.stringify(d,null,2);if(!d.ok){box.innerHTML='<div class="status-item qw">FAIL: '+esc(d.error||d.error_name||'không rõ')+(d.hint?' — '+esc(d.hint):'')+'</div>';return}const p=d.provider||{};const sec=p.secret||{};const gw=d.gateway||{};const cards=[['Provider',(p.configured?'Đã cấu hình':'chưa cấu hình')],['Model',p.model||'—'],['Key',sec.configured?('có '+(sec.fingerprint||'')):'chưa có'],['Circuit',(p.circuit||{}).state||'?'],['Gateway :8088',gw.running?('ON port '+gw.port):'off'],['Readiness',d.readiness||'?']];box.innerHTML=cards.map(function(x){return '<div class="status-item"><span>'+esc(x[0])+'</span> <b>'+esc(x[1])+'</b></div>';}).join('');const base=document.getElementById('qaBase');if(base&&p.base_url)base.value=p.base_url;await qaModels(p.model||'')}
async function qaModels(preferred){const out=document.getElementById('qaOut');out.textContent='Đang lấy catalog...';const d=await post('/qagent_models',{});out.textContent=JSON.stringify(d,null,2);if(!d.ok)return;const sel=document.getElementById('qaModel');const cur=preferred||sel.value;sel.innerHTML='';(d.models||[]).forEach(function(m){const o=document.createElement('option');o.value=m;o.textContent=m;sel.appendChild(o)});if(cur&&Array.from(sel.options).some(function(o){return o.value===cur}))sel.value=cur}
async function qaSave(){if(!ToolQWorkbench.methods.validateFields(['qaBase']))return;const base=document.getElementById('qaBase').value.trim();const key=document.getElementById('qaKey').value;const model=(document.getElementById('qaModel').value||'').trim();const out=document.getElementById('qaOut');out.textContent='Đang xác thực key + kiểm tra model + probe generation (§6.1)...';const d=await post('/qagent_save',{base_url:base,key:key,model:model});document.getElementById('qaKey').value='';out.textContent=JSON.stringify(d,null,2);await qaLoad()}
async function qaProbe(){const out=document.getElementById('qaOut');out.textContent='Đang probe catalog + generation...';const d=await post('/qagent_probe',{});out.textContent=JSON.stringify(d,null,2);await qaLoad()}
async function qaMode(m){if(m==='cloud'&&!confirm('Bật CLOUD: dừng Qwen local, gateway chiếm :8088 — mọi call site giữ nguyên URL. Tiếp tục?'))return;if(m==='local'&&!confirm('Về LOCAL: tắt gateway :8088; bật lại Qwen bằng GPU mode khi cần. Tiếp tục?'))return;const out=document.getElementById('qaOut');out.textContent='Đang chuyển chế độ...';const d=await post('/qagent_mode',{mode:m});out.textContent=JSON.stringify(d,null,2);await qaLoad()}
async function loadAcceptedReview(){const out=document.getElementById('diagOut');const d=await post('/review_list',{accepted_only:true,limit:100});out.textContent=JSON.stringify(d,null,2);const shown=(d.items||[]).length,total=d.counts&&Number.isFinite(Number(d.counts.applied))?Number(d.counts.applied):shown;document.getElementById('diagSummary').innerHTML=d.ok?'<div class="status-item"><span>Accepted review</span> <b>'+esc(total)+'</b> <small>showing '+esc(shown)+'</small></div>':'<div class="status-item qw">FAIL: '+esc(d.error||'review unavailable')+'</div>'}
async function setMode(m){if(m!=='low'){document.getElementById('modeout').textContent='Mid/Full đã khóa; ToolQ chỉ cho phép Low.';return}document.getElementById('modeout').textContent='Đang bảo đảm Low mode...';const d=await post('/ops_set_mode',{mode:'low'});document.getElementById('modeout').textContent=d.ok?('mode=low healthy='+d.healthy):('FAIL '+(d.error_name||'')+' '+(d.error||''));loadMode()}
async function runBM25(){const rel=confirm('Khi BM25 hoàn tất, dừng các model? OK = dừng; Cancel = giữ chạy.');const b=document.activeElement&&document.activeElement.tagName==='BUTTON'?document.activeElement:null;const out=document.getElementById('modeout');if(b)b.disabled=true;out.textContent='Đang khởi động BM25...';const d=await post('/ops_bm25',{limit:200,release_after:rel});if(d.ok){out.textContent='BM25 đã bắt đầu. Theo dõi tại Hoạt động mô hình.';await loadMode()}else out.textContent='Không thể chạy BM25: '+(d.error_name||d.error||'không rõ lỗi');if(b)b.disabled=false}
async function qpause(){if(!confirm('Tạm dừng Q, dừng model và hoàn tác cụm đang chạy?'))return;const b=document.activeElement&&document.activeElement.tagName==='BUTTON'?document.activeElement:null;const out=document.getElementById('modeout');if(b)b.disabled=true;out.textContent='Đang tạm dừng Q...';const d=await post('/ops_qpause',{});if(d.ok){out.textContent='Q đã tạm dừng.';await loadMode()}else out.textContent='Không thể tạm dừng: '+(d.error||d.error_name||'không rõ lỗi');if(b)b.disabled=false}
async function ops(which){const names={qsleep:'Cho Q nghỉ',qwake:'Đánh thức Q'};if(!confirm((names[which]||which)+'?'))return;const b=document.activeElement&&document.activeElement.tagName==='BUTTON'?document.activeElement:null;const out=document.getElementById('modeout');if(b)b.disabled=true;out.textContent='Đang xử lý...';const d=await post('/ops_'+which,{});if(d.ok){out.textContent='Yêu cầu đã được tiếp nhận.';await loadMode()}else out.textContent='Không thể thực hiện: '+(d.error_name||d.error||'không rõ lỗi');if(b)b.disabled=false}
async function loadBrowse(){
 const dz=document.getElementById('distZone');
 const zone=dz?dz.value:'';
 const d=await post('/browse',{limit:12,zone:zone});
 const counts=document.getElementById('counts');
 if(!d.ok){
  counts.textContent='STALE: '+(d.error||'browse failed');
  counts.className='counts qw';
  document.getElementById('dist').innerHTML='<span class="qw">STALE: browse unavailable</span>';
  document.getElementById('raws').innerHTML='<span class="qw">STALE: browse unavailable</span>';
  return;
 }
 counts.className='counts';
 const c=d.counts||{};
 const countLabels={raw_turns:'lượt ghi',distilled_points:'tri thức',rag_chunks:'mảnh RAG',vector_chunks:'vector'};counts.innerHTML=Object.entries(c).map(function(kv){return esc(countLabels[kv[0]]||kv[0])+': <b>'+esc(kv[1])+'</b>';}).join(' ')+' | nguồn ghi: '+(d.writers||[]).map(function(w){return esc(w.writer)+'='+esc(w.n);}).join(', ');
 document.getElementById('dist').innerHTML=renderKnowledgeCards(d.recent_distilled||[]);
 document.getElementById('raws').innerHTML=renderRawCards(d.recent_raw_turns||[]);
}
function _zoneMeta(z){z=String(z||'?');var m={Z1:'var(--color-graph-zone-1)',Z2:'var(--color-graph-zone-2)',Z3:'var(--color-graph-zone-3)',Z4:'var(--color-graph-zone-4)',Z5:'var(--color-graph-zone-5)',Z6:'var(--color-graph-zone-6)'};return {label:z,color:m[z]||'var(--color-muted)'};}
function _cleanBody(s){s=String(s==null?'':s);s=s.replace(/^---[\s\S]*?---\s*/,'');s=s.replace(/<\/?[a-z_][^>]*>/gi,' ');var bs=String.fromCharCode(92);s=s.split(bs+'n').join(' ').split(bs+'r').join(' ').split(bs+'t').join(' ');s=s.replace(/\s+/g,' ').trim();return s;}
function _relTime(iso){if(!iso)return '';var t=Date.parse(iso);if(isNaN(t))return '';var s=Math.floor((Date.now()-t)/1000);if(s<0)s=0;if(s<60)return s+'s trước';var m=Math.floor(s/60);if(m<60)return m+' phút trước';var h=Math.floor(m/60);if(h<24)return h+' giờ trước';return Math.floor(h/24)+' ngày trước';}
function _conf(c){var pct=Math.round((Number(c)||0)*100);return '<span class="conf" title="do tin cay '+pct+'%"><span class="conf-track"><span class="conf-fill" style="--pct:'+pct+'%"></span></span>'+pct+'%</span>';}
function _note(msg){
  /* Replaces _note(): alert blocks the UI thread, cannot be styled, and is not
     announced predictably by screen readers. This writes into a polite live region
     so the message is announced without stealing focus. */
  var n=document.getElementById("uiNote");
  if(!n){n=document.createElement("div");n.id="uiNote";n.className="ui-note";
    n.setAttribute("role","status");n.setAttribute("aria-live","polite");
    document.body.appendChild(n);}
  n.textContent=String(msg||"");n.classList.add("ui-note--on");
  clearTimeout(n._t);n._t=setTimeout(function(){n.classList.remove("ui-note--on");},4000);
}
function renderKnowledgeCards(rows){
 if(!rows||!rows.length)return '<div class="muted empty-hint">Chưa có tri thức.</div>';
 return '<div class="kcard-list">'+rows.map(function(r){
  var zm=_zoneMeta(r.zone);var subj=_cleanBody(r.subject)||'(không tiêu đề)';var body=_cleanBody(r.point)||'(trống)';
  var rag=Number(r.rag_indexed)?'<span class="ktag ktag-ok" title="đã lập chỉ mục RAG">RAG</span>':'<span class="ktag ktag-dim" title="chưa vào RAG">no RAG</span>';
  return '<article class="kcard" title="#'+esc(r.id)+' · '+esc(r.verify_status||'')+'">'
   +'<div class="kcard-head"><span class="zbadge" style="--zc:'+zm.color+'">'+esc(zm.label)+'</span>'
   +'<span class="kcard-subj">'+esc(subj)+'</span>'
   +'<span class="kcard-meta">'+_conf(r.confidence)+rag+'</span></div>'
   +'<p class="kcard-body">'+esc(body)+'</p></article>';
 }).join('')+'</div>';
}
function renderRawCards(rows){
 if(!rows||!rows.length)return '<div class="muted empty-hint">Chưa có lượt ghi.</div>';
 return '<div class="kcard-list">'+rows.map(function(r){
  var zm=_zoneMeta(r.zone);var body=_cleanBody(r.up)||_cleanBody(r.ar)||'(trống)';var st=String(r.status||'');
  var tone=st==='captured'?'ok':(st==='distilled'?'run':'dim');
  return '<article class="kcard" title="#'+esc(r.id)+' · session '+esc(r.session_id||'')+' · turn '+esc(r.turn_index)+'">'
   +'<div class="kcard-head"><span class="zbadge" style="--zc:'+zm.color+'">'+esc(zm.label)+'</span>'
   +'<span class="kcard-subj">'+esc(r.writer||'?')+' · '+esc(r.project||r.subzone||'—')+'</span>'
   +'<span class="kcard-meta"><span class="krel">'+esc(_relTime(r.created_at))+'</span><span class="ktag ktag-'+tone+'">'+esc(st||'—')+'</span></span></div>'
   +'<p class="kcard-body">'+esc(body)+'</p></article>';
 }).join('')+'</div>';
}
function setLogFilter(k){window._logFilter=k;if(typeof loadProgress==='function')loadProgress();}
async function translateLog(){
 var box=document.getElementById('actlog-xlate');if(!box)return;
 var raw=Array.prototype.map.call(document.querySelectorAll('#actlog .log-txt'),function(e){return e.textContent;}).filter(function(s){return s&&s.trim();});
 if(!raw.length){box.innerHTML='<div class="muted">(chưa có log để dịch)</div>';return;}
 box.innerHTML='<div class="muted">Đang dịch '+raw.length+' dòng log (deepseek-v4-flash)...</div>';
 try{
  var d=await post('/ops_log_translate',{lines:raw});
  if(d&&d.ok)box.innerHTML='<div class="log-xlate-head">🔤 Bản dịch human · '+(d.n_lines||raw.length)+' dòng · '+esc(d.model||'')+'</div><pre class="log-xlate-body">'+esc(d.translation||'')+'</pre>';
  else box.innerHTML='<div class="qw">Không dịch được: '+esc((d&&(d.error||d.error_name))||'?')+'</div>';
 }catch(e){box.innerHTML='<div class="qw">Lỗi dịch log: '+esc(e.message||e)+'</div>';}
}
function renderLiveLog(d){
 var cur=window._logFilter||'all';
 var src={p1:d.p1_log||[],p2:d.p2_log||[],p3:d.p3_log||[],p4:d.p4_log||[],p5:d.p5_log||[],qsleep:d.qsleep_log||[],qnight:d.qnight_log||[],bm25:d.bm25_log||[]};
 var order=['p1','p2','p3','p4','p5','qsleep','qnight','bm25'];
 var names={all:'Tất cả',p1:'P1 metadata',p2:'P2 dedup',p3:'P3 rerank',p4:'P4 purge',p5:'P5 embed',qsleep:'QSleep',qnight:'QNight',bm25:'BM25'};
 var q=String.fromCharCode(39);
 var chips=['all'].concat(order).map(function(k){
  var cnt=k==='all'?order.reduce(function(a,x){return a+src[x].length;},0):src[k].length;
  return '<button type="button" class="log-tab'+(cur===k?' active':'')+'" onclick="setLogFilter('+q+k+q+')">'+names[k]+(cnt?' <span class="log-cnt">'+cnt+'</span>':'')+'</button>';
 }).join('');
 var lines;
 if(cur==='all'){lines=[];order.forEach(function(k){src[k].forEach(function(l){lines.push([k,l]);});});}
 else lines=(src[cur]||[]).map(function(l){return [cur,l];});
 lines=lines.slice(-50).reverse();
 var body=lines.length?lines.map(function(x){return '<div class="log-line log-'+x[0]+'"><span class="log-src">'+x[0]+'</span><span class="log-txt">'+esc(x[1])+'</span></div>';}).join(''):'<div class="muted">(chưa có hoạt động)</div>';
 return '<div class="log-tabs">'+chips+'<button type="button" class="log-tab" onclick="translateLog()" title="Dịch log đang hiện sang tiếng Việt (deepseek-v4-flash)">🔤 Dịch log</button></div><div class="log-scroll">'+body+'</div><div id="actlog-xlate" class="log-xlate"></div>';
}
async function addMem(){if(!ToolQWorkbench.methods.validateFields(['mbody']))return;const sub=document.getElementById('msub').value;const body=document.getElementById('mbody').value;const out=document.getElementById('maddr');if(!body){out.textContent='Hãy nhập nội dung ghi nhớ.';document.getElementById('mbody').focus();return;}const trigger=document.activeElement&&document.activeElement.tagName==='BUTTON'?document.activeElement:null;if(trigger)trigger.disabled=true;out.textContent='Đang lưu ghi nhớ...';
 const d=await post('/capture',{writer:'A',session_id:'ui-manual-'+Date.now(),project:'ui-manual',turns:[{user_prompt:sub||'(manual note)',assistant_response:body,turn_index:0}]});
 out.textContent=d.ok?('Đã lưu bản ghi '+(d.inserted_ids||[])+'. Chạy QSleep/BM25 để lập chỉ mục.'):('Không thể lưu: '+(d.error_name||d.error||'không rõ lỗi'));if(trigger)trigger.disabled=false;if(d.ok){document.getElementById('mbody').value='';loadBrowse();}}
function igToggle(){const t=document.getElementById('igType').value;const isPath=(t==='file'||t==='folder');document.getElementById('igFileWrap').style.display=isPath?'block':'none';document.getElementById('igContent').style.display=isPath?'none':'block';}
async function doIngest(){if(!ToolQWorkbench.methods.validateFields(['igPath','igContent','igMaxMb']))return;const t=document.getElementById('igType').value;const z=document.getElementById('igZone').value;const out=document.getElementById('igResult');if(!z){out.textContent='Hãy chọn zone đích.';document.getElementById('igZone').focus();return;}const b={source_type:t,zone:z};const sz=document.getElementById('igSubzone').value.trim();if(sz)b.subzone=sz;if(t==='manual_text'){b.content=document.getElementById('igContent').value;if(!b.content){out.textContent='Hãy nhập nội dung cần lưu.';document.getElementById('igContent').focus();return;}}else{b.path=document.getElementById('igPath').value;if(!b.path){out.textContent='Hãy nhập đường dẫn nguồn.';document.getElementById('igPath').focus();return;}}const trigger=document.activeElement&&document.activeElement.tagName==='BUTTON'?document.activeElement:null;if(trigger)trigger.disabled=true;out.textContent='Đang tiếp nhận nguồn...';b.max_file_mb=Number(document.getElementById('igMaxMb').value)||5;const d=await post('/ingest_path',b);if(d.ok&&d.job_id)document.getElementById('igJob').value=d.job_id;out.textContent=d.ok?('Đã tiếp nhận · Job '+(d.job_id||'chưa có')+' · bản ghi '+(d.inserted||d.inserted_id||d.raw_turn_id||'chưa có')):('Không thể nhập: '+(d.error_name||d.error||'không rõ lỗi'));if(trigger)trigger.disabled=false;if(d.ok)loadBrowse();}

async function checkIngestStatus(){if(!ToolQWorkbench.methods.validateFields(['igJob']))return;const job=document.getElementById('igJob').value.trim();const out=document.getElementById('igStatusOut');if(!job){out.textContent='Hãy nhập Job ID.';document.getElementById('igJob').focus();return;}out.textContent='Đang kiểm tra...';out.textContent=JSON.stringify(await post('/ingest_status',{job_id:job}),null,2)}
function csvNums(v){return String(v||'').split(',').map(x=>x.trim()).filter(Boolean).map(Number).filter(x=>Number.isFinite(x)&&x>0)}
function filterPayload(){const p={agent_id:'ui'};const q=document.getElementById('fpQuery').value.trim();const raw=csvNums(document.getElementById('fpRaw').value);const chunks=csvNums(document.getElementById('fpChunk').value);if(q)p.query=q;if(raw.length)p.raw_turn_ids=raw;if(chunks.length)p.chunk_ids=chunks;return p}
function setFilterOut(d){const el=document.getElementById('fpOut');let head='';if(d&&d.ok!==undefined){head=(d.ok?'OK':'FAIL')+(d.result?' - '+d.result:'')+(d.affected!=null?' - affected='+d.affected:'')+(d.event_id?' - event='+d.event_id:'')+String.fromCharCode(10)+String.fromCharCode(10);}el.textContent=head+JSON.stringify(d,null,2);if(d&&d.event_id)document.getElementById('fpEvent').value=d.event_id}
async function filterPreview(){setFilterOut(await post('/filter_preview',filterPayload()))}
async function filterDelete(){const p=filterPayload();p.actor='ui';p.reason='ui soft delete';if(!p.query&&!p.raw_turn_ids&&!p.chunk_ids){document.getElementById('fpOut').textContent='Hãy nhập điều kiện, Raw ID hoặc Chunk ID.';document.getElementById('fpQuery').focus();return;}if(!confirm('Ẩn các kết quả khớp? Có thể hoàn tác bằng Event ID.'))return;setFilterOut(await post('/filter_delete',p));loadBrowse()}
async function filterUndo(){const event_id=document.getElementById('fpEvent').value.trim();if(!event_id){document.getElementById('fpOut').textContent='Hãy nhập Event ID cần hoàn tác.';document.getElementById('fpEvent').focus();return;}setFilterOut(await post('/filter_undo',{event_id:event_id,actor:'ui'}));loadBrowse()}
async function filterPurgeEvent(){const event_id=document.getElementById('fpEvent').value.trim();if(!event_id){document.getElementById('fpOut').textContent='Hãy nhập Event ID đã xoá mềm.';document.getElementById('fpEvent').focus();return;}if(prompt('Xoá vĩnh viễn sự kiện này. Nhập PURGE để xác nhận.')!=='PURGE')return;setFilterOut(await post('/filter_purge',{event_id:event_id,confirm:'PURGE',actor:'ui'}));loadBrowse()}
async function filterPurgeAll(){if(prompt('HARD-DELETE ALL soft-deleted rows. Type PURGE_ALL to confirm')!=='PURGE_ALL')return;setFilterOut(await post('/filter_purge',{confirm:'PURGE_ALL',actor:'ui'}));loadBrowse()}
async function doPre(){const q=document.getElementById('q').value.trim();if(!q){document.getElementById('outFmt').innerHTML='<span class="qw">Enter a query before searching.</span>';return}const fz=document.getElementById('fZone').value;const fs=document.getElementById('fSubzone').value;const p={query:q,agent_id:'ui',top_k:5};if(fz)p.zone=fz;if(fs)p.subzone=fs;document.getElementById('outFmt').innerHTML='<span class="muted">searching...</span>';try{showRecall(await post('/pre_search',p),'pre_search')}catch(e){document.getElementById('outFmt').innerHTML='<span class="qw">FAIL: '+esc(e.message||e)+'</span>'}}
async function doQ(){const q=document.getElementById('q').value.trim();if(!q){document.getElementById('outFmt').innerHTML='<span class="qw">Enter a query before searching.</span>';return}const fz=document.getElementById('fZone').value;const fs=document.getElementById('fSubzone').value;const p={query:q,top_k:5};if(fz)p.zone=fz;if(fs)p.subzone=fs;document.getElementById('outFmt').innerHTML='<span class="muted">searching...</span>';try{showRecall(await post('/query',p),'query')}catch(e){document.getElementById('outFmt').innerHTML='<span class="qw">FAIL: '+esc(e.message||e)+'</span>'}}
async function doCluster(){const box=document.getElementById('outFmt');box.innerHTML='<span class="muted">clustering...</span>';const d=await post('/machine_cluster_report',{query:document.getElementById('q').value,agent_id:'ui'});document.getElementById('out').textContent=JSON.stringify(d,null,2);
 if(!d.ok){box.innerHTML='<span class="qw">FAIL: '+esc(d.error||'')+'</span>';return}
 const o=d.objects||{};
 box.innerHTML='<div><b>cluster</b>: raw='+(o.raw_turns||[]).length+' · distilled='+(o.distilled_points||[]).length+' · rag='+(o.rag_chunks||[]).length+'</div>'
  +'<div class="result-group"><b>Tri thức chắt lọc</b>'+tbl((o.distilled_points||[]).slice(0,15).map(function(x){return {id:x.id,subject:x.subject,point:String(x.point_excerpt||x.point||'').slice(0,160),zone:x.zone||x.subtopic||'-',raw:x.raw_turn_id}}),['id','subject','point','zone','raw'])+'</div>'
  +'<div class="result-group"><b>Lượt ghi thô</b>'+tbl((o.raw_turns||[]).slice(0,10).map(function(x){return {id:x.id,writer:x.writer,session:x.session_id,zone:x.zone,status:x.status}}),['id','writer','session','zone','status'])+'</div>'}
async function qrun(j){const b=document.activeElement&&document.activeElement.tagName==='BUTTON'?document.activeElement:null;const box=document.getElementById('qjstat');if(b)b.disabled=true;box.textContent='Đang khởi động '+j+'...';const d=await post('/qjobs/run',{job:j});if(d.ok)await loadQjobs();else box.textContent='Không thể chạy '+j+': '+(d.error||d.error_name||'không rõ lỗi');if(b)b.disabled=false}
async function qnightAction(path,label){const b=document.activeElement&&document.activeElement.tagName==='BUTTON'?document.activeElement:null;const box=document.getElementById('qjstat');if(b)b.disabled=true;box.textContent=label+'...';try{const d=await post(path,{});if(d.ok){box.textContent=label+' thành công.';await loadQjobs()}else box.textContent=label+' thất bại: '+(d.error||d.error_name||'không rõ lỗi')}catch(e){box.textContent=label+' thất bại: '+(e.message||e)}finally{if(b)b.disabled=false}}
async function qrunNight(){return qnightAction('/qjobs/run_qnight','Đang khởi động QNight')}
async function qpause2(){return qnightAction('/qjobs/pause','Đang tạm dừng QNight')}
async function qresume2(){return qnightAction('/qjobs/resume','Đang tiếp tục QNight')}

async function pipeBackendLoad(target){const box=document.getElementById(target+'BeStat');const d=await post('/qnight_backend',{target:target});if(!d.ok){box.innerHTML='<div class="status-item status-item--error">FAIL: '+esc(d.error||d.error_name||'?')+'</div>';return}const be=d.backend,model=(d.model_id||d.cc_model||'').trim();for(const suffix of ['Local','Api','Cli']){const el=document.getElementById(target+'Be'+suffix);if(el){const active=(suffix==='Local'&&be==='local')||(suffix==='Api'&&be==='api')||(suffix==='Cli'&&be==='cli');el.classList.toggle('btn-primary',active);el.setAttribute('aria-pressed',active?'true':'false')}}const mi=document.getElementById(target+'ModelId');if(mi&&model)mi.value=model;box.innerHTML='<div class="status-item"><span>'+esc(target.toUpperCase())+'</span><b>'+esc(be+(model?' / '+model:''))+'</b></div><div class="status-item"><span>Gateway :8090</span><b>'+(d.gen_gateway_8090_up?'Sẵn sàng':'Ngoại tuyến')+'</b></div>'+(be==='api'?'<div class="status-item"><span>API key</span><b>'+(d.api_key_configured?'Đã lưu':'Chưa có')+'</b></div>':'')}
async function pipeBackend(target,backend){const model=(document.getElementById(target+'ModelId').value||'').trim(),key=(document.getElementById(target+'ApiKey').value||'').trim();if(backend!=='local'&&!model){_note('Nhập Model ID '+target.toUpperCase()+' trước.');return}const p={target:target,backend:backend};if(backend!=='local')p.model_id=model;if(backend==='api'&&key)p.api_key=key;const d=await post('/qnight_backend',p);const box=document.getElementById(target+'BeStat');if(!d.ok){box.innerHTML='<div class="status-item status-item--error">Không thể chuyển: '+esc(errorText(d,'không rõ lỗi'))+'</div>';return}if(key)document.getElementById(target+'ApiKey').value='';await pipeBackendLoad(target)}
async function qnBackendLoad(){await Promise.all([pipeBackendLoad('qnight'),pipeBackendLoad('qsleep')])}
async function qnBackend(b){return pipeBackend('qnight',b)}
async function loadQjobs(){
 const d=await post('/qjobs/status',{});
 const box=document.getElementById('qjstat');
 if(!d.ok){
  box.innerHTML='<div class="status-item qw">STALE: '+esc(d.error||'job status failed')+'</div>';
  return;
 }
 const q=d.qnight||{};
 const qstate=q.running?('RUNNING · '+(q.current||'start')):(q.status==='completed'||q.finished?'DONE':(q.status==='failed'||q.failed?'FAILED':'IDLE'));
 const items=[['QNIGHT',qstate],['backend',(document.querySelector('#qnBeApi[aria-pressed="true"]')?'api':document.querySelector('#qnBeCli[aria-pressed="true"]')?'cli':'local')],['pause',d.paused?'ON':'off'],['mode',d.mode||'?'],['llama',d.llama_alive?'on':'off']];
 for(const j of ['metadata','dedup','rerank','purge']){const p=d[j];if(p)items.push([j,p.running?(p.pct+'%'):(p.finished?'done':'idle')]);}
 _setHtml(box,items.map(function(x){return '<div class="status-item"><span>'+esc(x[0])+'</span><b>'+esc(x[1])+'</b></div>';}).join(''));
}
loadBrowse();loadMode();loadProgress();loadQjobs();qaLoad();qnBackendLoad();loadAskRoute();setInterval(loadProgress,2500);setInterval(loadQjobs,4000);loadZones();setInterval(loadZones,30000);

/* â”€â”€ Data Graph 3D card (2026-07-11) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
   Render-on-demand: nothing loads until Render is clicked (lazy CDN scripts,
   lazy /graph3d fetch). live 5s = poll; only re-layouts when data changed. */
let _g3=null,_g3timer=null,_g3max=0,_g3sig='',_g3nodes=[],_g3index=-1,_g3activate=null;
const G3STYLE=getComputedStyle(document.documentElement);
function _g3token(name){return G3STYLE.getPropertyValue(name).trim()}
const G3KIND={raw:'Lượt nguồn',dp:'Tri thức chắt lọc',rc:'Mảnh RAG'};
const G3FONT=_g3token('--font-ui')||'sans-serif';
const G3LABEL=_g3token('--color-graph-label');
const G3CANVAS=_g3token('--color-graph-canvas');
const G3FOCUS=_g3token('--color-focus');
const G3BASELABEL='Bản đồ quan hệ dữ liệu tương tác';
const G3REDUCED=window.matchMedia('(prefers-reduced-motion: reduce)').matches;
function _g3load(sources,globalName){const queue=(Array.isArray(sources)?sources:[sources]).slice();return new Promise(function(res,rej){
function next(){const src=queue.shift();if(!src){rej(new Error('Không thể tải thư viện biểu đồ từ các CDN đã cấu hình.'));return}
const s=document.createElement('script');s.src=src;s.async=true;
s.onload=function(){if(window[globalName])res();else{s.remove();next()}};
s.onerror=function(){s.remove();next()};document.head.appendChild(s)}
next()})}
const G3LIBS={
flat:['https://cdn.jsdelivr.net/npm/force-graph@1.51.4/dist/force-graph.min.js','https://unpkg.com/force-graph@1.51.4/dist/force-graph.min.js'],
space:['https://cdn.jsdelivr.net/npm/3d-force-graph@1.80.0/dist/3d-force-graph.min.js','https://unpkg.com/3d-force-graph@1.80.0/dist/3d-force-graph.min.js']
};
async function _g3lib(flat){if(flat){if(!window.ForceGraph)await _g3load(G3LIBS.flat,'ForceGraph')}else{if(!window.ForceGraph3D)await _g3load(G3LIBS.space,'ForceGraph3D')}}
async function _g3fetch(){const p={agent_id:'ui',limit:Number(document.getElementById('g3limit').value)||60};const q=document.getElementById('g3q').value.trim();const z=document.getElementById('g3zone').value;if(q)p.query=q;if(z)p.zone=z;return await post('/graph3d',p)}
const G3ZONECOLORS=['--color-graph-zone-1','--color-graph-zone-2','--color-graph-zone-3','--color-graph-zone-4','--color-graph-zone-5','--color-graph-zone-6'].map(_g3token);
const G3COLOR={raw:_g3token('--color-graph-source'),dp:_g3token('--color-graph-memory'),rc:_g3token('--color-graph-rag')};
let _g3ZoneColorMap={};  // P1 (2026-08-14): node tô màu THEO ZONE (chia vùng) — điền ở _g3build; loại raw/dp/rc phân biệt bằng kích thước (val) + tooltip.
function _g3prep(d){
 /* second-brain graph chuẩn: cluster by zone (hub node như folder của Obsidian),
    size theo degree, adjacency map để panel hiện "id - id links". */
 const nodes=d.nodes.map(function(n){return Object.assign({},n)});
 const links=d.links.map(function(l){return {source:l.source,target:l.target,kind:l.kind||'derive'}});
 const adj={};
 links.forEach(function(l){(adj[l.source]=adj[l.source]||[]).push(l.target);(adj[l.target]=adj[l.target]||[]).push(l.source)});
 nodes.forEach(function(n){n.deg=(adj[n.id]||[]).length;n.val=1+(n.val||1)+n.deg*0.8});
 // P1: bản đồ zone->màu (dùng cho mọi node, kể cả khi tắt cluster) để CHIA VÙNG bằng màu.
 const _zlist=[...new Set(nodes.filter(function(n){return n.zone}).map(function(n){return n.zone}))].sort();
 _g3ZoneColorMap={}; _zlist.forEach(function(z,i){_g3ZoneColorMap[z]=G3ZONECOLORS[i%G3ZONECOLORS.length]});
 if(document.getElementById('g3cluster').checked){
   const zones=_zlist;
   zones.forEach(function(z,i){
     const zc=_g3ZoneColorMap[z];
     nodes.push({id:'z_'+z,group:'zone',zone:z,label:'VÙNG '+z,meta:'Cụm vùng · '+z,
                 detail:'Nút trung tâm của vùng '+z,val:14,color:zc});
     nodes.forEach(function(n){if(n.zone===z&&n.group==='raw'){links.push({source:'z_'+z,target:n.id,kind:'hub'});(adj['z_'+z]=adj['z_'+z]||[]).push(n.id);(adj[n.id]=adj[n.id]||[]).push('z_'+z)}});
   });
 }
 return {nodes:nodes,links:links,adj:adj};
}
function _g3nodeColor(n){
 if(n.__kbd)return G3LABEL;
 if(n.zone&&_g3ZoneColorMap[n.zone])return _g3ZoneColorMap[n.zone];  // P1: CHIA VÙNG bằng màu
 return n.color||G3COLOR[n.group]||_g3token('--color-muted');
}
function _g3tip(n){
 return '<div class="graph-tooltip__content">'
  +'<div class="graph-tooltip__meta">● '+esc(G3KIND[n.group]||n.group)+(n.zone?(' · vùng '+esc(n.zone)):'')+' · '+esc(n.id)+'</div>'
  +'<div class="graph-tooltip__title">'+esc(n.label||'')+'</div>'
  +(n.detail&&n.detail!==n.label?('<div class="graph-tooltip__detail">'+esc(n.detail)+'</div>'):'')
  +'</div>'}
function _g3click(adj){return function(n){const dt=document.getElementById('g3detail');
 const peers=(adj[n.id]||[]);
 const pairs=peers.slice(0,24).map(function(p){return '<span class="badge graph-link-chip">'+esc(n.id)+' · '+esc(p)+'</span>'}).join('');
 dt.style.display='block';
 dt.innerHTML='<div class="graph-detail__meta">'+esc(n.meta||G3KIND[n.group]||'')+' · ID '+esc(n.id)+' · '+peers.length+' liên kết</div>'
  +'<div class="graph-detail__title">'+esc(n.label||'')+'</div>'
  +(n.detail&&n.detail!==n.label?('<div class="graph-detail__body">'+esc(n.detail)+'</div>'):'')
  +(pairs?('<div class="graph-detail__links"><span class="muted">Liên kết ID</span><br>'+pairs+(peers.length>24?('<span class="muted"> +'+(peers.length-24)+' liên kết khác</span>'):'')+'</div>'):'')}}
function _g3hover(el,idleCursor){return function(n){try{el.style.cursor=n?'pointer':idleCursor;el.classList.toggle('is-node-hovered',!!n)}catch(e){}}}
function _g3center(n){
 if(!n||!_g3)return;
 const duration=G3REDUCED?0:350;
 try{
  if(_g3.centerAt&&Number.isFinite(n.x)&&Number.isFinite(n.y)){
   _g3.centerAt(n.x,n.y,duration);if(_g3.zoom)_g3.zoom(3,duration);
  }else if(_g3.cameraPosition&&Number.isFinite(n.x)&&Number.isFinite(n.y)){
   const z=Number.isFinite(n.z)?n.z:0;
   _g3.cameraPosition({x:n.x+55,y:n.y+35,z:z+55},{x:n.x,y:n.y,z:z},duration);
  }
 }catch(e){}
}
function _g3keyboard(el,nodes,activate){
 const previous=_g3index>=0&&_g3nodes[_g3index]?String(_g3nodes[_g3index].id):null;
 _g3nodes=nodes||[];_g3index=previous===null?-1:_g3nodes.findIndex(function(n){return String(n.id)===previous});_g3activate=activate;
 if(_g3index>=0)_g3nodes[_g3index].__kbd=true;
 el.classList.remove('is-node-hovered');
 el.setAttribute('aria-label',G3BASELABEL+'. '+(_g3nodes.length?_g3nodes.length+' nút. Dùng phím mũi tên để duyệt; Enter để đưa nút vào tâm.':'Không có nút.'));
 el.onkeydown=function(ev){
  if(!_g3nodes.length)return;
  const key=ev.key;
  const forward=key==='ArrowRight'||key==='ArrowDown';
  const backward=key==='ArrowLeft'||key==='ArrowUp';
  const move=forward||backward||key==='Home'||key==='End';
  const activateKey=key==='Enter'||key===' ';
  if(!move&&!activateKey)return;
  ev.preventDefault();
  if(key==='Home')_g3index=0;
  else if(key==='End')_g3index=_g3nodes.length-1;
  else if(forward)_g3index=_g3index<0?0:(_g3index+1)%_g3nodes.length;
  else if(backward)_g3index=_g3index<0?_g3nodes.length-1:(_g3index-1+_g3nodes.length)%_g3nodes.length;
  else if(_g3index<0)_g3index=0;
  const n=_g3nodes[_g3index];
  _g3nodes.forEach(function(item){item.__kbd=false});n.__kbd=true;
  if(_g3activate)_g3activate(n);
  const kind=G3KIND[n.group]||n.zone||n.group||'Nút';
  el.setAttribute('aria-label','Nút '+(_g3index+1)+' trên '+_g3nodes.length+': '+String(n.label||n.id).slice(0,120)+'. '+kind+'.');
  try{if(_g3&&_g3.nodeColor)_g3.nodeColor(_g3nodeColor);if(_g3&&_g3.refresh)_g3.refresh()}catch(e){}
  if(activateKey)_g3center(n);
 };
}
async function g3Render(flat){if(!ToolQWorkbench.methods.validateFields(['g3limit']))return;const stats=document.getElementById('g3stats');stats.textContent='Đang tải dữ liệu...';
 try{await _g3lib(!!flat)}catch(e){stats.textContent='Không tải được thư viện biểu đồ: '+e.message;return}
 const d=await _g3fetch();
 if(!d.ok){stats.textContent='Không thể tải dữ liệu: '+(d.error||'không rõ lỗi');return}
 _g3max=d.max_raw_id||0;_g3sig=d.nodes.length+':'+d.links.length;
 var _gwrap=document.getElementById('g3wrap');_gwrap.style.display='block';try{_gwrap.classList.remove('g3-ready')}catch(e){}
 const el=document.getElementById('g3d');el.innerHTML='';
 const g=_g3prep(d);
 const onclick=_g3click(g.adj);
 /* link theo QUAN HỆ: derived (raw→điểm→mảnh) sáng; cùng-phiên xanh dương;
    cùng-chủ-đề xanh lá; hub zone rất mờ */
 const LK={derive:_g3token('--color-graph-link-derived'),session:_g3token('--color-graph-link-session'),subject:_g3token('--color-graph-link-subject'),hub:_g3token('--color-graph-link-hub')};
 const LW={derive:1.4,session:1.1,subject:1.6,hub:0.4};
 const linkColor=function(l){return LK[l.kind]||LK.derive};
 const linkWidth=function(l){return LW[l.kind]||1};
 if(flat){
  /* 2D = chế độ "zoom vào đọc nội dung" kiểu Obsidian: label hiện dần theo scale */
  _g3=ForceGraph()(el).graphData({nodes:g.nodes,links:g.links})
   .nodeLabel(_g3tip).nodeVal(function(n){return n.val||1})
   .linkColor(linkColor).linkWidth(linkWidth).cooldownTicks(G3REDUCED?1:100)
   .nodeCanvasObject(function(n,ctx,scale){
    const r=Math.sqrt(n.val||1)*2.4;const c=_g3nodeColor(n);
    ctx.beginPath();ctx.arc(n.x,n.y,r,0,2*Math.PI);ctx.fillStyle=c;ctx.fill();
    if(n.__kbd){ctx.beginPath();ctx.arc(n.x,n.y,r+4,0,2*Math.PI);ctx.strokeStyle=G3FOCUS;ctx.lineWidth=Math.max(1,2/scale);ctx.stroke()}
    if(scale>1.6||n.group==='zone'){
     const t=String(n.label||'').slice(0,n.group==='zone'?18:34);
     ctx.font=(n.group==='zone'?600:400)+' '+Math.max(2.6,10/scale)+'px '+G3FONT;
     ctx.textAlign='center';ctx.textBaseline='top';ctx.fillStyle=G3LABEL;ctx.fillText(t,n.x,n.y+r+1.5);}
   })
   .nodePointerAreaPaint(function(n,color,ctx){const r=Math.sqrt(n.val||1)*2.4+3;ctx.beginPath();ctx.arc(n.x,n.y,r,0,2*Math.PI);ctx.fillStyle=color;ctx.fill()})
   .linkDirectionalParticles(function(l){return G3REDUCED||l.kind==='hub'?0:1}).linkDirectionalParticleSpeed(0.005).linkDirectionalParticleWidth(1.3)
   .onNodeHover(_g3hover(el,'default'))
   .onNodeClick(onclick).width(el.clientWidth).height(el.clientHeight||440);
 }else{
  var gh=el.clientHeight||440;
  _g3=ForceGraph3D()(el).graphData({nodes:g.nodes,links:g.links})
   .backgroundColor(G3CANVAS)
   .showNavInfo(false)
   .nodeLabel(_g3tip).nodeColor(_g3nodeColor)
   .nodeVal(function(n){return (n.group==='zone'?18:(n.val||1))}).nodeOpacity(0.95).nodeResolution(18)
   .linkColor(linkColor).linkOpacity(0.62).linkWidth(function(l){return l.kind==='hub'?0.15:(l.kind==='subject'?1.25:(l.kind==='session'?0.9:0.7))})
   .linkDirectionalParticles(function(l){return G3REDUCED||l.kind==='hub'?0:(l.kind==='derive'?2:(l.kind==='subject'?2:1))})
   .linkDirectionalParticleSpeed(function(l){return l.kind==='derive'?0.009:0.0065})
   .linkDirectionalParticleWidth(function(l){return l.kind==='subject'?2.1:1.55})
   .linkDirectionalParticleColor(function(l){return LK[l.kind]||LK.derive})
   .linkDirectionalArrowLength(function(l){return l.kind==='derive'?3.2:0})
   .linkDirectionalArrowRelPos(0.92)
   .linkDirectionalArrowColor(function(l){return LK.derive})
   .cooldownTicks(G3REDUCED?1:100)
   .d3VelocityDecay(0.32)
   .onNodeHover(_g3hover(el,'grab'))
   .onNodeClick(onclick).width(el.clientWidth).height(gh);
  try{document.getElementById('g3wrap').classList.add('g3-ready')}catch(e){}
  try{if(_g3.cameraPosition){var dist=Math.max(220,Math.min(520,40+Math.sqrt(g.nodes.length)*28));_g3.cameraPosition({x:dist*0.35,y:dist*0.22,z:dist},{x:0,y:0,z:0},G3REDUCED?0:1100)}}catch(e){}
 }
_g3keyboard(el,g.nodes,onclick);
if(flat&&_g3.zoomToFit){const graphInstance=_g3;setTimeout(function(){try{if(_g3===graphInstance)graphInstance.zoomToFit(G3REDUCED?0:400,48)}catch(e){}},G3REDUCED?0:700)}
 stats.textContent='Nút: '+d.nodes.length+' · Liên kết: '+d.links.length+' · nguồn/tri thức/RAG: '+d.counts.raw+'/'+d.counts.dp+'/'+d.counts.rc+' · '+(d.zone||'tất cả vùng')+(d.query?(' · từ khoá: '+d.query):'')+' · '+d.elapsed_ms+' ms'+(document.getElementById('g3cluster').checked?' · nhóm theo vùng':'');
}
async function _g3poll(){if(!_g3)return;try{const d=await _g3fetch();if(!d.ok)return;const sig=d.nodes.length+':'+d.links.length;
 if(d.max_raw_id!==_g3max||sig!==_g3sig){_g3max=d.max_raw_id;_g3sig=sig;const g=_g3prep(d);_g3.graphData({nodes:g.nodes,links:g.links});_g3keyboard(document.getElementById('g3d'),g.nodes,_g3click(g.adj));
  document.getElementById('g3stats').textContent='Nút: '+d.nodes.length+' · Liên kết: '+d.links.length+' · trực tiếp '+new Date().toLocaleTimeString();}}catch(e){}}
function g3Live(){if(_g3timer){clearInterval(_g3timer);_g3timer=null}if(document.getElementById('g3live').checked)_g3timer=setInterval(_g3poll,5000)}
function g3Clear(){if(_g3timer){clearInterval(_g3timer);_g3timer=null;document.getElementById('g3live').checked=false}
 if(_g3){try{if(_g3._destructor)_g3._destructor()}catch(e){}_g3=null}
 _g3nodes=[];_g3index=-1;_g3activate=null;
 const gd=document.getElementById('g3d');gd.innerHTML='';gd.onkeydown=null;gd.classList.remove('is-node-hovered');gd.setAttribute('aria-label',G3BASELABEL);
 var _gw=document.getElementById('g3wrap');_gw.style.display='none';try{_gw.classList.remove('g3-ready')}catch(e){};document.getElementById('g3stats').textContent='';const dt=document.getElementById('g3detail');dt.style.display='none';dt.innerHTML=''}

/* Ask is Librarian retrieval plus an explicit QNight/QSleep inference slot. */
async function loadAskRoute(){
 const target=document.getElementById('askTarget').value;
 const be=document.getElementById('askBackend').value;
 const summary=document.getElementById('askRouteSummary');
 const d=await post('/qnight_backend',{target:target});
 if(!d.ok){summary.textContent='FAIL '+(d.error_name||d.error||'route');return}
 const configured=d.backend||'?';const model=d.model_id||d.cc_model||'?';
 summary.textContent=target.toUpperCase()+' / '+(be==='auto'?configured:be)+' / '+model;
}
async function doAsk(){if(!ToolQWorkbench.methods.validateFields(['askQ','askK']))return;const q=document.getElementById('askQ').value.trim();if(!q){const st=document.getElementById('askStatus');st.textContent='Hay nhap cau hoi.';document.getElementById('askQ').focus();return}
 const btn=document.getElementById('askBtn');const st=document.getElementById('askStatus');
 const target=document.getElementById('askTarget').value;const be=document.getElementById('askBackend').value;
 btn.disabled=true;btn.textContent='Thinking...';st.textContent='Thu thu dang pre_search; model tra loi: '+target.toUpperCase()+' / '+be;
 document.getElementById('askOut').style.display='none';
 try{
  const p={question:q,agent_id:'ui',top_k:Number(document.getElementById('askK').value)||6,model_target:target,backend:be};
  const z=document.getElementById('askZone').value;if(z)p.zone=z;
  const d=await post('/ask',p);
  if(!d.ok){st.innerHTML='<span class="qw">FAIL: '+esc(d.error_name||'')+' &mdash; '+esc(d.error||'')+'</span>'+(d.hint?('<br><span class="muted">'+esc(d.hint)+'</span>'):'');return}
  if(d.result==='no_context'){st.textContent=d.note||'no context';return}
  document.getElementById('askOut').style.display='block';
  document.getElementById('askAnswer').textContent=d.answer;
  const src=(d.sources||[]).map(function(s){return '<span class="badge source-chip" title="'+esc(s.snippet||'')+'">['+s.n+'] '+esc(String(s.snippet||'').slice(0,44))+'...'+(s.zone?(' / '+esc(s.zone)):'')+'</span>'}).join('');
  document.getElementById('askSources').innerHTML=src?('<div class="muted source-label">Nguon ('+d.sources.length+')</div>'+src):'';
  st.textContent='Thu thu/pre_search / '+String(d.model_target||target).toUpperCase()+' / '+(d.backend||be)+' / '+(d.model||'?')+' / '+d.elapsed_ms+'ms'+(d.usage&&d.usage.total_tokens?(' / '+d.usage.total_tokens+' tokens'):'');
 }catch(e){st.innerHTML='<span class="qw">Error: '+esc(e.message)+'</span>'}
 finally{btn.disabled=false;btn.textContent='Ask'}}

/* Legacy Mermaid graph removed: g3Render provides both 2D and 3D modes. */
;async function checkServers(){
 let payload={ok:false,services:{}};
 try{const r=await fetch('/service_health',{method:'GET',cache:'no-cache'});payload=await r.json()}catch(e){payload={ok:false,error:String((e&&e.message)||e||'unreachable'),services:{}}}
 const services=[['srv-8088','qwen','Qwen'],['srv-8089','bge','bge-m3'],['srv-8090','qgen','Gen API/CLI'],['srv-8082','api','Q API'],['srv-8093','reranker','Reranker']];
 for(const item of services){const el=document.getElementById(item[0]);if(!el)continue;const service=(payload.services||{})[item[1]]||{};const state=service.ok?'up':'down';const dot=el.querySelector('.srv-dot');if(dot)dot.textContent='*';el.className='srv '+state;el.title=item[2]+': '+state+(service.error?' ('+service.error+')':'')}
 document.getElementById('srv-update').textContent='Cập nhật lúc '+new Date().toLocaleTimeString();
}
async function loadZones(){
 try{
  const r=await getJson('/ui/zones');
  const tbody=document.querySelector('#zoneTable tbody');
  if(!r.ok){
   tbody.innerHTML='<tr><td colspan="6" class="qw">STALE: '+esc(r.error||'zone load failed')+'</td></tr>';
  }else{
   const zones=r.zones||[];
   tbody.innerHTML=zones.map(function(z){
    const subs=(z.subzones||[]).map(function(s){return '<span class="badge">'+esc(s)+'</span>';}).join(' ');
    const auto=z.auto_update?'<span class="badge qs">ON</span>':'<span class="badge">off</span>';
    const builtIn=['Z1','Z2','Z3','Z4'].indexOf(z.name)>=0;
    return '<tr><td title="'+esc(z.name)+'"><b>'+esc(z.name)+'</b></td><td title="'+esc(z.description||'-')+'">'+esc(z.description||'-')+'</td><td title="'+esc((z.subzones||[]).join(', '))+'">'+subs+'</td><td>'+auto+'</td><td>'+esc(z.rank)+'</td><td><button class="btn btn-xs btn-warn" data-zone="'+esc(z.name)+'" onclick="clearZone(this.dataset.zone)">Clear</button>'+(builtIn?'':' <button class="btn btn-xs btn-danger" data-zone="'+esc(z.name)+'" onclick="delZone(this.dataset.zone)">Delete</button>')+'</td></tr>';
   }).join('');
   const allOpts='<option value="">all zones</option>'+zones.map(function(z){return '<option value="'+esc(z.name)+'">'+esc(z.name)+'</option>';}).join('');
   const zoneOpts='<option value="">Select zone...</option>'+zones.map(function(z){return '<option value="'+esc(z.name)+'">'+esc(z.name)+'</option>';}).join('');
   function refreshSelect(id,html){
    const el=document.getElementById(id);if(!el)return;
    const current=el.value;el.innerHTML=html;
    if(Array.from(el.options).some(function(o){return o.value===current;}))el.value=current;
   }
   ['fZone','distZone','g3zone','askZone'].forEach(function(id){refreshSelect(id,allOpts);});
   ['igZone','wZone'].forEach(function(id){refreshSelect(id,zoneOpts);});
  }
 }catch(e){
  document.querySelector('#zoneTable tbody').innerHTML='<tr><td colspan="6" class="qw">STALE: '+esc(e.message||e)+'</td></tr>';
 }
 try{
  const w=await getJson('/ui/watched');
  const tbody=document.querySelector('#watchTable tbody');
  if(!w.ok){
   tbody.innerHTML='<tr><td colspan="5" class="qw">STALE: '+esc(w.error||'watch load failed')+'</td></tr>';
  }else{
   tbody.innerHTML=(w.folders||[]).map(function(f){
    return '<tr><td title="'+esc(f.zone)+'">'+esc(f.zone)+'</td><td title="'+esc(f.subzone||'-')+'">'+esc(f.subzone||'-')+'</td><td title="'+esc(f.path)+'">'+esc(f.path)+'</td><td>'+(f.recursive?'Y':'-')+'</td><td>'+esc(f.auto_delete_after_hours||'-')+'</td></tr>';
   }).join('');
  }
 }catch(e){
  document.querySelector('#watchTable tbody').innerHTML='<tr><td colspan="5" class="qw">STALE: '+esc(e.message||e)+'</td></tr>';
 }
}
function showZoneResult(id,d){const el=document.getElementById(id);el.textContent=d.ok?('ok: '+JSON.stringify(d)):('FAIL: '+(d.error||JSON.stringify(d)));el.className=d.ok?'muted':'qw';}
async function createZone(){if(!ToolQWorkbench.methods.validateFields(['zName','zRank']))return;const body={name:document.getElementById('zName').value.trim(),description:document.getElementById('zDesc').value.trim(),subzones:document.getElementById('zSub').value.split(',').map(function(s){return s.trim();}).filter(Boolean),rank:parseInt(document.getElementById('zRank').value||'9'),auto_update:document.getElementById('zAuto').checked};const d=await post('/zone/create',body);showZoneResult('createResult',d);if(d.ok){loadZones();loadBrowse();document.getElementById('zName').value='';document.getElementById('zDesc').value='';document.getElementById('zSub').value='';}}
async function watchFolder(){if(!ToolQWorkbench.methods.validateFields(['wZone','wPath','wTtl']))return;const ttl=document.getElementById('wTtl').value.trim();const body={name:document.getElementById('wZone').value,path:document.getElementById('wPath').value.trim(),subzone:document.getElementById('wSub').value.trim()||null,recursive:document.getElementById('wRec').checked,auto_delete_after_hours:ttl?parseInt(ttl):null};const d=await post('/zone/watch',body);showZoneResult('watchResult',d);if(d.ok){loadZones();document.getElementById('wPath').value='';document.getElementById('wSub').value='';}}
async function clearZone(name){if(!confirm('Clear all data in zone '+name+'? (soft-delete raw_turns + cascade)'))return;const d=await post('/clear_zone',{zone:name});showZoneResult('zoneResult',d);if(d.ok)loadBrowse();}
async function delZone(name){
 if(!confirm('Delete zone '+name+'? Cancel keeps the zone.'))return;
 const purge=confirm('Also purge data in '+name+'? OK=purge data / Cancel=keep data.');
 const d=await post('/zone/delete',{name:name,purge_data:purge});
 showZoneResult('zoneResult',d);
 if(d.ok){loadZones();loadBrowse();}
}
// Keyboard: Enter submits primary action of the focused control
document.getElementById('q').addEventListener('keydown',function(e){if(e.key==='Enter'){e.preventDefault();doPre();}});
document.getElementById('askQ').addEventListener('keydown',function(e){if(e.key==='Enter'&&!e.shiftKey){e.preventDefault();doAsk();}});
document.getElementById('fpQuery').addEventListener('keydown',function(e){if(e.key==='Enter'){e.preventDefault();filterPreview();}});

/* === panel layout controller 2026-07-14 === */
var Q_UI_PREF_KEY='toolq_ui_panel_prefs_v1';
function qUiLoadPrefs(){try{return JSON.parse(localStorage.getItem(Q_UI_PREF_KEY)||'{}')||{}}catch(e){return {}}}
function qUiSavePrefs(p){try{localStorage.setItem(Q_UI_PREF_KEY,JSON.stringify(p))}catch(e){}}
function qUiEnhanceCards(){
  var prefs=qUiLoadPrefs();
  var cards=document.querySelectorAll('section.card[data-panel]');
  cards.forEach(function(card){
    if(card.dataset.enhanced==='1')return;
    card.dataset.enhanced='1';
    var pid=card.getAttribute('data-panel');
    var h2=card.querySelector(':scope > h2');
    if(!h2)return;
    var head=document.createElement('div');
    head.className='card-head';
    var btn=document.createElement('button');
    btn.type='button';
    btn.className='card-toggle';
    btn.setAttribute('aria-label','Toggle panel');
    btn.title='Show/hide panel content';
    card.insertBefore(head, h2);
    head.appendChild(btn);
    head.appendChild(h2);
    var body=document.createElement('div');
    body.className='card-body';
    var node=head.nextSibling;
    while(node){
      var next=node.nextSibling;
      body.appendChild(node);
      node=next;
    }
    card.appendChild(body);
    var grip=document.createElement('div');
    grip.className='card-h-grip';
    grip.title='Keo chinh chieu cao panel';
    card.appendChild(grip);
    var st=(prefs.panels&&prefs.panels[pid])||{};
    function applyCollapsed(c){
      if(c){card.classList.add('collapsed');btn.textContent='\u25B8';}
      else{card.classList.remove('collapsed');btn.textContent='\u25BE';}
    }
    applyCollapsed(!!st.collapsed);
    if(st.height&&st.height>80){
      card.classList.add('has-height');
      body.style.maxHeight=st.height+'px';
    }
    btn.addEventListener('click',function(e){
      e.preventDefault();e.stopPropagation();
      var now=!card.classList.contains('collapsed');
      applyCollapsed(now);
      var p=qUiLoadPrefs();p.panels=p.panels||{};p.panels[pid]=p.panels[pid]||{};p.panels[pid].collapsed=now;qUiSavePrefs(p);
    });
    head.addEventListener('dblclick',function(e){
      if(e.target&&(e.target.tagName==='SELECT'||e.target.tagName==='BUTTON'||e.target.tagName==='INPUT'))return;
      btn.click();
    });
    (function(){
      var startY=0,startH=0,dragging=false;
      function onMove(ev){
        if(!dragging)return;
        var y=(ev.touches&&ev.touches[0]?ev.touches[0].clientY:ev.clientY);
        var nh=Math.max(80, Math.min(window.innerHeight*0.85, startH+(y-startY)));
        card.classList.add('has-height');
        body.style.maxHeight=nh+'px';
      }
      function onUp(ev){
        if(!dragging)return;
        dragging=false;
        grip.classList.remove('dragging');
        document.removeEventListener('mousemove',onMove);
        document.removeEventListener('mouseup',onUp);
        document.removeEventListener('touchmove',onMove);
        document.removeEventListener('touchend',onUp);
        var nh=parseInt(body.style.maxHeight,10);
        if(nh){var p=qUiLoadPrefs();p.panels=p.panels||{};p.panels[pid]=p.panels[pid]||{};p.panels[pid].height=nh;qUiSavePrefs(p);}
      }
      function onDown(ev){
        if(card.classList.contains('collapsed'))return;
        dragging=true;grip.classList.add('dragging');
        startY=(ev.touches&&ev.touches[0]?ev.touches[0].clientY:ev.clientY);
        startH=body.getBoundingClientRect().height || body.scrollHeight || 160;
        document.addEventListener('mousemove',onMove);
        document.addEventListener('mouseup',onUp);
        document.addEventListener('touchmove',onMove,{passive:false});
        document.addEventListener('touchend',onUp);
        ev.preventDefault();
      }
      grip.addEventListener('mousedown',onDown);
      grip.addEventListener('touchstart',onDown,{passive:false});
    })();
  });
  var root=document.getElementById('layoutRoot');
  if(root){
    if(prefs.sideW&&prefs.sideW>=220&&prefs.sideW<=720){root.style.setProperty('--side-w',prefs.sideW+'px');}
    if(prefs.sideHidden){root.classList.add('side-hidden');var b=document.getElementById('btnToggleSide');if(b)b.textContent='Show side';}
  }
}
function qUiWireChrome(){
  var root=document.getElementById('layoutRoot');
  var resizer=document.getElementById('colResizer');
  var btnSide=document.getElementById('btnToggleSide');
  var btnCol=document.getElementById('btnCollapseAll');
  var btnExp=document.getElementById('btnExpandAll');
  var btnRst=document.getElementById('btnResetPanels');
  if(btnSide){btnSide.onclick=function(){
    if(!root)return;
    var hide=!root.classList.contains('side-hidden');
    root.classList.toggle('side-hidden',hide);
    btnSide.textContent=hide?'Show side':'Hide side';
    var p=qUiLoadPrefs();p.sideHidden=hide;qUiSavePrefs(p);
  };}
  function setAll(collapsed){
    var p=qUiLoadPrefs();p.panels=p.panels||{};
    document.querySelectorAll('section.card[data-panel]').forEach(function(card){
      var pid=card.getAttribute('data-panel');
      var btn=card.querySelector('.card-toggle');
      if(collapsed){card.classList.add('collapsed');if(btn)btn.textContent='\u25B8';}
      else{card.classList.remove('collapsed');if(btn)btn.textContent='\u25BE';}
      p.panels[pid]=p.panels[pid]||{};p.panels[pid].collapsed=!!collapsed;
    });
    qUiSavePrefs(p);
  }
  if(btnCol)btnCol.onclick=function(){setAll(true)};
  if(btnExp)btnExp.onclick=function(){setAll(false)};
  if(btnRst)btnRst.onclick=function(){
    try{localStorage.removeItem(Q_UI_PREF_KEY);localStorage.setItem('toolq_ui_user_reset_v1','1')}catch(e){}
    if(root){root.classList.remove('side-hidden');root.style.setProperty('--side-w','360px');}
    document.querySelectorAll('section.card[data-panel]').forEach(function(card){
      card.classList.remove('collapsed','has-height');
      var body=card.querySelector('.card-body');if(body)body.style.maxHeight='';
      var btn=card.querySelector('.card-toggle');if(btn)btn.textContent='\u25BE';
    });
    if(btnSide)btnSide.textContent='Hide side';
  };
  if(resizer&&root){
    var dragging=false,startX=0,startW=0;
    function onMove(ev){
      if(!dragging)return;
      var x=(ev.touches&&ev.touches[0]?ev.touches[0].clientX:ev.clientX);
      var dx=startX-x;
      var nw=Math.max(220,Math.min(720,startW+dx));
      root.style.setProperty('--side-w',nw+'px');
    }
    function onUp(){
      if(!dragging)return;dragging=false;resizer.classList.remove('dragging');
      document.removeEventListener('mousemove',onMove);
      document.removeEventListener('mouseup',onUp);
      document.removeEventListener('touchmove',onMove);
      document.removeEventListener('touchend',onUp);
      var w=parseInt(getComputedStyle(root).getPropertyValue('--side-w'),10);
      if(w){var p=qUiLoadPrefs();p.sideW=w;qUiSavePrefs(p);}
    }
    function onDown(ev){
      if(root.classList.contains('side-hidden'))return;
      if(window.innerWidth<=980)return;
      dragging=true;resizer.classList.add('dragging');
      startX=(ev.touches&&ev.touches[0]?ev.touches[0].clientX:ev.clientX);
      startW=parseInt(getComputedStyle(root).getPropertyValue('--side-w'),10)||360;
      document.addEventListener('mousemove',onMove);
      document.addEventListener('mouseup',onUp);
      document.addEventListener('touchmove',onMove,{passive:false});
      document.addEventListener('touchend',onUp);
      ev.preventDefault();
    }
    resizer.addEventListener('mousedown',onDown);
    resizer.addEventListener('touchstart',onDown,{passive:false});
  }
}
function qUiApplyDefaultCollapsed(prefs){
  /* only seed when user has never set panel prefs */
  if(prefs.panels && Object.keys(prefs.panels).length) return prefs;
  var secondary=['graph3d','raws','filter','activity','gpu','qnight','addmem','ingest','igstatus','createzone','watched'];
  prefs.panels=prefs.panels||{};
  secondary.forEach(function(pid){prefs.panels[pid]=prefs.panels[pid]||{};prefs.panels[pid].collapsed=true;});
  return prefs;
}
function qUiBootPanels(){
  var prefs=qUiApplyDefaultCollapsed(qUiLoadPrefs());
  /* seed local so first paint matches; user reset still clears */
  if(!localStorage.getItem(Q_UI_PREF_KEY) && !localStorage.getItem('toolq_ui_user_reset_v1')){try{qUiSavePrefs(prefs)}catch(e){}}
  qUiEnhanceCards();
  qUiWireChrome();
}



qUiBootPanels();
checkServers();setInterval(checkServers,10000);

</script>
</body>
</html>'''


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
    bat = HOME / "qsleep" / name
    if not bat.exists():
        return {"ok": False, "result": "error", "error_name": "NOT_FOUND", "error": str(bat)}
    log = HOME / "qsleep" / "ledger" / "ops_bat.log"
    try:
        env = dict(_os.environ)
        env["CLM_PY"] = _sys.executable
        log.parent.mkdir(parents=True, exist_ok=True)
        with open(log, "ab") as fh:
            fh.write(f"\n=== {datetime.now(timezone.utc).isoformat()} {name} ===\n".encode())
            _sp.Popen(["cmd", "/c", str(bat)], cwd=str(HOME / "qsleep"), env=env,
                      stdout=fh, stderr=fh,
                      creationflags=getattr(_sp, "CREATE_NO_WINDOW", 0))
        return {"ok": True, "result": "ops", "launched": name,
                "log": str(log), "note": "output ghi vao ledger/ops_bat.log"}
    except Exception as exc:
        return {"ok": False, "result": "error", "error_name": "LAUNCH_FAILED", "error": str(exc)[:160]}



def _apply_log(line):
    try:
        p = HOME / "qsleep" / "ledger" / "apply.log"
        with open(p, "a", encoding="utf-8") as f:
            f.write("[%s] %s%s" % (datetime.now(timezone.utc).isoformat(), line, chr(10)))
    except Exception:
        pass



# === Zone management handlers (Feature 3: dynamic zones) ===

import re as _re_zone_name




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
        # STT-15: if a Content-Type is declared it must be JSON-ish. Absent
        # header stays lenient (legacy clients), but a wrong type fails clearly.
        ctype = clean_space(self.headers.get("Content-Type") or "").casefold()
        if ctype and "json" not in ctype:
            raise UnsupportedMediaTypeError(f"unsupported Content-Type {ctype!r}; expected application/json")
        length = int(self.headers.get("Content-Length") or "0")
        # Vision query-time (2026-08-18): /ask passes the larger MAX_ASK_BODY_BYTES
        # so base64 images fit; every other route keeps the tight 256 KiB text cap.
        if length > max_bytes:
            raise PayloadTooLargeError("request body too large")
        if length <= 0:
            raise ValueError("missing JSON body")
        raw = self.rfile.read(length)
        parsed = json.loads(raw.decode("utf-8", errors="replace"))
        if not isinstance(parsed, dict):
            raise ValueError(f"JSON body must be an object, got {type(parsed).__name__}")
        return parsed

    _HOST_ALLOWED = {"127.0.0.1", "localhost", "::1"}

    def _host_ok(self) -> bool:
        # H3 fix (2026-07-12 stress-test): DNS-rebinding / cross-origin guard.
        # Server binds loopback only, but a malicious web page can still POST to it
        # via a DNS name rebinded to 127.0.0.1. Reject any request whose Host header
        # hostname is not loopback. Absent Host (HTTP/1.0 / internal) stays lenient.
        # Toggle off with CLM_HOST_GUARD=0.
        if os.environ.get("CLM_HOST_GUARD", "1").strip() == "0":
            return True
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
        url = f"http://127.0.0.1:{port}{path}"
        try:
            with urlrequest.urlopen(url, timeout=timeout) as response:
                raw = response.read(4096).decode("utf-8", errors="replace")
                status = response.status
            payload = json.loads(raw) if raw.strip() else {}
            models = payload.get("data") if isinstance(payload, dict) else None
            model = models[0].get("id", "") if isinstance(models, list) and models and isinstance(models[0], dict) else ""
            return {"ok": 200 <= status < 300, "status": status, "model": model, "url": url}
        except Exception as exc:
            return {"ok": False, "error": f"{type(exc).__name__}: {str(exc)[:120]}", "url": url}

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
                    "error": f"{type(exc).__name__}: {str(exc)[:120]}"}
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
            "upstream_ok": upstream_ok,
            "upstream_stale": upstream_stale,
            "upstream_last_check_ts": payload.get("upstream_last_check_ts"),
            "upstream_last_success_ts": payload.get("upstream_last_success_ts"),
            "upstream_error_class": payload.get("upstream_error_class"),
            # Sanitize: the gateway already returns a redacted upstream_last_error;
            # we additionally truncate defensively so a misbehaving upstream
            # cannot stuff a long blob into the tile.
            "upstream_last_error": (str(upstream_error)[:120] if upstream_error else None),
        }

    def _service_health(self) -> dict[str, Any]:
        api_health = handle_health()
        qwen_local = self._probe_local_service(8088, "/v1/models")
        bge_local = self._probe_local_service(8089, "/v1/models")
        reranker_local = self._probe_local_service(8093, "/v1/models")
        # For gateway-served services (qwen=8088 cloud drop-in, qgen=8090 gen
        # gateway) ALSO fetch the upstream verdict from the q_agent background
        # probe. A service tile is "ok" only when BOTH the local process is
        # alive AND the upstream provider is reachable. If the local probe
        # failed we do not even ask the gateway (it is down).
        qgen_gw = self._probe_gateway_health(8090)
        qwen_tile: dict[str, Any] = dict(qwen_local)
        if qwen_local.get("ok"):
            # When the local port serves /v1/models (local Qwen OR cloud gateway),
            # only the cloud gateway also exposes /health with upstream_ok. Probe
            # it: if /health answers with a parsed payload, prefer its verdict;
            # otherwise treat upstream as unknown (legacy local Qwen) so we do
            # NOT flash a red tile on a healthy local server.
            qwen_gw = self._probe_gateway_health(8088)
            if qwen_gw.get("local_ok"):
                qwen_tile.update({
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
        return {"ok": True, "services": {
            "api": {"ok": bool(api_health.get("ok")), "status": 200 if api_health.get("ok") else 503},
            "qwen": qwen_tile,
            "bge": bge_local,
            "qgen": qgen_tile,
            "reranker": reranker_local,
        }}

    def _serve_ui_v7(self) -> None:
        """Serve newest Qwen_html_*.html (UI v7) — shared by /, /ui, /ui/v7."""
        ui_v7_root = Path(__file__).resolve().parent.parent / "UI"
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
        self._write_response(200, ui_v7_html, "text/html; charset=utf-8", {"Cache-Control": "no-cache"})

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        if not self._host_ok():
            self._send(403, {
                "ok": False,
                "error": "forbidden host (loopback only)",
                "error_name": "HOST_NOT_ALLOWED",
            })
            return
        asset = {
            "/assets/toolq-ui/tokens.css": ("tokens.css", "text/css; charset=utf-8"),
            "/assets/toolq-ui/workbench.css": ("workbench.css", "text/css; charset=utf-8"),
            "/assets/toolq-ui/workbench.js": ("workbench.js", "application/javascript; charset=utf-8"),
        }.get(path)
        if asset:
            file_name, content_type = asset
            try:
                raw = (_UI_ASSET_ROOT / file_name).read_bytes()
            except FileNotFoundError:
                self._send(404, {"ok": False, "error": "UI asset not found", "error_name": "UI_ASSET_NOT_FOUND"})
                return
            self._write_response(200, raw, content_type, {"Cache-Control": "no-cache"})
            return
        if path in ("/", "/ui", "/ui/v7"):
            self._serve_ui_v7()
            return
        if path == "/dashboard":
            self._send_html(200, _BROWSE_HTML)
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
        if path in ("/ingest_status", "/api/ingest_status"):
            from urllib.parse import parse_qs
            qs = parse_qs(urlparse(self.path).query)
            body = {"job_id": (qs.get("job_id", [""])[0]).strip()}
            self._send(200, handle_ingest_status(body))
            return
        if path in ("/zone/list", "/api/zone/list"):
            self._send(200, handle_zone_list({}))
            return
        self._send(404, {"ok": False, "error": "not_found"})

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        if not self._host_ok():
            self._send(403, {"ok": False, "error": "forbidden host (loopback only)",
                             "error_name": "HOST_NOT_ALLOWED"})
            return
        try:
            # /ask can carry base64 images (vision query-time) → larger body cap.
            _max_body = MAX_ASK_BODY_BYTES if path in ("/ask", "/api/ask") else MAX_BODY_BYTES
            body = self._read_json(_max_body)
            if path in ("/pre_search", "/api/pre_search"):
                touch_interactive_gate("pre_search")
                self._send(200, handle_pre_search(body))
                return
            if path in ("/query", "/api/query"):
                touch_interactive_gate("query")
                self._send(200, handle_query(body))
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
            if path in ("/ask", "/api/ask"):
                touch_interactive_gate("ask")
                self._send(200, handle_ask(body))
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
                self._send(200, handle_qagent_save(body))
                return
            if path in ("/qagent_probe", "/api/qagent_probe"):
                self._send(200, handle_qagent_probe(body))
                return
            if path in ("/qagent_mode", "/api/qagent_mode"):
                self._send(200, handle_qagent_mode(body))
                return
            if path in ("/qnight_backend", "/api/qnight_backend"):
                self._send(200, handle_qnight_backend(body))
                return
            if path in ("/review_ingest", "/api/review_ingest"):
                self._send(200, handle_review_ingest(body))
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
                self._send(200, handle_qjobs_pause(body))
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
            elif isinstance(exc, (ValueError, KeyError, TypeError)):
                status = 400
                public_error = str(exc)
            else:
                status = 500
                public_error = "internal_server_error"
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
        log_event({"kind": "access", "client": self.client_address[0], "message": fmt % args})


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
    with connect() as conn:
        conn.execute("PRAGMA busy_timeout=30000")
        schema_ready = _api_schema_ready(conn)
        status = "ready"
        if not schema_ready:
            ensure_api_tables(conn)
            ensure_filter_schema(conn)
            schema_ready = _api_schema_ready(conn)
            if not schema_ready:
                raise RuntimeError("database schema remains incomplete after migration")
            status = "migrated"
        try:
            refresh_rule_bridge(conn)
        except sqlite3.OperationalError as exc:
            conn.rollback()
            if "locked" not in str(exc).casefold() or not schema_ready:
                raise
            status = "migration_deferred"
            log_event({
                "kind": "startup_migration_deferred",
                "error_name": type(exc).__name__,
                "reason": "database_locked",
            })
        subzone_taxonomy(conn)
    return status


class ToolQHTTPServer(ThreadingHTTPServer):
    # TCPServer defaults to a backlog of five, which rejects normal short bursts
    # before worker threads can accept them.
    request_queue_size = 128
    daemon_threads = True
    allow_reuse_address = True


def main() -> int:
    database_status = _prepare_startup_database()
    httpd = ToolQHTTPServer((DEFAULT_HOST, DEFAULT_PORT), Handler)
    print(
        f"clm-librarian-api listening on http://{DEFAULT_HOST}:{DEFAULT_PORT} "
        f"database={database_status}",
        flush=True,
    )
    httpd.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
