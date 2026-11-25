from __future__ import annotations

import math
import os
import re
import sys
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[2])
DB_PATH = Path(os.environ.get("CLM_LIBRARIAN_DB", str(HOME / "librarian.db")))
SOURCE_BIN_PATH = str(Path(__file__).resolve().parent.parent)
BIN_PATH = str(Path(__file__).resolve().parent.parent)
LOG_PATH = HOME / "logs" / "librarian-api.jsonl"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = int(os.environ.get("CLM_LIBRARIAN_API_PORT", "8082"))
MAX_BODY_BYTES = 256 * 1024
# Vision query-time (2026-08-18): /ask may carry base64 images alongside the
# question. A 4-image turn (_ASK_MAX_IMAGES) at ~1MB each base64 needs headroom
# well above the 256 KiB text cap, so /ask uses this larger ceiling instead.
MAX_ASK_BODY_BYTES = int(os.environ.get("CLM_ASK_MAX_BODY_BYTES", str(16 * 1024 * 1024)))
MAX_QUERY_CHARS = 8192
DEFAULT_TOP_K = 5
WEAK_HIT_SCORE_THRESHOLD = float(os.environ.get("CLM_LIBRARIAN_WEAK_HIT_SCORE_THRESHOLD", "0.35"))
GATEKEEPER_TIMEOUT_SEC = float(os.environ.get("CLM_LIBRARIAN_GATEKEEPER_TIMEOUT_SEC", "8"))
GATEKEEPER_MAX_CHARS = 6000

# --- STT-31: centralized score thresholds / constants (behavior-preserving) ---
# Vector cosine cutoff and mood boost used in vector_query().
VECTOR_SCORE_MIN = float(os.environ.get("CLM_LIBRARIAN_VECTOR_SCORE_MIN", "0.12"))
VECTOR_ANGRY_BOOST = 1.35
# schema_hint_fast_path() heuristic scoring.
SCHEMA_HINT_BASE_SCORE = 0.65
SCHEMA_HINT_TERM_BONUS = 0.08
SCHEMA_HINT_TOOLS_BONUS = 0.12
SCHEMA_HINT_PAYLOAD_BONUS = 0.08
# lexical_score() denominator floor and angry-mood bonus.
LEXICAL_MIN_DENOM = 3
ANGRY_LEXICAL_BONUS = 0.05

# ── A_Q Phase 4 (2026-07-05): Step 19 BM25 shadow + Step 20 graph pre_search ─
def _env_float(name: str, default: str, min_value: float | None = None) -> float:
    """Safe env float parse — malformed values fall back to the default
    instead of crashing the whole server at import time (P4 SUSPECT-1).
    P4 verify fix (STT-2/3/5/12): reject negative / non-finite values and
    log the fallback to stderr (import-time safe; log_event is defined later)."""
    try:
        v = float(os.environ.get(name, default))
    except ValueError:
        sys.stderr.write(f"[clm_librarian] env_parse_fallback name={name} default={default} (ValueError)\n")
        return float(default)
    if not math.isfinite(v) or (min_value is not None and v < min_value):
        sys.stderr.write(f"[clm_librarian] env_parse_fallback name={name} default={default} (invalid value {v!r})\n")
        return float(default)
    return v


# Step 19: field-weighted bm25() column weights (chunk_text, subject, subtopic,
# tags). Shadow flag CLM_BM25_WEIGHTED is read lazily in bm25_weighted_enabled().
# P4 verify fix: weights must be non-negative (STT-2/3).
BM25_WEIGHT_CHUNK_TEXT = _env_float("CLM_BM25_W_CHUNK_TEXT", "2.0", min_value=0.0)
BM25_WEIGHT_SUBJECT = _env_float("CLM_BM25_W_SUBJECT", "3.0", min_value=0.0)
BM25_WEIGHT_SUBTOPIC = _env_float("CLM_BM25_W_SUBTOPIC", "1.5", min_value=0.0)
BM25_WEIGHT_TAGS = _env_float("CLM_BM25_W_TAGS", "0.5", min_value=0.0)
# Step 20: graph-aware retrieval (advisory 4th strategy, fail-open).
# Flag CLM_GRAPH_PRESEARCH is read lazily in graph_presearch_enabled().
# P4 verify fix: timeout must be > 0 (STT-5); max_hits must be >= 0.
GRAPH_PRESEARCH_TIMEOUT_S = _env_float("CLM_GRAPH_PRESEARCH_TIMEOUT_S", "0.5", min_value=0.001)
GRAPH_PRESEARCH_MAX_HITS = int(_env_float("CLM_GRAPH_PRESEARCH_MAX_HITS", "5", min_value=0.0))
GRAPH_PRESEARCH_MAX_TERMS = 2
GRAPH_PRESEARCH_MIN_TERM_LEN = 4
# Actor / agent_id preview-log truncation width (STT-22).
ACTOR_MAX_CHARS = 120
# Sprint 2 (2026-10-09): log_event timeout — audit path must not block requests.
LOG_EVENT_TIMEOUT_MS = _env_float("CLM_LOG_EVENT_TIMEOUT_MS", "2000", min_value=0)
# STT-20/21: rule-bridge refresh controls (defaults preserve old behavior).
RULE_BRIDGE_REFRESH = os.environ.get("CLM_RULE_BRIDGE_REFRESH", "1") not in ("0", "false", "False")
RULE_BRIDGE_REFRESH_INTERVAL_SEC = float(os.environ.get("CLM_RULE_BRIDGE_REFRESH_INTERVAL_SEC", "0"))
DEFAULT_PROJECT_A_ROOT = r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\8. ToolA\project-orchestrator"
SEARCH_ACTION_RE = re.compile(
    r"(search|scan|fetch|grep|rg|history|lookup|look\s*up|find|check|list|get|locate|show|dump|read|investigat|council|worker|browser|web|query|"
    r"tìm|tim|kiếm|kiem|truy\s*vấn|truy\s*van|tra\s*cứu|tra\s*cuu|xem|đọc|doc|liệt\s*kê|liet\s*ke|"
    r"mới\s*nhất|moi\s*nhat|session|response|history|log|file|dữ\s*liệu|du\s*lieu)",
    re.I,
)
QUERY_STOPWORDS = {
    "search", "scan", "fetch", "web", "read", "query", "lookup", "history", "today",
    "tomorrow", "yesterday", "please", "help", "find", "check", "the", "and", "for",
    "with", "this", "that", "tôi", "anh", "user", "prompt",
    # Natural-language framing words must not outrank the subject terms. These
    # occur in ToolQ's Vietnamese query templates and previously consumed most
    # of the 12-term lexical budget, collapsing fill_blank recall to zero.
    "muốn", "tìm", "hiểu", "về", "có", "ghi", "chú", "hay", "phân", "tích", "gì", "không",
    "muon", "tim", "hieu", "ve", "co", "chu", "phan", "tich", "gi", "khong",
    "vấn", "đề", "liên", "quan", "đến", "đã", "được", "giải", "quyết", "chưa", "và", "kết",
    "van", "de", "lien", "den", "da", "duoc", "giai", "quyet", "chua", "va", "ket",
    "quả", "ra", "sao", "lỗi", "phát", "hiện", "từ", "khi", "nào", "ai", "là", "người", "xử", "lý",
    "qua", "loi", "phat", "hien", "tu", "nao", "la", "nguoi", "xu", "ly",
    "cho", "xem", "những", "gần", "đây", "đang", "gặp", "tóm", "tắt", "tình", "hình", "dự", "án",
    "nhung", "gan", "day", "dang", "gap", "tom", "tat", "tinh", "hinh", "du", "an",
    "cập", "nhật", "trọng", "nhất", "cap", "nhat", "trong",
}
GREETING_RE = re.compile(r"^(hi|hello|hey|xin\s*ch[aà]o|ch[aà]o|ok|thanks|c[aả]m\s*ơn)[\s,!.?]*", re.I)
GENERIC_CODE_TERMS = {
    "bytes", "byte", "str", "string", "object", "json", "data", "file", "true", "false", "none", "null",
}
NEGATION_QUERY_RE = re.compile(
    r"\b(not|never|isn['’]?t|aren['’]?t|wasn['’]?t|don['’]?t|doesn['’]?t|didn['’]?t|"
    r"won['’]?t|can['’]?t|couldn['’]?t|shouldn['’]?t|wouldn['’]?t|haven['’]?t|hasn['’]?t|"
    r"kh[oô]ng|khong|ko|k[oô]|ch[uư]a|chua|đừng|chớ)\b|"
    r"kh[oô]ng\s+ph[aả]i|khong\s+phai|đừng\s+c[oó]",
    re.I,
)
# S17 (B-A7, DR S17-DR-20261125-01 + amendments A1 §10 / A2 §11): narrowed
# negation pattern behind CLM_ASKFIX_S17 (default off = legacy byte-identical).
# Excludes answer-seeking intent markers (whole-word, incl. untoned ASCII, the
# "không thấy/tìm được" complaint, thế nào/xử lý, and the precise English
# what+negated-auxiliary interrogative) and Sino-Vietnamese compounds of
# "không" (không gian/khí/quân/phận/trung/bào/kích/chỉ, hàng không). A1/A2:
# verb markers carry fixed-width refusal-imperative lookbehinds (đừng/chớ/
# được, don't/do not/never/ever) so imperative refusals ("đừng sửa file này",
# "chớ xử lý X", "don't ever fix X") stay flagged while inability complaints
# ("không sửa được X") stay exempt. A2: negation_gate collapses whitespace on
# the ON path so the fixed-width lookbehinds survive double spaces. Legacy
# above is UNCHANGED; negation_gate selects the pattern per call.
_S17_INTENT = (
    r"(?:\btại\s+sao\b|\bvì\s+sao\b|\blàm\s+sao\b|\blàm\s+thế\s+nào\b|"
    r"\btai\s+sao\b|\bvi\s+sao\b|\blam\s+sao\b|\blam\s+the\s+nao\b|"
    r"\bcách\b|\bcach\b|"
    r"(?<!đừng )(?<!chớ )(?<!được )hướng\s+dẫn\b|"
    r"(?<!đừng )(?<!chớ )(?<!được )huong\s+dan\b|"
    r"(?<!đừng )(?<!chớ )(?<!được )khắc\s+phục\b|(?<!đừng )(?<!chớ )khac\s+phuc\b|"
    r"(?<!đừng )(?<!chớ )(?<!được )sửa\b|"
    r"(?<!đừng )(?<!chớ )(?<!được )(?<!duoc )sua\b|"
    r"\bhow\b|\bwhy\b|"
    r"(?<!don't )(?<!don’t )(?<!do not )(?<!never )(?<!ever )fix\b|"
    r"\bthế\s+nào\b|\bthe\s+nao\b|"
    r"(?<!đừng )(?<!chớ )(?<!được )xử\s+lý\b|(?<!đừng )(?<!chớ )(?<!được )xu\s+ly\b|"
    r"\bwhat\s+(?:isn['’]?t|is\s+not|doesn['’]?t|does\s+not|won['’]?t|will\s+not|"
    r"can['’]?t|cannot|couldn['’]?t|shouldn['’]?t|hasn['’]?t|haven['’]?t|"
    r"aren['’]?t|wasn['’]?t|didn['’]?t)\b|"
    r"\b(?:kh[oô]ng|khong|ko|k[oô])\s+(?:thấy|tìm\s+được|tim\s+duoc)\b)"
)
_S17_COMP = r"(?:gian|khí|quân|phận|trung|bào|kích|chỉ|khi|quan|phan|bao|kich|chi)"
_S17_STEMS = (
    r"\b(?:not|never|isn['’]?t|aren['’]?t|wasn['’]?t|don['’]?t|doesn['’]?t|didn['’]?t|"
    r"won['’]?t|can['’]?t|couldn['’]?t|shouldn['’]?t|wouldn['’]?t|haven['’]?t|hasn['’]?t|"
    r"ko|k[oô]|ch[uư]a|chua|đừng|chớ)\b"
    r"|(?<!hàng )kh[oô]ng(?!\s+" + _S17_COMP + r")\b"
    r"|khong(?!\s+" + _S17_COMP + r")\b"
    r"|kh[oô]ng\s+ph[aả]i|khong\s+phai|đừng\s+c[oó]"
)
NEGATION_QUERY_RE_S17 = re.compile(
    r"^(?!.*" + _S17_INTENT + r").*?(?:" + _S17_STEMS + r")",
    re.I | re.S,
)
# STT-6: word-boundary anchored gate signals for local_librarian_gatekeeper.
# The broad SEARCH_ACTION_RE/DATA_NOUN_RE match substrings (e.g. "log" inside
# "login"/"logic", "read" inside "already"), over-triggering search. These
# require a *whole-word* search verb AND a whole-word data noun before the local
# gate may commit to "search", cutting false positives without losing recall.
GATE_VERB_RE = re.compile(
    r"\b(search|scan|fetch|grep|rg|history|lookup|look\s*up|find|locate|investigat\w*|"
    r"list|show|read|get|check|dump|query|"
    r"tìm|tim|kiếm|kiem|tra\s*cứu|tra\s*cuu|truy\s*vấn|truy\s*van|xem|đọc|doc|"
    r"liệt\s*kê|liet\s*ke|mới\s*nhất|moi\s*nhat)\b",
    re.I,
)
GATE_DATA_NOUN_RE = re.compile(
    r"\b(session|sessions|response|responses|history|log|logs|file|files|rule|rules|"
    r"protocol|context|memory|council|codex|claude|comc|clau|conversation|transcript|decision|"
    r"phiên|phien|trả\s*lời|tra\s*loi|lịch\s*sử|lich\s*su|dữ\s*liệu|du\s*lieu|quy\s*tắc|quy\s*tac)\b",
    re.I,
)
LOG_RETENTION_DAYS = 7

LOG_POLLING_ROUTES = {
    "/health",
    "/ops_progress",
    "/qjobs/status",
    "/ui/zones",
    "/ui/watched",
    "/ui/watchers",
}

def rotate_log_if_needed() -> None:
    if not LOG_PATH.exists():
        return
    from datetime import datetime, timedelta
    today = datetime.now().strftime("%Y-%m-%d")
    rotated = LOG_PATH.with_name(f"librarian-api-{today}.jsonl")
    if rotated.exists():
        return
    mtime = datetime.fromtimestamp(LOG_PATH.stat().st_mtime)
    if mtime.strftime("%Y-%m-%d") == today:
        return
    old_date = mtime.strftime("%Y-%m-%d")
    old_name = LOG_PATH.with_name(f"librarian-api-{old_date}.jsonl")
    if old_name.exists():
        return
    try:
        LOG_PATH.rename(old_name)
        cutoff = datetime.now() - timedelta(days=LOG_RETENTION_DAYS)
        for f in LOG_PATH.parent.glob("librarian-api-*.jsonl"):
            try:
                if f.stat().st_mtime < cutoff.timestamp():
                    f.unlink()
            except OSError:
                pass
    except OSError:
        pass

def is_polling_route(route: str) -> bool:
    return route in LOG_POLLING_ROUTES

LATEST_RESPONSE_RE = re.compile(
    r"(latest|newest|recent|mới\s*nhất|moi\s*nhat).{0,80}(response|assistant|trả\s*lời|tra\s*loi)|"
    r"(response|assistant|trả\s*lời|tra\s*loi).{0,80}(latest|newest|recent|mới\s*nhất|moi\s*nhat)",
    re.I,
)
SCHEMA_HINT_RE = re.compile(
    r"(schema[_\s-]*violation|payload_example|ca_next_action|unsupported\s+field|invalid\s+args?|"
    r"tool[_\s-]*schema|/api/tools|api/tools|tools/names|tool_schema)",
    re.I,
)