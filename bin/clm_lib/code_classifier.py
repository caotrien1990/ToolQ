"""clm_lib.code_classifier — D1 refined code/knowledge classifier.

Purpose
-------
D0 dry-run (``d0_classifier_dryrun.py``) exposed two dominant failure modes that
this module fixes:

1. **JSONL bias** — the D0 rule ``if ext == 'jsonl': return 'code_dump'`` forced
   every ``.jsonl`` session log into ``code_dump``, even when the record was
   ``source_type='session'`` and its ``assistant_response`` was prose
   (``RAG Solar System Rule Map``, ``CAN-020/021 sender spoofing fix``).
   Root cause: an extension shortcut evaluated BEFORE the content signal.
   D1 removes the shortcut: extension is a *prior*, content score decides.

2. **Frontmatter unknown** — ``--- name: ...\\ndescription: ... ---`` markdown
   YAML blocks did not trigger any code or prose pattern, so ~20.7% of D0
   records landed in ``unknown``. D1 detects a frontmatter block and routes
   ``*.md`` + frontmatter to ``knowledge`` (doc) and ``*.yaml/*.yml`` +
   frontmatter to ``knowledge`` (config-as-knowledge), unless the path is
   curated-allowlisted (then ``curated_allowlist`` still wins).

Design contract
---------------
``classify_record(...)`` returns a structured ``Classification`` with
``cls`` ∈ {code_dump, knowledge, curated_allowlist, unknown}, a human-readable
``reason``, the raw ``code_score``/``prose_score``, the inferred ``route``, the
detected ``ext``, and a ``frontmatter`` flag. Callers log/metric on ``reason``.

This module is **read-only** — it never touches the DB. Ingress policy lives in
``clm_folder_watcher`` (blocks at raw_turns INSERT time) and in
``clm_librarian_distill`` (blocks at raw_turns → distilled_points promotion).

Allowlist is layered (most specific first):
  1. Path allowlist (``ALLOWLIST_PATH_MARKERS``) + doc extension. The path is
     canonicalized lexically (separators collapsed, case folded, ``.``/``..``
     resolved without touching the filesystem) and matched on segment
     boundaries — ``/docs/`` matches ``docs/foo.md`` but not ``mydocs/foo.md``,
     and ``docs/../src/payload.md`` canonicalizes to ``src/payload.md`` and
     does NOT match. Lexical only; no symlink/filesystem resolution.
  2. Path-scoped extension override via ``CLM_CODE_ALLOW_EXT_PATH_SCOPED``
     (comma-sep, e.g. ``json,md``) — these extensions are treated as curated
     *only* when the path already hits the allowlist markers.
  3. Global extension override via ``CLM_CODE_ALLOW_EXT_GLOBAL`` (comma-sep) —
     these extensions are treated as curated regardless of path. Use with
     caution: a global override will silently promote e.g. all ``.json`` files
     to curated_allowlist even outside curated directories.
  4. Legacy ``CLM_CODE_ALLOW_EXT`` is honoured ONLY when
     ``CLM_CODE_ALLOW_EXT_LEGACY=1`` is set; otherwise it is ignored and a
     warning is logged. When legacy is enabled, it acts as a global override
     (pre-D1-fix behaviour). If both legacy and ``CLM_CODE_ALLOW_EXT_GLOBAL``
     are set, the union applies (global wins; legacy does NOT narrow it).
"""
from __future__ import annotations

import json
import logging
import os
import posixpath
import re
from dataclasses import dataclass

_log = logging.getLogger(__name__)

# -----------------------------------------------------------------------------
# Extension / path sets
# -----------------------------------------------------------------------------

#: Extensions that *tend* to be code (prior only — content can override).
CODE_EXT = {
    "py", "js", "ts", "jsx", "tsx", "java", "go", "rs", "rb", "php", "cs",
    "swift", "kt", "scala", "c", "cpp", "h", "hpp", "sh", "bat", "ps1",
    "html", "css", "scss", "vue", "xml", "log",
}

#: Structured-data extensions: content decides (JSONL log vs JSON config).
STRUCTURED_EXT = {"json", "jsonl", "yaml", "yml", "toml", "sql"}

#: Doc extensions: prose-lean.
DOC_EXT = {"md", "markdown", "txt", "rst", "adoc"}

#: Curated-path markers — files under these paths are operator-curated docs.
ALLOWLIST_PATH_MARKERS = (
    "/docs/", "/doc/", "/plan/", "/plans/", "/brief/", "/briefs/",
    "/context.md", "project_context.md", "project_map.md",
    "agents.md", "readme.md", "/rule/", "/spec/", "/design/",
    "/memory/", "/memories/",
)


# -----------------------------------------------------------------------------
# Signal patterns
# -----------------------------------------------------------------------------

CODE_SIG_PATTERNS = [
    r"^\s*(def |class |import |from \S+ import |function |const |let |var )",
    r"^\s*(public |private |protected |static |async |await )",
    r"^\s*<\?php",
    r"^\s*#include",
    r"^\s*package ",
    r"\{\s*\"[a-zA-Z_][\w-]*\"\s*:\s*",                # JSON-like key
    r"^\s*//|^/\*|^\s*\* ",                             # comment blocks
    r"^\s*#!/",                                         # shebang
    r"=\s*function|=>",                                 # JS funcs
    r"^\s*@(\w+)",                                      # decorator/annotation
    r"```(python|javascript|typescript|json|bash|sh|java|go|rust|c\+\+)",
    r"Traceback \(most recent call last\)",
    r"^\s*File \"[^\"]+\", line \d+",
    r";\s*$",                                            # trailing semicolons (C/JS/SQL)
]

PROSE_SIG_PATTERNS = [
    r"^[A-Z][a-z]+(\s+[a-z']+){4,}",    # long prose sentence (ASCII)
    r"^#+\s+\S",                         # markdown header
    r"^\s*[-*•]\s+\S",                   # bullet
    r"^\s*\d+\.\s+\S",                   # numbered list
    r"\b(là|và|của|cho|với|khi|nếu|để|được|cần|phải|trong|không)\b",  # VI stopwords
    r"\b(the|and|of|to|when|if|with|that|this|should|must|because)\b",
    r"[.!?]\s+[A-ZÀ-ỸĐ]",                # sentence boundary -> next-capital
]

_CODE_SIG = [re.compile(p, re.M) for p in CODE_SIG_PATTERNS]
_PROSE_SIG = [re.compile(p, re.M | re.I) for p in PROSE_SIG_PATTERNS]

#: YAML frontmatter: starts with ``---`` then a closing ``---`` within 60 lines.
_FRONTMATTER_RE = re.compile(r"^\s*---\s*\r?\n(?:[^\n]*\r?\n){0,58}?\s*---\s*(?:\r?\n|$)")


# -----------------------------------------------------------------------------
# Result type
# -----------------------------------------------------------------------------

@dataclass(frozen=True)
class Classification:
    cls: str                  # code_dump | knowledge | curated_allowlist | unknown
    reason: str
    route: str                # session_turn | file_watch | capture | manual | llm_backfill | qwen_verify | unknown
    ext: str                  # lower-case extension, 'no_ext', or 'no_path'
    code_score: int
    prose_score: int
    frontmatter: bool = False

    def as_dict(self) -> dict:
        return {
            "cls": self.cls,
            "reason": self.reason,
            "route": self.route,
            "ext": self.ext,
            "code_score": self.code_score,
            "prose_score": self.prose_score,
            "frontmatter": self.frontmatter,
        }


# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------

def ext_of(path: str | None) -> str:
    if not path:
        return "no_path"
    base = path.replace("\\", "/").rsplit("/", 1)[-1]
    if "." not in base:
        return "no_ext"
    return base.rsplit(".", 1)[-1].lower()


def _path_lower(p: str | None) -> str:
    return (p or "").replace("\\", "/").lower()


def _basename(p: str | None) -> str:
    return _path_lower(p).rsplit("/", 1)[-1]


def has_frontmatter(text: str | None) -> bool:
    if not text:
        return False
    return bool(_FRONTMATTER_RE.match(text.lstrip("﻿ \t\r\n")))


def code_score(text: str | None) -> int:
    if not text:
        return 0
    return sum(1 for pat in _CODE_SIG if pat.search(text))


def prose_score(text: str | None) -> int:
    if not text:
        return 0
    return sum(1 for pat in _PROSE_SIG if pat.search(text))


_KV_LINE_RE = re.compile(r'^\s*"[^"]+"\s*:')

#: kv_ratio at/above this → machine-generated structured content.
#: Calibrated 2026-10-09 on labeled DB samples: machine JSON 0.60-0.81,
#: human .md 0.00 (Sprint 1 spike).
MACHINE_KV_RATIO = 0.5


def is_machine_structured(text: str | None) -> bool:
    """Recognize generated state independently of JSON whitespace.

    Full documents use scalar structure, not prose keywords inside status strings.
    Keep prose documents and prose containing examples; KV density is only a
    fallback for truncated structured chunks, never for a prose-prefixed example.
    """
    if not text:
        return False
    stripped = text.strip()
    try:
        value = json.loads(stripped)
    except (ValueError, RecursionError):
        lines = [line for line in stripped.splitlines() if line.strip()]
        if len(lines) < 10 or not (
            stripped.startswith(("{", "[")) or _KV_LINE_RE.match(lines[0])
        ):
            return False
        return sum(bool(_KV_LINE_RE.match(line)) for line in lines) / len(lines) >= MACHINE_KV_RATIO
    if not isinstance(value, (dict, list)):
        return False
    pending = [value]
    state_leaves = prose_leaves = 0
    while pending:
        item = pending.pop()
        if isinstance(item, dict):
            pending.extend(item.values())
        elif isinstance(item, list):
            pending.extend(item)
        elif isinstance(item, str) and len(item.split()) >= 12 and re.search(r"[.!?。]", item):
            prose_leaves += 1
        else:
            state_leaves += 1
    return state_leaves > 0 and state_leaves >= max(1, 2 * prose_leaves)


def classify_route(
    writer: str,
    source_type: str,
    migration_batch_id: str,
    verify_source: str,
) -> str:
    """Ingestion route (writer/source_type/batch/verify) — mirrors D0 semantics."""
    if migration_batch_id == "llm_backfill":
        return "llm_backfill"
    if verify_source == "qwen_auto":
        return "qwen_verify"
    st = (source_type or "").strip().lower()
    if st == "session":
        return "session_turn"
    if st in ("manual", "manual_text"):
        return "manual"
    if st == "capture":
        return "capture"
    if st == "file":
        return "file_watch"
    return "unknown"


def _canon_path(p: str | None) -> str:
    """Lexical canonicalization: separators -> '/', case-fold, resolve '.'/'..'.

    Pure string work — never touches the filesystem, never resolves symlinks.
    A ``..`` that would escape the root clamps at the root (we never produce
    a path starting with ``..``), so ``docs/../../etc/passwd`` collapses to
    ``etc/passwd`` and will NOT match a ``/docs/`` marker. This blocks the
    traversal-negative case (``C:/repo/docs/../src/payload.md`` canonicalizes
    to ``c:/repo/src/payload.md`` which has no ``/docs/`` segment).
    """
    if not p:
        return ""
    s = p.replace("\\", "/").strip().lower()
    # Collapse runs of slashes first so normpath sees clean input.
    s = re.sub(r"/+", "/", s)
    # posixpath.normpath does lexical '.'/'..' resolution.
    s = posixpath.normpath(s)
    # normpath returns '.' for empty relative paths — treat as empty.
    if s in (".", "/"):
        return "" if s == "." else "/"
    # Strip leading '../' chains that escaped the root: clamp them away so
    # marker matching cannot be tricked by leading traversal.
    while s.startswith("../"):
        s = s[3:]
    return s


def _canon_segments(canon: str) -> list[str]:
    """Split a canonical path into segments, dropping drive letter and empties."""
    if not canon:
        return []
    parts = [seg for seg in canon.split("/") if seg]
    # Drop a Windows drive-letter segment (e.g. 'c:') if present.
    if parts and parts[0].endswith(":") and len(parts[0]) == 2:
        parts = parts[1:]
    return parts


def _allowlist_path_hit(path_lower: str, basename: str) -> bool:
    """True iff the canonicalized path hits a curated allowlist marker.

    Marker forms:
      * ``/docs/`` or ``/docs`` — segment match: canonical path must contain
        a ``docs`` segment (and the file must be *under* it, not the segment
        itself). ``mydocs`` does NOT match. Trailing-slash markers require the
        file to be strictly inside the directory.
      * ``context.md`` (no slashes) — exact basename match.
      * ``/context.md`` — leading-slash basename: must appear as a trailing
        ``/context.md`` suffix of the canonical path.
    """
    if not path_lower:
        return False
    canon = _canon_path(path_lower)
    if not canon:
        return False
    segs = _canon_segments(canon)
    bn = segs[-1] if segs else _basename(path_lower)
    for marker in ALLOWLIST_PATH_MARKERS:
        m = marker.lower().strip()
        if not m:
            continue
        if "/" not in m:
            # exact basename match (context.md, readme.md, agents.md, ...)
            if bn == m:
                return True
            continue
        # Marker has at least one slash.
        if m.endswith("/"):
            # Directory marker '/docs/': require a 'docs' segment that is NOT
            # the basename itself (file must live under it).
            dir_seg = m.strip("/")
            if "/" in dir_seg:
                # Multi-segment dir marker like '/memories/archive/' — treat
                # as canonical path substring on segment boundary.
                needle = "/" + dir_seg + "/"
                hay = "/" + "/".join(segs) + "/"
                if needle in hay:
                    return True
                continue
            # Single-segment dir marker.
            if dir_seg in segs[:-1]:
                return True
            continue
        # Non-trailing-slash path marker, e.g. '/context.md' — must appear as
        # a trailing suffix at a segment boundary.
        if m.startswith("/"):
            tail = m.lstrip("/")
            if "/" in tail:
                # '/memories/archive' style — canonical path must END with it.
                if canon.endswith("/" + tail) or canon == tail:
                    return True
            else:
                if bn == tail:
                    return True
            continue
        # Bare multi-segment marker (no leading/trailing slash) — match on
        # segment boundary inside the canonical path.
        needle = "/" + m.strip("/") + "/"
        hay = "/" + "/".join(segs) + "/"
        if needle in hay:
            return True
    return False


def _parse_ext_env(var_name: str) -> frozenset[str]:
    """Parse a comma-separated extension env var; lowercases, strips dots."""
    raw = os.environ.get(var_name, "")
    return frozenset(e.strip().lower().lstrip(".") for e in raw.split(",") if e.strip())


def _path_scoped_allow_ext() -> frozenset[str]:
    """Extensions curated *only* inside allowlist paths (CLM_CODE_ALLOW_EXT_PATH_SCOPED)."""
    return _parse_ext_env("CLM_CODE_ALLOW_EXT_PATH_SCOPED")


def _global_allow_ext() -> frozenset[str]:
    """Extensions curated *anywhere* (CLM_CODE_ALLOW_EXT_GLOBAL).

    Legacy ``CLM_CODE_ALLOW_EXT`` is honoured ONLY when the operator has
    explicitly enabled legacy mode with ``CLM_CODE_ALLOW_EXT_LEGACY=1`` —
    otherwise it is ignored and a warning is emitted once per process. When
    both are set, the union applies (global wins; legacy does NOT narrow).
    """
    global_ext = _parse_ext_env("CLM_CODE_ALLOW_EXT_GLOBAL")
    legacy_raw = os.environ.get("CLM_CODE_ALLOW_EXT", "")
    legacy_enabled = os.environ.get("CLM_CODE_ALLOW_EXT_LEGACY", "").strip().lower() in ("1", "true", "on", "yes")
    if legacy_raw and not legacy_enabled:
        if not getattr(_global_allow_ext, "_warned", False):
            _log.warning(
                "CLM_CODE_ALLOW_EXT is set but legacy mode is OFF — ignoring. "
                "Migrate to CLM_CODE_ALLOW_EXT_PATH_SCOPED (curated paths only) or "
                "CLM_CODE_ALLOW_EXT_GLOBAL (everywhere), or set "
                "CLM_CODE_ALLOW_EXT_LEGACY=1 to keep pre-D1-fix behaviour."
            )
            _global_allow_ext._warned = True  # type: ignore[attr-defined]
        return global_ext
    if legacy_raw and legacy_enabled:
        if not getattr(_global_allow_ext, "_legacy_warned", False):
            _log.warning(
                "CLM_CODE_ALLOW_EXT_LEGACY=1 — treating CLM_CODE_ALLOW_EXT as a "
                "GLOBAL extension override (pre-D1-fix behaviour). Prefer "
                "CLM_CODE_ALLOW_EXT_PATH_SCOPED / CLM_CODE_ALLOW_EXT_GLOBAL."
            )
            _global_allow_ext._legacy_warned = True  # type: ignore[attr-defined]
        legacy = _parse_ext_env("CLM_CODE_ALLOW_EXT")
        return frozenset(global_ext | legacy)
    return global_ext


# -----------------------------------------------------------------------------
# Public API
# -----------------------------------------------------------------------------

def classify_record(
    *,
    writer: str = "",
    source_type: str = "",
    migration_batch_id: str = "",
    verify_source: str = "",
    source_path: str = "",
    text: str = "",
) -> Classification:
    """Classify one record. See module docstring for the decision tree."""
    route = classify_route(writer, source_type, migration_batch_id, verify_source)
    ext = ext_of(source_path)
    pl = _path_lower(source_path)
    bn = _basename(source_path)
    fm = has_frontmatter(text)
    cs = code_score(text)
    ps = prose_score(text)
    path_scoped_allow = _path_scoped_allow_ext()
    global_allow = _global_allow_ext()

    # 1) Curated allowlist — path hit + (doc ext OR path-scoped override OR
    #    global override). Path matching is canonicalized + segment-boundary.
    if _allowlist_path_hit(pl, bn):
        if ext in DOC_EXT or ext in path_scoped_allow or ext in global_allow:
            return Classification(
                cls="curated_allowlist",
                reason=f"allowlist_path ext={ext} p={ps} c={cs}",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )

    # 2) Global ext override (curated JSON/YAML outside allowlist paths).
    #    Only fires when prose doesn't obviously dominate code — this is an
    #    escape hatch for curated config docs, not a blanket code pass.
    #    Path-scoped overrides do NOT fire here — they are path-bound.
    if global_allow and ext in global_allow and route in ("file_watch", "manual", "session_turn"):
        if cs >= 2 and ps <= cs:
            return Classification(
                cls="curated_allowlist",
                reason=f"allowlist_ext_global ext={ext}",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )

    # 3) Manual route — human-typed content is knowledge by default.
    if route == "manual":
        return Classification(
            cls="knowledge", reason="manual route",
            route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
        )

    # 4) Frontmatter — markdown/yaml frontmatter is doc/config, not code dump.
    if fm:
        if ext in DOC_EXT or ext in ("yaml", "yml"):
            return Classification(
                cls="knowledge",
                reason=f"frontmatter ext={ext} doc/config",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )

    # 5) Session / capture — content decides, no ext override.
    #    D0 bug: ext=='jsonl' used to short-circuit to code_dump. Removed.
    if route in ("session_turn", "capture"):
        if cs >= 3 and cs > ps + 1:
            return Classification(
                cls="code_dump", reason=f"{route} content c={cs}>>p={ps}",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )
        if ps >= 2 or cs <= 1:
            return Classification(
                cls="knowledge", reason=f"{route} prose p={ps} c={cs}",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )
        return Classification(
            cls="unknown", reason=f"{route} borderline c={cs} p={ps}",
            route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
        )

    # 6) llm_backfill — synthesized by LLM.
    if route == "llm_backfill":
        if cs >= 3:
            return Classification(
                cls="code_dump", reason=f"backfill synth code c={cs}",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )
        return Classification(
            cls="knowledge", reason="backfill synth prose",
            route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
        )

    # 7) file_watch — extension as prior, content decides.
    if ext in CODE_EXT:
        if cs >= 2 and cs >= ps:
            return Classification(
                cls="code_dump", reason=f"file code ext={ext} c={cs}>=p={ps}",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )
        # Low code signal despite code ext — fall through to default scoring.

    if ext in STRUCTURED_EXT:
        # Machine-generated structured files (metrics, registries, dumps) —
        # structural detection, not distinct-pattern counting (B2 fix 2026-10-09).
        if is_machine_structured(text):
            return Classification(
                cls="code_dump",
                reason=f"file structured ext={ext} machine-shaped kv",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )
        # Structured ext (json/jsonl/yaml/toml/sql) — never force code_dump.
        # Require stronger code signal than prose before classifying as dump.
        if cs >= 3 and cs > ps + 1:
            return Classification(
                cls="code_dump", reason=f"file structured ext={ext} c={cs}>>p={ps}",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )
        if ps >= 2:
            return Classification(
                cls="knowledge", reason=f"file structured ext={ext} prose p={ps}",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )

    if ext in DOC_EXT:
        if ps >= 1 and ps >= cs:
            return Classification(
                cls="knowledge", reason=f"file doc ext={ext} p={ps}>=c={cs}",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )
        if cs >= 2 and cs > ps:
            return Classification(
                cls="code_dump", reason=f"file doc ext={ext} code-dominant c={cs}>p={ps}",
                route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
            )

    # 8) Default scoring — prose-lean knowledge, code-lean code_dump, tie unknown.
    if ps > cs:
        return Classification(
            cls="knowledge", reason=f"default prose p={ps}>c={cs}",
            route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
        )
    if cs > ps:
        return Classification(
            cls="code_dump", reason=f"default code c={cs}>p={ps}",
            route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
        )
    return Classification(
        cls="unknown", reason=f"tie c={cs}=p={ps}",
        route=route, ext=ext, code_score=cs, prose_score=ps, frontmatter=fm,
    )


def is_code_dump(c: Classification) -> bool:
    return c.cls == "code_dump"


# -----------------------------------------------------------------------------
# CD-P0-A containment (2026-08-11): retrieval_class policy helper.
#
# This is an ADDITIVE, READ-ONLY taxonomy helper. It is only called when the
# operator has explicitly enabled CODE_MEMORY_TAXONOMY_ENABLED=1 at write time
# (distill) or CODE_MEMORY_FILTER_ENABLED=1 at read time (routes_read).
# Default production (flags OFF) never imports, never calls, never filters —
# behaviour stays byte-identical to P1a.
#
# Mapping (deterministic, no LLM):
#   curated_allowlist -> "documentation"  (operator-curated docs / briefs / plans)
#   knowledge         -> "conversation"   (prose memory from sessions/manual)
#   code_dump         -> "code"           (raw code snippets / dumps)
#   unknown           -> "mixed"          (cannot decide — kept in mixed queries)
#   <no signal>       -> "legacy"         (pre-taxonomy rows, schema default)
#
# The helper NEVER rewrites a row; it only classifies. Existing rows with
# retrieval_class='legacy' (schema default) are readable via the LEGACY_COMPAT
# policy so flags-off recall is unchanged.
# -----------------------------------------------------------------------------

#: Retrieval-class labels. Kept in sync with schema.RETRIEVAL_CLASSES; re-
#: declared here (not imported) so this module stays importable standalone in
#: tooling that does not have clm_lib.schema on the path.
RETRIEVAL_CLASSES = ("conversation", "code", "documentation", "mixed", "legacy")

#: Mapping from classifier cls -> retrieval_class. Pure and total.
_CLASS_TO_RETRIEVAL = {
    "curated_allowlist": "documentation",
    "knowledge": "conversation",
    "code_dump": "code",
    "unknown": "mixed",
}


def classify_retrieval_class(c: Classification | None) -> str:
    """Map a Classification to a retrieval_class label.

    Returns "legacy" when *c* is None or when its cls is not in the mapping
    (defensive: future classifier labels must default to a benign, fully
    readable class, never to a silently-filtered one)."""
    if c is None:
        return "legacy"
    return _CLASS_TO_RETRIEVAL.get(c.cls, "legacy")


def legacy_compat_enabled() -> bool:
    """CODE_MEMORY_LEGACY_COMPAT=1 (default ON). When ON, retrieval-time
    filters always admit rows whose retrieval_class is 'legacy' so that
    pre-taxonomy data is never silently dropped when the operator flips
    CODE_MEMORY_FILTER_ENABLED=1 on an existing corpus. Read lazily so tests
    can toggle per-call."""
    return os.environ.get("CODE_MEMORY_LEGACY_COMPAT", "1").strip().lower() not in (
        "0", "false", "off", "no",
    )


def taxonomy_enabled() -> bool:
    """CODE_MEMORY_TAXONOMY_ENABLED=0 (default OFF). When ON, distill writes
    populate retrieval_class. When OFF, schema defaults hold and the row
    reads as 'legacy' — byte-identical to P1a. (B-04: the parallel
    point_subtype taxonomy was removed in the P0-A containment pass; the
    only authoritative taxonomy field is retrieval_class.)"""
    return os.environ.get("CODE_MEMORY_TAXONOMY_ENABLED", "0").strip().lower() in (
        "1", "true", "on", "yes",
    )


def filter_enabled() -> bool:
    """CODE_MEMORY_FILTER_ENABLED=0 (default OFF). When ON, routes_read filters
    the post-zone candidate list by retrieval_class. When OFF, no filtering is
    applied and the recall path is byte-identical to P1a."""
    return os.environ.get("CODE_MEMORY_FILTER_ENABLED", "0").strip().lower() in (
        "1", "true", "on", "yes",
    )
