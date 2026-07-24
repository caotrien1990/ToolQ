#!/usr/bin/env python3
"""Text integrity helpers for clau-mem/Q pipelines."""

from __future__ import annotations

import base64
import hashlib
import re
import unicodedata
from dataclasses import asdict, dataclass
from difflib import SequenceMatcher
from typing import Any, Iterable


REPLACEMENT_CHAR = "�"  # U+FFFD, the Unicode replacement char

# STT-45/STT-12: Real UTF-8-misread-as-Latin1 mojibake is a Latin-1 lead-byte char
# (U+00C0-U+00FF, e.g. Ã Â Ä Æ á) immediately followed by a UTF-8 continuation-range
# char (U+0080-U+00BF). That pair almost never occurs in legitimate text. Matching a
# lead char alone produced false positives for valid Latin words like "Aether"/"Agir"
# (lead char followed by an ASCII letter), so we require the continuation char too.
MOJIBAKE_PAIR_RE = re.compile("[À-ÿ][-¿]")

# CP437 high bytes (\x80-\x9F) decoded as-is into UTF-8 text, followed by an ASCII
# letter, is a strong corruption signal (e.g., "chÆ°a" where ° is \xF8 in CP437).
CP437_CORRUPTION_RE = re.compile(r"[\x80-\x9F][a-zA-Z]")


@dataclass(frozen=True)
class TextIntegrityResult:
    ok: bool
    issues: list[str]


@dataclass(frozen=True)
class IntegrityFinding:
    finding_type: str
    severity: str
    disposition: str
    reason_code: str
    field: str | None = None
    object_id: int | str | None = None
    related_ids: tuple[int | str, ...] = ()
    evidence: str | None = None

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["related_ids"] = list(self.related_ids)
        return value


REPORT_SCHEMA_VERSION = "1.0"
DEFAULT_LOW_SIGNAL_MIN_CHARS = 40
DEFAULT_NEAR_DUPLICATE_THRESHOLD = 0.94
LOW_SIGNAL_TOKEN_RE = re.compile(r"[\w]+", re.UNICODE)
PLACEHOLDER_RE = re.compile(
    r"^(?:n/?a|none|null|unknown|todo|tbd|test|placeholder|empty|no\s+(?:content|text|data)|\.{1,3}|-+)$",
    re.IGNORECASE,
)


def looks_like_mojibake(text: str) -> bool:
    if not text:
        return False
    if REPLACEMENT_CHAR in text:
        return True
    if MOJIBAKE_PAIR_RE.search(text):
        return True
    return bool(CP437_CORRUPTION_RE.search(text))


def utf8_roundtrip_ok(text: str) -> bool:
    try:
        return text.encode("utf-8").decode("utf-8") == text
    except UnicodeError:
        return False


def base64_roundtrip_ok(text: str) -> bool:
    try:
        raw = text.encode("utf-8")
        return base64.b64decode(base64.b64encode(raw)).decode("utf-8") == text
    except UnicodeError:
        return False


def validate_text_integrity(text: str) -> TextIntegrityResult:
    issues: list[str] = []
    if not utf8_roundtrip_ok(text):
        issues.append("utf8_roundtrip_failed")
    if not base64_roundtrip_ok(text):
        issues.append("base64_roundtrip_failed")
    if looks_like_mojibake(text):
        issues.append("mojibake_suspected")
    return TextIntegrityResult(ok=not issues, issues=issues)


def integrity_findings(
    text: str,
    *,
    field: str | None = None,
    object_id: int | str | None = None,
) -> list[IntegrityFinding]:
    """Return machine-readable corruption findings without changing source text."""
    return [
        IntegrityFinding(
            finding_type="encoding_integrity",
            severity="high",
            disposition="quarantine",
            reason_code=issue,
            field=field,
            object_id=object_id,
        )
        for issue in validate_text_integrity(text).issues
    ]


def vector_integrity_eligible(text: str) -> tuple[bool, list[IntegrityFinding]]:
    findings = integrity_findings(text, field="chunk_text")
    return not findings, findings


def low_signal_findings(
    text: str,
    *,
    field: str | None = None,
    object_id: int | str | None = None,
    min_chars: int = DEFAULT_LOW_SIGNAL_MIN_CHARS,
) -> list[IntegrityFinding]:
    compact = re.sub(r"\s+", " ", text).strip()
    reason: str | None = None
    if not compact:
        reason = "empty_text"
    elif PLACEHOLDER_RE.fullmatch(compact):
        reason = "placeholder_text"
    elif len(compact) < min_chars and len(LOW_SIGNAL_TOKEN_RE.findall(compact)) < 4:
        reason = "insufficient_signal"
    if reason is None:
        return []
    return [
        IntegrityFinding(
            finding_type="low_signal",
            severity="medium",
            disposition="quarantine",
            reason_code=reason,
            field=field,
            object_id=object_id,
            evidence=compact[:120] or None,
        )
    ]


def duplicate_key(text: str) -> str:
    normalized = unicodedata.normalize("NFC", text).casefold()
    normalized = re.sub(r"\s+", " ", normalized).strip()
    return hashlib.sha256(normalized.encode("utf-8", errors="surrogatepass")).hexdigest()


def duplicate_findings(
    rows: Iterable[tuple[int | str, str]],
    *,
    near_threshold: float = DEFAULT_NEAR_DUPLICATE_THRESHOLD,
) -> list[IntegrityFinding]:
    """Detect exact and conservative near duplicates; preserve every input row."""
    materialized = [(object_id, re.sub(r"\s+", " ", text).strip()) for object_id, text in rows]
    findings: list[IntegrityFinding] = []
    exact_groups: dict[str, list[int | str]] = {}
    for object_id, text in materialized:
        if text:
            exact_groups.setdefault(duplicate_key(text), []).append(object_id)
    exact_pairs: set[frozenset[int | str]] = set()
    for ids in exact_groups.values():
        if len(ids) < 2:
            continue
        findings.append(
            IntegrityFinding(
                finding_type="duplicate",
                severity="medium",
                disposition="keep_and_flag",
                reason_code="exact_duplicate",
                related_ids=tuple(ids),
            )
        )
        for left_index, left in enumerate(ids):
            for right in ids[left_index + 1 :]:
                exact_pairs.add(frozenset((left, right)))

    for left_index, (left_id, left_text) in enumerate(materialized):
        if len(left_text) < DEFAULT_LOW_SIGNAL_MIN_CHARS:
            continue
        for right_id, right_text in materialized[left_index + 1 :]:
            if len(right_text) < DEFAULT_LOW_SIGNAL_MIN_CHARS:
                continue
            if frozenset((left_id, right_id)) in exact_pairs:
                continue
            ratio = SequenceMatcher(None, left_text.casefold(), right_text.casefold()).ratio()
            if ratio >= near_threshold:
                findings.append(
                    IntegrityFinding(
                        finding_type="duplicate",
                        severity="low",
                        disposition="keep_and_flag",
                        reason_code="near_duplicate",
                        related_ids=(left_id, right_id),
                        evidence=f"similarity={ratio:.4f}",
                    )
                )
    return findings


def audit_envelope(
    report_type: str,
    report: dict[str, Any],
    *,
    generated_at: str,
    schema_version: str = REPORT_SCHEMA_VERSION,
    findings: Iterable[IntegrityFinding | dict[str, Any]] = (),
) -> dict[str, Any]:
    serialized = [finding.to_dict() if isinstance(finding, IntegrityFinding) else dict(finding) for finding in findings]
    return {
        **report,
        "report_type": report_type,
        "schema_version": schema_version,
        "generated_at": generated_at,
        "findings": serialized,
        "summary": {
            "finding_count": len(serialized),
            "quarantine_count": sum(1 for finding in serialized if finding.get("disposition") == "quarantine"),
        },
        "report": report,
    }
