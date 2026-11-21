"""Canonical legacy file payload, shared by insert, replace and eligibility checks."""
from __future__ import annotations


def prepare_file_snapshot(path: str, content: str, writer: str = 'A') -> tuple[str, int, str | None]:
    from clm_lib.ingest_content_policy import (
        operational_file_reason, is_operational_heartbeat_source, strip_operational_heartbeats)
    reason = operational_file_reason(path, content)
    if reason:
        return content, 0, reason
    if is_operational_heartbeat_source(path, writer):
        from clm_librarian_distill import detect_subject
        clean = strip_operational_heartbeats(path, content, writer=writer, subject=detect_subject(content))
        if clean != content and not clean.strip():
            return clean, 0, 'operational_heartbeat'
        content = clean
    from clm_librarian_capture import redact
    content, redacted = redact(content)
    from clm_text_integrity import validate_text_integrity
    if not validate_text_integrity(content).ok:
        return content, 0, 'text_integrity_refused'
    return content, int(redacted), None
