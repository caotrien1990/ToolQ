"""Shared ingestion policy: ToolQ runtime output must not feed its own memory."""
from __future__ import annotations

import json
import ntpath
import os
import re
from pathlib import Path

_RUNTIME_DIRS = ("logs", "locks", "backups", "qsleep/ledger", "qsleep/locks",
                 "qsleep/backups", "qsleep/runs", "qsleep/queue")
_LOG_PREFIX = re.compile(
    r"^(?:\[\d{2}:\d{2}:\d{2}\]|\[?\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}"
    r"(?:[.,]\d+)?(?:Z|[+-]\d{2}:?\d{2})?\]?)\s*"
    r"(?:\[[^\]\n]{1,40}\]|DEBUG\b|INFO\b|WARN(?:ING)?\b|ERROR\b|"
    r"failed\b|deferred\b|running\b|completed\b|RESULT=)",
    re.IGNORECASE,
)


def _normal(path: str | Path) -> str:
    return ntpath.normcase(ntpath.normpath(str(path).replace("/", "\\")))


def operational_file_reason(path: str, text: str = "") -> str | None:
    """Use exact runtime roots, not extension/name shortcuts or prose scoring.

    No generic 'logs' ban: another project's design notes remain valid input.
    The content check only rejects event-shaped output, not quoted log examples
    surrounded by explanation. This is a policy filter, not a path-access guard.
    """
    code_root = Path(__file__).resolve().parents[2]
    roots = (code_root, Path(os.environ.get("CLAUDE_MEM_HOME") or code_root))
    candidate = _normal(path) if path else ""
    for root in roots:
        # Exact producer file: other Laya documents and similarly named notes stay ingestible.
        if candidate == _normal(root / "laya/weblaya/realuse_log.jsonl"):
            return "operational_source"
        for rel in _RUNTIME_DIRS:
            base = _normal(root / rel)
            if candidate == base or candidate.startswith(base + "\\"):
                return "operational_source"
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines:
        return None
    events = 0
    for line in lines:
        if _LOG_PREFIX.match(line):
            events += 1
            continue
        if not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except (ValueError, TypeError, RecursionError):
            continue
        if isinstance(event, dict):
            keys = {str(key).casefold() for key in event}
            realuse = (event.get("kind") == "mcp"
                       and {"intent", "winner", "gap", "abstain"} <= keys
                       or event.get("kind") == "chat"
                       and {"state", "questions", "answers"} <= keys)
            if (keys & {"timestamp", "ts", "time", "created_at"}
                    and (keys & {"level", "severity", "logger", "event", "job", "run_id"}
                         or realuse)):
                events += 1
    if events and events / len(lines) >= 0.8:
        return "operational_event_stream"
    return None


_HEARTBEAT_FILES = ("gpu_train_watch.log", "service_watchdog.log")
_HEARTBEAT_LINE = re.compile(
    r"(?:\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\]"
    r"|\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s+"
    r"(?:khong co train nao chay|ca 4 services song) - khong lam gi",
    re.IGNORECASE,
)


def is_operational_heartbeat_source(path: str, writer: str) -> bool:
    """Only the two known automatic producers; no generic logs/name ban."""
    if writer != "A" or not path:
        return False
    code_root = Path(__file__).resolve().parents[2]
    roots = (code_root, Path(os.environ.get("CLAUDE_MEM_HOME") or code_root))
    candidate = _normal(path)
    return any(candidate == _normal(root / "laya/data/logs" / name)
               for root in roots for name in _HEARTBEAT_FILES)


def strip_operational_heartbeats(path: str, text: str, *, writer: str, subject: str) -> str:
    """Remove exact heartbeat lines only after provenance AND subject agree.

    Blank replacements preserve line numbers. Mixed incidents remain knowledge;
    user discussion, other producers and non-general subjects are untouched.
    """
    if subject != "general-session-memory" or not is_operational_heartbeat_source(path, writer):
        return text
    return "".join(
        line[len(line.rstrip("\r\n")):] if _HEARTBEAT_LINE.fullmatch(line.strip()) else line
        for line in text.splitlines(keepends=True)
    )
