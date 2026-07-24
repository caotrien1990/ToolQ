"""Thread-safe in-process caches for clm_librarian_api."""

from __future__ import annotations

import threading
import time

_ZONE_LOCK = threading.Lock()
_ZONE_TAXONOMY_CACHE: dict[str, tuple[str, ...]] | None = None
_ZONE_TAXONOMY_TS = 0.0

_LOG_EVENT_LOCK = threading.Lock()
_LOG_EVENT_FAILURES = 0
_LAST_LOG_EVENT_ERROR: str | None = None


def get_zone_taxonomy_cache() -> dict[str, tuple[str, ...]] | None:
    with _ZONE_LOCK:
        if _ZONE_TAXONOMY_CACHE is None:
            return None
        return dict(_ZONE_TAXONOMY_CACHE)


def get_zone_taxonomy_ts() -> float:
    with _ZONE_LOCK:
        return _ZONE_TAXONOMY_TS


def set_zone_taxonomy_cache(value: dict[str, tuple[str, ...]], ts: float | None = None) -> None:
    global _ZONE_TAXONOMY_CACHE, _ZONE_TAXONOMY_TS
    snapshot = {str(key).upper(): tuple(items) for key, items in value.items()}
    with _ZONE_LOCK:
        _ZONE_TAXONOMY_CACHE = snapshot
        _ZONE_TAXONOMY_TS = time.time() if ts is None else float(ts)


def invalidate_zone_taxonomy_cache() -> None:
    global _ZONE_TAXONOMY_CACHE, _ZONE_TAXONOMY_TS
    with _ZONE_LOCK:
        _ZONE_TAXONOMY_CACHE = None
        _ZONE_TAXONOMY_TS = 0.0


def get_log_event_status() -> tuple[int, str | None]:
    with _LOG_EVENT_LOCK:
        return _LOG_EVENT_FAILURES, _LAST_LOG_EVENT_ERROR


def record_log_event_failure(error: str) -> None:
    global _LOG_EVENT_FAILURES, _LAST_LOG_EVENT_ERROR
    with _LOG_EVENT_LOCK:
        _LOG_EVENT_FAILURES += 1
        _LAST_LOG_EVENT_ERROR = error


def set_log_event_status(failures: int, last_error: str | None) -> None:
    global _LOG_EVENT_FAILURES, _LAST_LOG_EVENT_ERROR
    with _LOG_EVENT_LOCK:
        _LOG_EVENT_FAILURES = int(failures)
        _LAST_LOG_EVENT_ERROR = last_error