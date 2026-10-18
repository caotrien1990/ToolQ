"""One alias priority for retrieval, gate input and query feedback."""
from collections.abc import Mapping
from typing import Any

QUERY_KEYS = ("q", "query", "prompt", "prompt_or_intent")


def query_text(body: Mapping[str, Any], *, allow_action: bool = False) -> str:
    keys = QUERY_KEYS + (("planned_action", "action") if allow_action else ())
    for key in keys:
        text = " ".join(str(body.get(key) or "").split())
        if text:
            return text
    return ""
