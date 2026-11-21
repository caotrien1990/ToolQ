"""Storage contract shared by the Ask settings and model selection paths."""
import json
import os
import tempfile
from pathlib import Path
from typing import Any

from clm_lib.error_format import err_type_and_tail


class AskPrefInvalid(ValueError):
    """An existing preference file could not be consumed safely."""


def read_ask_pref(path: Path) -> tuple[bytes | None, dict[str, Any]]:
    try:
        previous = path.read_bytes()
    except FileNotFoundError:
        return None, {}
    except OSError as exc:
        raise AskPrefInvalid(f"{path.name}: {err_type_and_tail(exc, 112)}") from exc
    try:
        data = json.loads(previous.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("expected a JSON object")
    except (ValueError, RecursionError) as exc:
        raise AskPrefInvalid(f"{path.name}: {err_type_and_tail(exc, 112)}") from exc
    return previous, data


def publish_bytes(path: Path, content: bytes) -> None:
    """Replace one file atomically. The caller serializes the backup and primary."""
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="wb", dir=path.parent, prefix=".ask_pref.",
                                         suffix=".tmp", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        temporary = None
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass  # Keep the original persistence failure.
