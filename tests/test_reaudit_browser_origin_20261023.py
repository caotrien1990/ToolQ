"""WHY: an Internet page can send a simple POST to a loopback Host without CORS."""
import ast
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest


@pytest.fixture
def guard(monkeypatch):
    monkeypatch.delenv("CLM_HOST_GUARD", raising=False)
    source = Path(__file__).resolve().parents[1] / "bin/clm_librarian_api.py"
    tree = ast.parse(source.read_text(encoding="utf-8-sig"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    method = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "_host_ok")
    ns: dict[str, Any] = {"os": os}
    exec(compile(ast.fix_missing_locations(ast.Module(body=[method], type_ignores=[])), str(source), "exec"), ns)
    return lambda headers: ns["_host_ok"](SimpleNamespace(
        headers=headers, _HOST_ALLOWED={"127.0.0.1", "localhost", "::1"}))


@pytest.mark.parametrize("origin", ["https://evil.example", "null", "http://localhost.evil.example",
                                    "http://user@localhost:8082", "file://localhost", "garbage"])
def test_external_browser_cannot_mutate_loopback(guard, origin):
    assert not guard({"Host": "localhost:8082", "Origin": origin})
    assert not guard({"Origin": origin}), "missing Host must not bypass Origin"


@pytest.mark.parametrize("origin", [None, "http://localhost:8082", "http://127.0.0.1:8083",
                                    "http://[::1]:8082"])
def test_internal_clients_and_local_tool_origins_remain_compatible(guard, origin):
    headers = {"Host": "127.0.0.1:8082"}
    if origin is not None:
        headers["Origin"] = origin
    assert guard(headers)


def test_foreign_host_still_refused_with_local_origin(guard):
    assert not guard({"Host": "evil.example", "Origin": "http://localhost:8082"})
