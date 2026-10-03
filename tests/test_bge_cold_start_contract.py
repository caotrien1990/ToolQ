"""Contract tests for reranker/sparse cold-start lifecycle."""

from __future__ import annotations

import ast
import importlib.util
import json
import threading
from pathlib import Path
from types import ModuleType
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "qsleep" / "bin"
SERVERS = (
    ("bge_reranker_server.py", "BAAI/bge-reranker-v2-m3"),
    ("bge_m3_sparse_server.py", "BAAI/bge-m3"),
)


def _load_module(filename: str) -> ModuleType:
    path = BIN / filename
    module_name = "cold_start_" + path.stem
    spec = importlib.util.spec_from_file_location(module_name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _get_json(url: str) -> tuple[int, dict]:
    try:
        with urlopen(url, timeout=3) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


@pytest.mark.parametrize(("filename", "model_id"), SERVERS)
def test_loading_contract_and_bind_singleton(filename: str, model_id: str) -> None:
    module = _load_module(filename)
    server = module.create_server("127.0.0.1", 0)
    port = int(server.server_address[1])
    module._set_service_state("loading")
    serving = threading.Thread(target=server.serve_forever, daemon=True)
    serving.start()
    try:
        for endpoint in ("health", "healthz", "v1/models"):
            status, payload = _get_json(f"http://127.0.0.1:{port}/{endpoint}")
            assert status == 503
            assert payload["error"]["message"] == "Loading model"
            assert payload["state"] == "loading"
            assert payload["model"] == model_id

        with pytest.raises(OSError):
            module.create_server("127.0.0.1", port)

        module._set_service_state("ready")
        status, health = _get_json(f"http://127.0.0.1:{port}/health")
        assert status == 200
        assert health == {"status": "ok", "state": "ready", "model": model_id}

        status, models = _get_json(f"http://127.0.0.1:{port}/v1/models")
        assert status == 200
        assert [item["id"] for item in models["data"]] == [model_id]
    finally:
        server.shutdown()
        server.server_close()
        serving.join(timeout=5)


@pytest.mark.parametrize(
    ("filename", "load_call", "heavy_modules"),
    (
        ("bge_reranker_server.py", "load_model()", {"torch", "transformers"}),
        ("bge_m3_sparse_server.py", "load()", {"FlagEmbedding"}),
    ),
)
def test_port_binds_before_heavy_model_load(
    filename: str,
    load_call: str,
    heavy_modules: set[str],
) -> None:
    source = (BIN / filename).read_text(encoding="utf-8")
    tree = ast.parse(source)
    top_level_imports: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            top_level_imports.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            top_level_imports.add(node.module.split(".")[0])
    assert top_level_imports.isdisjoint(heavy_modules)

    run_node = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "run_server"
    )
    run_source = ast.get_source_segment(source, run_node)
    assert run_source is not None
    assert run_source.index("server = create_server(") < run_source.index(load_call)
    assert "allow_reuse_address = False" in source


@pytest.mark.parametrize(
    ("launcher", "server_fragment"),
    (
        ("start_bge_reranker.bat", "bge_reranker_server.py"),
        ("start_bge_m3_sparse.bat", "bge_m3_sparse_server.py"),
    ),
)
def test_launchers_share_strict_probe_and_capture_start_status(
    launcher: str,
    server_fragment: str,
) -> None:
    text = (BIN / launcher).read_text(encoding="utf-8")
    assert "probe_model_service.ps1" in text
    assert server_fragment in text
    assert 'if "!_PROBE_RC!"=="10"' in text
    assert 'set "_START_RC=!ERRORLEVEL!"' in text
    assert text.index('start "" /b') < text.index('set "_START_RC=!ERRORLEVEL!"')
    assert "_probe" not in text.lower().replace("_probe_rc", "")
    assert "%TEMP%" not in text.upper()
    # Room 1809 W5d: the launcher runs its server and probe from the install it sits in;
    # CLAUDE_MEM_HOME (Q_HOME) only picks the DATA root (logs, the runtime venv).
    assert 'set "Q_CODE=%~dp0..\\.."' in text
    assert "%Q_CODE%\\qsleep\\bin\\" + server_fragment in text
    assert "%Q_CODE%\\qsleep\\bin\\probe_model_service.ps1" in text
    assert "%Q_HOME%\\qsleep\\bin\\" not in text


def test_shared_probe_requires_exact_owner_model_and_loading_body() -> None:
    text = (BIN / "probe_model_service.ps1").read_text(encoding="utf-8")
    assert "Get-NetTCPConnection" in text
    assert "Get-CimInstance Win32_Process" in text
    assert "ExpectedCommandFragment" in text
    assert "ExpectedModel" in text
    assert "Loading model" in text
    assert "$statusCode -eq 503" in text
    assert "exit 10" in text
