"""A local backend label must not bless an external/ambiguous endpoint override."""
import os
from pathlib import Path

import pytest
from clm_lib import backend_guard as G


@pytest.fixture(autouse=True)
def identity():
    expected = Path(os.environ.get("QS_EXPECT_BIN", str(Path(__file__).resolve().parents[1] / "bin")))
    assert G.__file__ is not None
    assert Path(G.__file__).resolve() == (expected / "clm_lib/backend_guard.py").resolve()


@pytest.mark.parametrize("url", [
    "https://api.example.com/v1", "http://192.168.1.1:8088", "http://127.0.0.1.evil.test:8088",
    "http://127.0.0.1@api.example.com:8088", "file:///etc/passwd", "//localhost:8088/v1",
    "http://localhost:invalid/v1", "http://[::1]:8090/v1", "http://2130706433:8088",
    "http://user:password@localhost:8088", "http://localhost:8088#fragment",
    "http://localhost:08090/v1", "http://localhost:8088\n/v1",
])
@pytest.mark.parametrize("source", ["override", "environment"])
def test_nonlocal_or_ambiguous_url_refused_before_network(tmp_path, url, source):
    kwargs = {"env": {}, "ledger":tmp_path}
    if source == "override":
        kwargs["url_override"] = url
    else:
        kwargs["env"] = {"QSLEEP_MODEL_URL":url}
    with pytest.raises(G.CloudNotAllowedForPipeline):
        G.require_local("verify",**kwargs)


@pytest.mark.parametrize("url", ["http://127.0.0.1:8088/v1", "http://localhost:8088/v1",
                                "http://[::1]:8088/v1", "http://127.0.0.2:8088/v1"])
def test_literal_loopback_still_supported_without_claiming_model_identity(tmp_path,url):
    assert not G.require_local("verify",url_override=url,env={},ledger=tmp_path)["cloud"]


@pytest.mark.parametrize("context", ["ask","query","pre_search"])
def test_interactive_cloud_allowlist_retained(tmp_path,context):
    result = G.resolve_backend(context,url_override="https://api.example.com/v1",env={},ledger=tmp_path)
    assert result["cloud"] is True
    assert result["url"]=="https://api.example.com/v1"


@pytest.mark.parametrize("env", [
    {"QSLEEP_MODEL_URL":"http://127.0.0.1:8088", "QNIGHT_MODEL_URL":"https://api.example.com/v1"},
    {"QBACKEND":"local", "QNIGHT_BACKEND":"cloud"},
    {"QNIGHT_BACKEND":"local", "QSLEEP_BACKEND":"api"},
])
def test_first_local_alias_cannot_hide_later_cloud_signal(tmp_path,env):
    with pytest.raises(G.CloudNotAllowedForPipeline):
        G.require_local("verify",env=env,ledger=tmp_path)
