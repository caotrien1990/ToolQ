# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""QSAVE S5/S10 - M11 ordering verification (plan S10(A), draft 15.5).

WHY: an unauthenticated api SET with a missing model must return the REFUSAL,
never MODEL_ID_REQUIRED and never a 500, and it must do so before any provider
marker is read: the inventory files' existence, mtime and bytes are unchanged, and
a file absent before the call is still absent after it. The qgen case exercises the
else branch of the inventory directly (a handler SET with target=qgen returns
WRONG_ARGUMENTS at target validation, so it cannot carry the ordering property).

No live I/O: HOME is a tmp_path, the forward is a stub, and every marker file is
fixture-written (plan S10(D): fixture HOME only, never the real HOME).
"""
import json
from pathlib import Path

from clm_lib import routes_write as rw


QNIGHT = "qnight_backend.json"
QGEN = "qgen_backend.json"
QSLEEP = "qsleep_backend.json"


def _ledger(tmp_path):
    led = Path(tmp_path) / "qsleep" / "ledger"
    led.mkdir(parents=True, exist_ok=True)
    return led


def _fingerprint(paths):
    """EXISTENCE + mtime_ns + bytes (draft 15.5 ABSENT-STAYS-ABSENT)."""
    out = {}
    for p in paths:
        if p.is_file():
            st = p.stat()
            out[str(p)] = (True, st.st_mtime_ns, p.read_bytes())
        else:
            out[str(p)] = (False, None, None)
    return out


def _forward_spy(monkeypatch, calls):
    def forward(method, path, payload=None, **kw):
        calls.append((method, path, payload))
        return {"ok": True, "provider": {"base_url": "https://stub.invalid"}}
    monkeypatch.setattr(rw, "_qagent_forward", forward)
    return forward


def _refusal(result):
    assert result.get("ok") is False
    assert result.get("error_name") == "QAGENT_CONTROL_UNAUTHORIZED"
    assert "error_name" in result and result["error_name"] != "MODEL_ID_REQUIRED"
    assert "traceback" not in json.dumps(result)


def test_unauthenticated_api_set_missing_model_refuses_before_markers(monkeypatch, tmp_path):
    """qnight inventory: both files must be untouched by a refused call."""
    led = _ledger(tmp_path)
    for name in (QNIGHT, QGEN):
        (led / name).write_text(json.dumps({"backend": "local", "model": "old"}), encoding="utf-8")
    files = [led / QNIGHT, led / QGEN, led / QSLEEP]
    before = _fingerprint(files)
    monkeypatch.setattr(rw, "HOME", tmp_path, raising=False)
    monkeypatch.setattr(rw, "_bind_api_globals", lambda: None)
    calls = []
    _forward_spy(monkeypatch, calls)
    result = rw._pipeline_backend({"target": "qnight", "backend": "api"}, control_token="")
    _refusal(result)
    assert calls == []                      # refusal precedes the forward (15.5)
    assert _fingerprint(files) == before    # no disk read or write, absent stays absent


def test_qsleep_refusal_checks_only_the_single_file(monkeypatch, tmp_path):
    """Only qsleep takes the single-file inventory branch (routes_write.py:3261)."""
    led = _ledger(tmp_path)
    files = [led / QSLEEP]
    before = _fingerprint(files)
    monkeypatch.setattr(rw, "HOME", tmp_path, raising=False)
    monkeypatch.setattr(rw, "_bind_api_globals", lambda: None)
    calls = []
    _forward_spy(monkeypatch, calls)
    result = rw._pipeline_backend({"target": "qsleep", "backend": "api"}, control_token="")
    _refusal(result)
    assert calls == [] and _fingerprint(files) == before


def test_qgen_inventory_else_branch_is_two_files(monkeypatch, tmp_path):
    """Direct _provider_markers call: qgen is NOT the single-file branch (15.5)."""
    led = _ledger(tmp_path)
    (led / QNIGHT).write_text(json.dumps({"backend": "local"}), encoding="utf-8")
    files = [led / QNIGHT, led / QGEN, led / QSLEEP]
    before = _fingerprint(files)
    monkeypatch.setattr(rw, "HOME", tmp_path, raising=False)
    monkeypatch.setattr(rw, "_bind_api_globals", lambda: None)
    markers = rw._provider_markers(led, "qgen")
    assert set(str(p.name) for p in markers) == {QNIGHT, QGEN}
    assert _fingerprint(files) == before


def test_model_required_fires_before_marker_read_when_authenticated(monkeypatch, tmp_path):
    """Ordering IN ADDITION: with the capability, an unresolved model returns
    MODEL_ID_REQUIRED from the config read, still before _provider_markers (15.5).
    """
    led = _ledger(tmp_path)
    files = [led / QNIGHT, led / QGEN, led / QSLEEP]
    before = _fingerprint(files)
    monkeypatch.setattr(rw, "HOME", tmp_path, raising=False)
    monkeypatch.setattr(rw, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(rw, "_qagent_control_refusal", lambda *a, **k: None)
    calls = []
    _forward_spy(monkeypatch, calls)
    result = rw._pipeline_backend({"target": "qnight", "backend": "api"}, control_token="")
    assert result.get("error_name") == "MODEL_ID_REQUIRED"
    assert calls == [] and _fingerprint(files) == before
