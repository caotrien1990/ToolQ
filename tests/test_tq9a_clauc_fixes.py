# -*- coding: utf-8 -*-
"""TQ9-A ClauC: verify fixes for bugs #2 #3 #5 #6.

Run: python -m pytest tests/test_tq9a_clauc_fixes.py -v
"""
import ast
import io
import json
import os
import socket
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

root = Path(__file__).resolve().parent.parent
if str(root / "bin") not in sys.path:
    sys.path.insert(0, str(root / "bin"))


# ---------------------------------------------------------------------------
# #5: hold() prunes expired holders before append
# ---------------------------------------------------------------------------
from clm_lib import interactive_hold as ih


def test_hold_prunes_expired_holders(tmp_path):
    """Crashed holder (expired until) should be pruned, not resurrected."""
    gate = tmp_path / "gate.json"
    with patch.object(ih.time, "time", return_value=100):
        old = ih.hold("crashed", gate)
    with patch.object(ih.time, "time", return_value=1000):
        new = ih.hold("new", gate)
        ih.release(new, gate)
    state = json.loads(gate.read_text())
    assert state["holders"] == [], f"holders should be empty after prune, got {state['holders']}"
    assert ih.active(gate) is False, "active() should be False after all holders pruned+released"


# ---------------------------------------------------------------------------
# #6: InteractiveHold.__enter__ fails open
# ---------------------------------------------------------------------------

def test_hold_io_failure_fails_open(tmp_path):
    """PermissionError on gate write must not prevent Ask from running."""
    gate = tmp_path / "failgate.json"
    with patch.object(ih, "_write", side_effect=PermissionError("audit")):
        with ih.InteractiveHold("ask", path=gate):
            pass  # should NOT raise


# ---------------------------------------------------------------------------
# #2: _ask_stream_local forwards images as multimodal content
# ---------------------------------------------------------------------------

def test_stream_images_forwarded(tmp_path):
    """Images from body must appear as multimodal parts in the payload."""
    tree = ast.parse((root / "bin" / "clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    meth = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "_ask_stream_local")
    ns = {}
    exec(compile(ast.Module(body=[meth], type_ignores=[]), "sse_method", "exec"), ns)

    from clm_lib import routes_read as rr
    from clm_lib import admission

    ticket = SimpleNamespace(remaining=lambda: 120, release=lambda: None)
    captured = {}

    class FakeResp:
        def readline(self, size=-1):
            return b""
        def close(self):
            pass

    def fake_url(req, timeout):
        captured["payload"] = json.loads(req.data)
        return FakeResp()

    fake = SimpleNamespace(
        wfile=io.BytesIO(),
        send_response=lambda *a: None,
        send_header=lambda *a: None,
        end_headers=lambda: None,
    )
    body = {
        "question": "describe image",
        "images": ["data:image/png;base64,YQ=="],
    }
    prep_ret = {"ok": True, "result": "prepared",
                "sys_prompt": "s", "user_prompt": "p", "sources": []}
    pool = SimpleNamespace(acquire=lambda r: ticket)
    import urllib.request
    with patch.object(rr, "ask_prepare", return_value=prep_ret), \
         patch.object(admission, "get_pool", return_value=pool), \
         patch.object(urllib.request, "urlopen", side_effect=fake_url):
        ns["_ask_stream_local"](fake, body)

    mc = captured["payload"]["messages"][1]["content"]
    assert isinstance(mc, list), f"user content should be list for images, got {type(mc)}"
    assert any(p.get("type") == "image_url" for p in mc), "should contain image_url part"


# ---------------------------------------------------------------------------
# #3: SSE timeout emits done.ok=false
# ---------------------------------------------------------------------------

def test_stream_timeout_done_ok_false():
    """On socket timeout, done event must have ok=false."""
    tree = ast.parse((root / "bin" / "clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    meth = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "_ask_stream_local")
    ns = {}
    exec(compile(ast.Module(body=[meth], type_ignores=[]), "sse_method", "exec"), ns)

    from clm_lib import routes_read as rr
    from clm_lib import admission

    ticket = SimpleNamespace(remaining=lambda: 120, release=lambda: None)

    class TimeoutResp:
        def readline(self, size=-1):
            raise socket.timeout("injected")
        def close(self):
            pass

    def fake_url(req, timeout):
        return TimeoutResp()

    fake = SimpleNamespace(
        wfile=io.BytesIO(),
        send_response=lambda *a: None,
        send_header=lambda *a: None,
        end_headers=lambda: None,
    )
    prep_ret = {"ok": True, "result": "prepared",
                "sys_prompt": "s", "user_prompt": "p", "sources": []}
    pool = SimpleNamespace(acquire=lambda r: ticket)
    import urllib.request
    with patch.object(rr, "ask_prepare", return_value=prep_ret), \
         patch.object(admission, "get_pool", return_value=pool), \
         patch.object(urllib.request, "urlopen", side_effect=fake_url):
        ns["_ask_stream_local"](fake, {"question": "q"})

    events = fake.wfile.getvalue().decode()
    assert "ASK_LOCAL_IDLE_TIMEOUT" in events, "should emit timeout error"
    for line in events.split("\n"):
        if line.startswith("data:"):
            payload_str = line[5:].strip()
            try:
                data = json.loads(payload_str)
            except Exception:
                continue
            if "result" in data:
                assert data["ok"] is False, f"done.ok should be False on timeout, got {data['ok']}"
                return
    pytest.fail("no done event found in SSE output")