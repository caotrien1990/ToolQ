# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""QSAVE S10 - M14 forward-split verification (plan S10(A), draft 15.6).

WHY: draft 8.1 split the decode step from the transport step inside
`_qagent_forward`, so a 200 response with an undecodable body maps to
QAGENT_BAD_RESPONSE (NOT QAGENT_DOWN), a network failure maps to QAGENT_DOWN,
and a non-dict success payload maps to QAGENT_BAD_RESPONSE through the envelope
without raising. The upstream is an in-process urllib stub (tests/qsave_stub_upstream.py);
no socket is bound and no live q_agent is touched (plan S10(D)).
"""
import json

from clm_lib import routes_write as rw
import qsave_stub_upstream as stub


DOWN = {"ok": False, "error_name": "QAGENT_DOWN"}
BAD = {"ok": False, "error_name": "QAGENT_BAD_RESPONSE"}


def test_undecodable_200_body_is_bad_response_not_down(monkeypatch):
    s = stub.StubUpstream(stub.undecodable_body_replies()).install(monkeypatch)
    packet = rw._qagent_forward("PUT", "/api/v2/provider/config", {"target": "qnight"})
    assert packet["ok"] is False and packet["error_name"] == "QAGENT_BAD_RESPONSE"
    assert packet["error"] == "Provider returned a body that could not be decoded"
    assert "QAGENT_DOWN" not in json.dumps(packet)
    assert stub.provider_puts(s) and s.calls[0][0] == "PUT"


def test_unparseable_json_200_body_is_bad_response(monkeypatch):
    stub.StubUpstream(stub.unparseable_json_replies()).install(monkeypatch)
    packet = rw._qagent_forward("PUT", "/api/v2/provider/config", {})
    assert packet["error_name"] == "QAGENT_BAD_RESPONSE"


def test_non_object_success_payload_maps_via_envelope_without_raising(monkeypatch):
    stub.StubUpstream(stub.non_object_replies()).install(monkeypatch)
    packet = rw._qagent_forward("GET", "/api/v2/provider/config")
    assert packet["error_name"] == "QAGENT_BAD_RESPONSE"
    assert packet["error"] == "Provider returned a non-object response"


def test_network_failure_is_qagent_down(monkeypatch):
    def dead(req, timeout=None, **kw):
        raise OSError("stub upstream: connection refused")
    stub.StubUpstream({}).install(monkeypatch, urlopen=dead)
    packet = rw._qagent_forward("PUT", "/api/v2/provider/config", {})
    assert packet["ok"] is False and packet["error_name"] == "QAGENT_DOWN"
    assert "ConnectionRefused" not in packet["error"]


def test_httperror_branch_still_maps_to_http_error(monkeypatch):
    """8.4: the HTTPError branch is UNTOUCHED - a parseable error body keeps its
    own error code through the envelope; it is not re-labelled QAGENT_BAD_RESPONSE.
    """
    replies = {("PUT", "/api/v2/provider/config"):
               (503, b'{"ok": false, "error": {"code": "MODEL_LOADING"}}', "Service Unavailable")}
    stub.StubUpstream(replies).install(monkeypatch)
    packet = rw._qagent_forward("PUT", "/api/v2/provider/config", {})
    assert packet["ok"] is False
    assert packet["error_name"] == "MODEL_LOADING"
    assert "could not be decoded" not in packet.get("error", "")


def test_qsave_forward_split_never_touches_disk(monkeypatch, tmp_path):
    """The split is a pure transport/decode mapping: no provider marker is read.

    Guards the 15.6 contract at the forward boundary itself, so the ordering
    property (draft 15.5) is not accidentally re-derived from a marker read.
    """
    monkeypatch.setattr(rw, "HOME", tmp_path, raising=False)
    monkeypatch.setattr(rw, "_bind_api_globals", lambda: None)
    stub.StubUpstream(stub.undecodable_body_replies()).install(monkeypatch)
    before = sorted(p.name for p in tmp_path.rglob("*"))
    rw._qagent_forward("PUT", "/api/v2/provider/config", {})
    assert sorted(p.name for p in tmp_path.rglob("*")) == before
