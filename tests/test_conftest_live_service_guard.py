"""The suite blocks live services even when callers swallow connection errors."""
import socket

import pytest

import conftest


@pytest.mark.parametrize("addr, expected", [
    (("127.0.0.1", 8088), "127.0.0.1:8088"),
    (("::1", 8082, 0, 0), "::1:8082"),
    (("localhost", 8093), "localhost:8093"),
    (("example.com", 80), "example.com:80"),
    (("127.0.0.1", 54321), None),
    ("/tmp/x.sock", None),
    (("127.0.0.1", "x"), None),
])
def test_blocked_address_classifies_services_and_network(addr, expected):
    assert conftest._blocked_address(addr) == expected


@pytest.mark.parametrize("method", ["connect", "connect_ex"])
def test_guard_blocks_before_connecting_and_records_hit(request, method):
    hits = request.getfixturevalue("_no_live_service_connect")
    with socket.socket() as sock:
        with pytest.raises(PermissionError, match="test reached a live service or the network:"):
            getattr(sock, method)(("127.0.0.1", 8088))
    assert hits == ["127.0.0.1:8088"]
    hits.clear()


def test_guard_patches_both_connect_methods():
    assert socket.socket.connect is not conftest._REAL_CONNECT
    assert socket.socket.connect_ex is not conftest._REAL_CONNECT_EX


@pytest.mark.allow_live_service
def test_marker_leaves_real_methods_without_connecting(request):
    assert socket.socket.connect is conftest._REAL_CONNECT
    assert socket.socket.connect_ex is conftest._REAL_CONNECT_EX
    assert request.getfixturevalue("_no_live_service_connect") == []


def test_guard_allows_ephemeral_loopback_listener(request):
    hits = request.getfixturevalue("_no_live_service_connect")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        with socket.socket() as client:
            client.settimeout(2)
            client.connect(listener.getsockname())
    assert hits == []
