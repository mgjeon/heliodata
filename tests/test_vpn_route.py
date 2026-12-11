import socket
import sys
from contextlib import contextmanager
from threading import Thread
from urllib.error import HTTPError, URLError

import pytest

from heliodata import request_guard, vpn_route
from heliodata.approvals import NotApproved
from heliodata.request_guard import JsocLimitExceeded
from heliodata.nrt_bandwidth import RequestDeadline


def test_fallback_uses_second_route_once_on_transport_failure(monkeypatch):
    current = 'A'
    attempts = []

    @contextmanager
    def switch(worker):
        nonlocal current
        assert worker == 'B'
        current = 'B'
        try:
            yield
        finally:
            current = 'A'

    monkeypatch.setattr(vpn_route, 'enabled_worker', lambda: 'B')
    monkeypatch.setattr(vpn_route, 'via_vpn', switch)

    def fetch():
        attempts.append(current)
        if current == 'A':
            raise URLError(ConnectionResetError('connection dropped'))
        return b'provider payload'

    assert vpn_route.with_vpn_fallback(fetch) == b'provider payload'
    assert attempts == ['A', 'B']


@pytest.mark.parametrize('error', [
    HTTPError('https://example.invalid/', 404, 'absent', {}, None),
    NotApproved('blocked provider or already held'),
    JsocLimitExceeded('the shared URL quota is exhausted'),
    RequestDeadline('the listing budget expired'),
])
def test_fallback_does_not_retry_policy_or_http_errors(monkeypatch, error):
    monkeypatch.setattr(vpn_route, 'enabled_worker', lambda: 'B')
    attempted = []

    def fetch():
        attempted.append(True)
        raise error

    with pytest.raises(type(error)) as result:
        vpn_route.with_vpn_fallback(fetch)
    assert result.value is error
    assert attempted == [True]


def test_real_child_relay_preserves_payload_and_original_destination():
    with socket.socket() as server:
        server.bind(('127.0.0.1', 0))
        server.listen()
        server.settimeout(3)
        destination = server.getsockname()

        def echo():
            connection, _ = server.accept()
            with connection:
                connection.sendall(connection.recv(32))

        thread = Thread(target=echo)
        thread.start()
        try:
            with vpn_route.via_vpn(sys._base_executable), socket.socket() as client:
                client.settimeout(3)
                vpn_route._route.get().connect(client, destination)
                assert vpn_route.is_relay_socket(client)
                assert tuple(vpn_route.relay_destination(client)) == destination
                client.sendall(b'provider bytes')
                assert client.recv(32) == b'provider bytes'
        finally:
            thread.join(timeout=4)
        assert not thread.is_alive()


def test_route_keeps_guarded_resolution_after_another_guard_install():
    with vpn_route.via_vpn(sys._base_executable):
        assert socket.getaddrinfo is vpn_route._resolve
    request_guard.install()
    with vpn_route.via_vpn(sys._base_executable):
        assert socket.getaddrinfo is vpn_route._resolve
        assert vpn_route._direct_resolve is request_guard._getaddrinfo
