"""Retry a transport failure on the separately routed Windows executable.

TLS, HTTP/FTP, the provider allowlist, and request accounting stay in the
calling process. The selected executable carries only the TCP connection.
"""

import json
import os
import socket
import ssl
import subprocess
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from functools import wraps
from http.client import IncompleteRead
from importlib import import_module
from pathlib import Path
from threading import Lock
from urllib.error import HTTPError

from .approvals import HOSTS, NotApproved
from .roots import roots

_route = ContextVar('heliodata_vpn_route', default=None)
_direct_connect = socket.socket.connect
_direct_resolve = None
_install_lock = Lock()
_relay_script = Path(__file__).with_name('vpn_relay.py')


def route_directory():
    return roots().scratch / 'vpn-route'


def enabled_worker():
    if os.name != 'nt':
        return None
    directory = route_directory()
    worker = directory / 'heliodata-vpn.exe'
    return worker if (directory / 'enabled').is_file() and worker.is_file() else None


def using_vpn():
    return _route.get() is not None


def is_relay_socket(sock):
    return relay_destination(sock) is not None


def relay_destination(sock):
    route = _route.get()
    if route is None or sock is None:
        return None
    with suppress(OSError, IndexError):
        host, port, *_ = sock.getpeername()
        if host in ('127.0.0.1', '::1'):
            return route.destinations.get(port)
    return None


class RelayRoute:
    def __init__(self, worker):
        self.worker = worker
        self.relays = []
        self.destinations = {}
        self.hosts = {}

    def connect(self, sock, address, host=None):
        family = sock.family
        loopback = '::1' if family == socket.AF_INET6 else '127.0.0.1'
        timeout = sock.gettimeout()
        timeout = min(20, timeout) if timeout is not None and timeout > 0 else 20
        upstream = (host, *address[1:]) if host else address
        child = subprocess.Popen(
            [str(self.worker), '-I', '-S', str(_relay_script), json.dumps((family, upstream, timeout))],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0,
        )
        self.relays.append(child)
        with child.stdout:
            line = child.stdout.readline()
        if not line:
            raise ConnectionError('VPN relay did not start')
        result = json.loads(line)
        if 'error' in result:
            raise ConnectionError(result['error'])
        port = result['port']
        self.destinations[port] = address
        return _direct_connect(sock, (loopback, port))

    def close(self):
        for child in self.relays:
            if child.poll() is None:
                with suppress(ProcessLookupError):
                    child.terminate()
        for child in self.relays:
            child.wait()


def _connect(sock, address):
    route = _route.get()
    if route is not None and sock.family in (socket.AF_INET, socket.AF_INET6) and sock.type == socket.SOCK_STREAM:
        host = route.hosts.get(address[0])
        if host is None and address[0].lower() in HOSTS:
            host = address[0]
        if host is not None:
            return route.connect(sock, address, host)
    return _direct_connect(sock, address)


def _resolve(host, *args, **kwargs):
    results = _direct_resolve(host, *args, **kwargs)
    route = _route.get()
    if route is not None and isinstance(host, str) and host.lower() in HOSTS:
        # NordVPN may present synthetic private addresses. Match the allowed provider name,
        # then resolve that name again inside the child rather than passing A's address to B.
        route.hosts.update((address[0], host) for _, _, _, _, address in results)
    return results


@contextmanager
def via_vpn(worker):
    global _direct_resolve
    with _install_lock:
        if socket.getaddrinfo is not _resolve:
            _direct_resolve = socket.getaddrinfo
            socket.getaddrinfo = _resolve
        socket.socket.connect = _connect
    route = RelayRoute(worker)
    token = _route.set(route)
    try:
        yield
    finally:
        _route.reset(token)
        route.close()


def _transport_failure(error, seen=None):
    if seen is None:
        seen = set()
    if id(error) in seen or getattr(error, '_heliodata_vpn_attempted', False):
        return False
    seen.add(id(error))
    if isinstance(error, (HTTPError, NotApproved, ssl.SSLCertVerificationError, socket.gaierror)):
        return False
    if getattr(getattr(error, 'response', None), 'status_code', None) is not None or type(error).__name__ == 'RequestDeadline':
        return False
    if isinstance(error, (ConnectionError, TimeoutError, IncompleteRead)):
        return True
    if isinstance(error, ssl.SSLEOFError) or (isinstance(error, ssl.SSLError) and getattr(error, 'reason', None) == 'UNEXPECTED_EOF_WHILE_READING'):
        return True
    if error.__class__.__module__.startswith(('urllib3.', 'requests.')) and type(error).__name__ in (
        'ConnectTimeout', 'ReadTimeout', 'ConnectTimeoutError', 'ReadTimeoutError', 'ChunkedEncodingError',
    ):
        return True
    linked = (getattr(error, 'reason', None), error.__cause__, *error.args)
    return any(isinstance(inner, BaseException) and _transport_failure(inner, seen) for inner in linked)


def with_vpn_fallback(operation, *args, **kwargs):
    if using_vpn():
        return operation(*args, **kwargs)
    worker = enabled_worker()
    if worker is None:
        return operation(*args, **kwargs)

    import_module('.request_guard', __package__)  # Installs shared accounting once for both routes.
    try:
        return operation(*args, **kwargs)
    except Exception as direct_error:
        if not _transport_failure(direct_error):
            raise
        try:
            with via_vpn(worker):
                return operation(*args, **kwargs)
        except Exception as vpn_error:
            vpn_error._heliodata_vpn_attempted = True
            raise vpn_error from direct_error


def vpn_fallback(operation):
    @wraps(operation)
    def run(*args, **kwargs):
        return with_vpn_fallback(operation, *args, **kwargs)
    return run
