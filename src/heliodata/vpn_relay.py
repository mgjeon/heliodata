"""One TCP relay started under the executable selected in NordVPN."""

import json
import socket
import sys
from contextlib import suppress
from threading import Thread


def forward(source, destination):
    try:
        while data := source.recv(8192):
            destination.sendall(data)
    except OSError:
        pass
    with suppress(OSError):
        destination.shutdown(socket.SHUT_WR)


def main():
    family, address, timeout = json.loads(sys.argv[1])
    loopback = '::1' if family == socket.AF_INET6 else '127.0.0.1'
    with socket.socket(family) as upstream, socket.socket(family) as listener:
        upstream.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
        upstream.settimeout(timeout)
        try:
            upstream.connect(tuple(address))
        except OSError as exc:
            print(json.dumps({'error': str(exc)}), flush=True)
            return
        upstream.settimeout(None)
        listener.bind((loopback, 0))
        listener.listen(1)
        listener.settimeout(10)
        print(json.dumps({'port': listener.getsockname()[1]}), flush=True)
        incoming, _ = listener.accept()
        with incoming:
            incoming.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 8192)
            Thread(target=forward, args=(incoming, upstream), daemon=True).start()
            forward(upstream, incoming)


if __name__ == '__main__':
    main()
