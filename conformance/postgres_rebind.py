"""Inject loss of PostgreSQL's unnamed statement on a private broker socket."""

import contextlib
import os
import socket
import socketserver
import tempfile
import threading
from unittest.mock import patch


def read_exact(sock, size, allow_eof=False):
    # Timeout sockets can return short reads even with MSG_WAITALL.
    data = bytearray()
    for _ in range(size):
        chunk = sock.recv(size - len(data))
        if not chunk:
            if allow_eof and not data:
                return None
            raise ConnectionError("truncated PostgreSQL packet")
        data.extend(chunk)
        if len(data) == size:
            break
    return bytes(data)


def packet(sock, startup=False):
    header = read_exact(sock, 4 if startup else 5, allow_eof=True)
    if not header:
        return None
    size = int.from_bytes(header[-4:], "big")
    if not 4 <= size <= 1 << 20:
        raise ValueError("unexpected PostgreSQL packet size")
    return header + read_exact(sock, size - 4)


def responses(upstream, client):
    for _ in range(256):
        data = packet(upstream)
        if not data:
            raise ConnectionError("missing ReadyForQuery")
        if client is not None:
            client.sendall(data)
        if data[:1] == b"Z":
            return
    raise ValueError("response budget exhausted")


@contextlib.contextmanager
def invalidate_statement(prefix=b""):
    """Issue a simple query between Sync and the first repeated Bind."""
    filename = ".s.PGSQL." + os.environ.get("PGPORT", "5432")
    path = os.path.join(os.environ["PGHOST"], filename)
    injected = []

    class Session(socketserver.BaseRequestHandler):
        def handle(self):
            client = self.request
            client.settimeout(10)
            with socket.socket(socket.AF_UNIX) as upstream:
                upstream.settimeout(10)
                upstream.connect(path)
                upstream.sendall(packet(client, startup=True))
                responses(upstream, client)
                parsed = b""
                fresh = True
                for _ in range(4096):
                    data = packet(client)
                    if not data:
                        return
                    if data[:1] == b"P":
                        parsed = data[6:].split(b"\0", 1)[0]
                    if fresh and data[:1] == b"B" and parsed.startswith(prefix) and not injected:
                        # PostgreSQL invalidates the unnamed statement on Query.
                        # The broker's next Bind then gets a real SQLSTATE 26000.
                        upstream.sendall(b"Q\0\0\0\x0dSELECT 1\0")
                        responses(upstream, None)
                        injected.append(data)
                    upstream.sendall(data)
                    fresh = data[:1] == b"S"
                    if fresh:
                        responses(upstream, client)
                raise ValueError("request budget exhausted")

    with tempfile.TemporaryDirectory() as host, \
            socketserver.ThreadingUnixStreamServer(os.path.join(host, filename), Session) as proxy:
        thread = threading.Thread(target=proxy.serve_forever, args=(.05,), daemon=True)
        thread.start()
        try:
            with patch.dict(os.environ, PGHOST=host):
                yield injected
        finally:
            proxy.shutdown()
            thread.join(2)
