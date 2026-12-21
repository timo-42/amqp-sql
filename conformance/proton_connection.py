"""AMQP 1.0 transport interoperability and malformed frame tests."""
import contextlib
import socket
import struct
import subprocess
import sys
import time
import unittest

from proton import Endpoint, symbol
from proton.utils import BlockingConnection

from pika_connection import broker, connect as pika_connect, probe

SASL = b"AMQP\x03\x01\x00\x00"
AMQP = b"AMQP\x00\x01\x00\x00"
PLAIN = b"\xe0\x08\x01\xa3\x05PLAIN"
TEST_AUTH = b"\xe0\x12\x02\xa3\x05PLAIN\x09ANONYMOUS"
EMPTY = b"\0\0\0\x08\x02\0\0\0"


def frame(code, count, fields, channel=0, payload=b""):
    body = bytes([0, 0x53, code, 0xc0, 1 + len(fields), count]) + fields + payload
    return struct.pack(">IBBH", 8 + len(body), 2, int(code >= 0x40), channel) + body


def receive(sock, frame_max=512):
    header = sock.recv(8, socket.MSG_WAITALL)
    size, offset, _, _ = struct.unpack(">IBBH", header)
    if not 8 <= offset * 4 <= size <= frame_max:
        raise ValueError("invalid server frame")
    return header + sock.recv(size - 8, socket.MSG_WAITALL)


def connect(port):
    return socket.create_connection(("127.0.0.1", port), timeout=3)


class Transport(unittest.TestCase):
    def init(self, sock, response=b"\0guest\0guest"):
        sock.sendall(SASL)
        self.assertEqual(sock.recv(8, socket.MSG_WAITALL), SASL)
        self.assertIn(receive(sock), [frame(0x40, 1, mechanisms) for mechanisms in (PLAIN, TEST_AUTH)])
        sock.sendall(frame(0x41, 2, b"\xa3\x05PLAIN\xa0" + bytes([len(response)]) + response))

    def test_admission_accept_pacing_and_recovery(self):
        with broker(binary, "--test-mode", "--max-connections", "80",
                    "--max-handshakes", "70", "--max-handshakes-per-ip", "70",
                    "--accept-rate", "10") as port:
            with contextlib.ExitStack() as stack:
                start = time.monotonic()
                sockets = [stack.enter_context(connect(port)) for _ in range(68)]
                for sock in sockets:
                    sock.sendall(SASL)
                for sock in sockets:
                    self.assertEqual(sock.recv(8, socket.MSG_WAITALL), SASL)
                    receive(sock)
                self.assertGreaterEqual(time.monotonic() - start, .39)
            with pika_connect(port) as fresh:
                fresh.channel().close()

    def test_admission_configuration(self):
        for flag, value in (("--max-handshakes", "0"), ("--max-handshakes-per-ip", "1025"),
                            ("--sasl-rate", "-1"), ("--sasl-rate-per-ip", "1000000001"),
                            ("--accept-rate", "0")):
            result = subprocess.run([binary, "serve", flag, value], capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 2)
        with broker(binary, "--test-mode", "--max-connections", "8",
                    "--max-handshakes", "1", "--sasl-rate", "20",
                    "--sasl-rate-per-ip", "2") as port:
            with connect(port) as pending:
                pending.sendall(SASL)
                self.assertEqual(pending.recv(8, socket.MSG_WAITALL), SASL)
                receive(pending)
                with socket.create_connection(("127.0.0.1", port), timeout=2,
                                              source_address=("127.0.0.2", 0)) as excess:
                    self.assertEqual(excess.recv(1), b"")
                pending.sendall(frame(0x41, 2, b"\xa3\x05PLAIN\xa0\x0c\0guest\0guest"))
                self.assertEqual(receive(pending), frame(0x44, 1, b"\x50\0"))
                pending.sendall(AMQP + frame(0x10, 1, b"\xa1\x01x"))
                self.assertEqual(pending.recv(8, socket.MSG_WAITALL), AMQP)
                self.assertEqual(receive(pending)[10], 0x10)
                with pika_connect(port) as second:
                    second.channel().close()

    def test_admission_isolates_incomplete_handshakes(self):
        with broker(binary, "--test-mode", "--max-connections", "64", observe=True) as (port, http, _):
            with pika_connect(port) as established, contextlib.ExitStack() as stack:
                for _ in range(32):
                    sock = stack.enter_context(connect(port))
                    sock.sendall(SASL)
                    self.assertEqual(sock.recv(8, socket.MSG_WAITALL), SASL)
                    receive(sock)
                with connect(port) as excess:
                    self.assertEqual(excess.recv(1), b"")
                with socket.create_connection(("127.0.0.1", port), timeout=2,
                                              source_address=("127.0.0.2", 0)) as other:
                    self.init(other)
                    self.assertEqual(receive(other), frame(0x44, 1, b"\x50\0"))
                established.channel().close()
                time.sleep(.15)
                snapshot = probe(http, "/metrics")[1]
                self.assertIn(b"amqp_sql_handshakes 32\n", snapshot)
                self.assertIn(b"amqp_sql_connections_refused_total 1\n", snapshot)
            for _ in range(30):
                if b"amqp_sql_handshakes 0\n" in probe(http, "/metrics")[1]:
                    break
                time.sleep(.05)
            with pika_connect(port) as fresh:
                fresh.channel().close()

    def test_admission_shared_sasl_budget(self):
        with broker(binary, "--test-mode", "--max-connections", "64", observe=True) as (port, http, _):
            with contextlib.ExitStack() as stack:
                sockets = [stack.enter_context(connect(port)) for _ in range(12)]
                for sock in sockets:
                    sock.sendall(SASL)
                    self.assertEqual(sock.recv(8, socket.MSG_WAITALL), SASL)
                    receive(sock)
                start = time.monotonic()
                for i, sock in enumerate(sockets):
                    auth = b"\0other\0wrong" if i % 2 else b"\0guest\0wrong"
                    sock.sendall(frame(0x41, 2, b"\xa3\x05PLAIN\xa0" + bytes([len(auth)]) + auth))
                for sock in sockets:
                    self.assertEqual(receive(sock), frame(0x44, 1, b"\x50\x01"))
                self.assertGreaterEqual(time.monotonic() - start, .74)
                time.sleep(.1)
                snapshot = probe(http, "/metrics")[1]
                self.assertIn(b"amqp_sql_authentication_failures_total 12\n", snapshot)
                self.assertNotIn(b"amqp_sql_authentication_deferrals_total 0\n", snapshot)
            # Charge a full burst with successful AMQP 1.0 SASL frames,
            # then request a 0-9-1 login from the same IP.
            time.sleep(1)
            with contextlib.ExitStack() as stack:
                sockets = [stack.enter_context(connect(port)) for _ in range(8)]
                start = time.monotonic()
                for sock in sockets:
                    self.init(sock)
                    self.assertEqual(receive(sock), frame(0x44, 1, b"\x50\0"))
                with pika_connect(port) as fresh:
                    self.assertGreaterEqual(time.monotonic() - start, .12)
                    fresh.channel().close()

    def test_broker_identity(self):
        version = subprocess.check_output([binary, "--version"], text=True, timeout=5).strip()
        product, release = version.split()
        self.assertEqual(product, "amqp-sql")
        expected = {"product": product, "version": release, "platform": "Rust"}
        with broker(binary, "--test-mode", "--max-connections", "8", observe=True,
                    expected_version=release) as (port, http, _):
            with pika_connect(port) as basic:
                for key, value in expected.items():
                    self.assertEqual(basic._impl.server_properties[key], value)
            with contextlib.closing(BlockingConnection(
                    f"amqp://guest:guest@127.0.0.1:{port}", timeout=5, allowed_mechs="PLAIN",
                    allow_insecure_mechs=True)) as client:
                props = client.conn.remote_properties
                self.assertTrue(all(isinstance(key, symbol) for key in props))
                for key, value in expected.items():
                    self.assertEqual(props[symbol(key)], value)
            status, body = probe(http, "/metrics")
            self.assertEqual(status, 200)
            self.assertIn(f'amqp_sql_build_info{{version="{release}"}} 1'.encode(), body.splitlines())

    def test_proton_sessions_and_channel_reuse(self):
        with broker(binary, "--test-mode") as port:
            c = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                   allowed_mechs="PLAIN", allow_insecure_mechs=True,
                                   heartbeat=2, virtual_host="vhost:/",
                                   properties={symbol("client"): {"list": [True, 123, "test"]}})
            try:
                self.assertEqual(c.conn.remote_container, "amqp-sql")
                self.assertEqual(c.conn.transport.remote_max_frame_size, 131072)
                for _ in range(2):
                    sessions = [c.conn.session() for _ in range(3)]
                    for session in sessions:
                        session.open()
                    c.wait(lambda: all(s.state & Endpoint.REMOTE_ACTIVE for s in sessions))
                    for session in reversed(sessions):
                        session.close()
                    c.wait(lambda: all(s.state & Endpoint.REMOTE_CLOSED for s in sessions))
            finally:
                c.close()

    def test_pipeline_and_idle_heartbeat(self):
        with broker(binary, "--test-mode") as port, connect(port) as sock:
            self.init(sock)
            self.assertEqual(receive(sock), frame(0x44, 1, b"\x50\0"))
            request = frame(0x10, 5, b"\xa1\x01c\x40\x40\x40\x70\0\0\x03\xe8")
            sock.sendall(AMQP + request + EMPTY)
            self.assertEqual(sock.recv(8, socket.MSG_WAITALL), AMQP)
            self.assertEqual(receive(sock)[8:11], b"\x00\x53\x10")
            self.assertEqual(receive(sock), EMPTY)
            sock.sendall(frame(0x18, 0, b""))
            self.assertEqual(receive(sock), frame(0x18, 0, b""))
            self.assertEqual(sock.recv(1), b"")

    def test_anonymous_is_loopback_test_only(self):
        for flags, allowed in [((), False), (("--test-mode",), True)]:
            with broker(binary, *flags) as port, connect(port) as sock:
                sock.sendall(SASL)
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), SASL)
                self.assertEqual(receive(sock), frame(0x40, 1, TEST_AUTH if allowed else PLAIN))
                sock.sendall(frame(0x41, 1, b"\xa3\x09ANONYMOUS"))
                self.assertEqual(receive(sock), frame(0x44, 1, bytes([0x50, int(not allowed)])))

    def test_authentication_and_vhost(self):
        for flags, auth in [((), b"\0guest\0guest"), (("--test-mode",), b"\0guest\0bad"),
                            (("--test-mode",), b"other\0guest\0guest")]:
            with broker(binary, *flags) as port, connect(port) as sock:
                start = time.monotonic()
                self.init(sock, auth)
                self.assertEqual(receive(sock), frame(0x44, 1, b"\x50\x01"))
                self.assertGreaterEqual(time.monotonic() - start, 0.24)
                self.assertEqual(sock.recv(1), b"")
        with broker(binary, "--test-mode") as port, connect(port) as sock:
            self.init(sock)
            self.assertEqual(receive(sock), frame(0x44, 1, b"\x50\0"))
            sock.sendall(AMQP + frame(0x10, 2, b"\xa1\x01c\xa1\x0bvhost:other"))
            self.assertEqual(sock.recv(8, socket.MSG_WAITALL), AMQP)
            self.assertEqual(receive(sock)[8:11], b"\0\x53\x10")
            self.assertIn(b"amqp:unauthorized-access", receive(sock))
            sock.sendall(frame(0x18, 0, b""))
            self.assertEqual(sock.recv(1), b"")

    def test_transport_error_replies(self):
        valid = frame(0x10, 1, b"\xa1\x01c")
        framing = b"amqp:connection:framing-error"
        decode = b"amqp:decode-error"
        with broker(binary, "--test-mode") as port:
            for request, condition in [
                (frame(0x10, 0, b""), decode),
                (frame(0x10, 1, b"\xa1\x01c", 1), framing),
                (frame(0x10, 3, b"\xa1\x01c@\x70\0\0\x01\xff"), framing),
                (valid + frame(0x11, 0, b""), decode),
                (valid + frame(0x11, 4, b"@CCC", 65535), framing),
            ]:
                with self.subTest(request=request), connect(port) as sock:
                    self.init(sock)
                    self.assertEqual(receive(sock), frame(0x44, 1, b"\x50\0"))
                    sock.sendall(AMQP + request)
                    self.assertEqual(sock.recv(8, socket.MSG_WAITALL), AMQP)
                    self.assertEqual(receive(sock)[8:11], b"\0S\x10")
                    close = receive(sock)
                    self.assertEqual(close[8:11], b"\0S\x18")
                    self.assertTrue(close.endswith(condition), close)
                    sock.sendall(frame(0x18, 0, b""))
                    self.assertEqual(sock.recv(1), b"")

    def test_directional_frame_limits(self):
        for maximum, connections in [(4096, 32), (131072, 1024), (1048576, 128)]:
            with broker(binary, "--test-mode", "--allow-direct-amqp10", "--frame-max", str(maximum),
                        "--max-connections", str(connections)) as port:
                self.check_frame_limit(port, maximum)

    def check_frame_limit(self, port, maximum):
        for offer in [512, 4096, 131072, 0xffffffff]:
            with self.subTest(offer=offer), connect(port) as sock:
                sock.sendall(AMQP + frame(0x10, 3, b"\xa1\x01c@p" + struct.pack(">I", offer)))
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), AMQP)
                limit = maximum
                self.assertEqual(receive(sock)[26:30], struct.pack(">I", limit))
                # The broker can reject the prefix without waiting for the body.
                sock.sendall(struct.pack(">IBBH", limit+1, 2, 0, 0))
                self.assertTrue(receive(sock).endswith(b"amqp:connection:framing-error"))
                self.assertEqual(sock.recv(1), b"")

    def test_invalid_prefix_after_open(self):
        with broker(binary, "--test-mode", "--allow-direct-amqp10") as port:
            for length, offset, kind in [(0, 2, 0), (7, 2, 0), (8, 1, 0), (8, 3, 0),
                                         (8, 2, 1), (131073, 2, 0), (0xffffffff, 2, 0)]:
                with self.subTest(length=length, offset=offset, kind=kind), connect(port) as sock:
                    sock.sendall(AMQP + frame(0x10, 1, b"\xa1\x01c"))
                    self.assertEqual(sock.recv(8, socket.MSG_WAITALL), AMQP)
                    self.assertEqual(receive(sock)[10], 0x10)
                    sock.sendall(struct.pack(">IBBH", length, offset, kind, 0))
                    close = receive(sock)
                    self.assertEqual(close[10], 0x18)
                    self.assertTrue(close.endswith(b"amqp:connection:framing-error"))
                    self.assertEqual(sock.recv(1), b"")

    def test_direct_open_requires_explicit_loopback_guest(self):
        for flags in [(), ("--accounts", "--postgres"), ("--test-mode", "--listen", "0.0.0.0:0")]:
            result = subprocess.run([binary, "serve", "--allow-direct-amqp10", *flags],
                                    capture_output=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b"--test-mode", result.stderr)
        with broker(binary, "--test-mode", "--allow-direct-amqp10") as port:
            with connect(port) as sock:
                sock.sendall(AMQP + EMPTY + frame(0x10, 2, b"\xa1\x01c\xa1\x0bvhost:other"))
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), AMQP)
                self.assertEqual(receive(sock)[10], 0x10)
                self.assertIn(b"amqp:unauthorized-access", receive(sock))
            with connect(port) as sock:
                sock.sendall(AMQP + struct.pack(">IBBH", 513, 2, 0, 0))
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), AMQP)
                self.assertEqual(sock.recv(1), b"")
            with connect(port) as sock:
                self.init(sock)
                self.assertEqual(receive(sock), frame(0x44, 1, b"\x50\0"))

    def test_direct_open_shared_admission(self):
        with broker(binary, "--test-mode", "--allow-direct-amqp10", observe=True) as (port, http, _):
            with contextlib.ExitStack() as stack:
                sockets = [stack.enter_context(connect(port)) for _ in range(10)]
                start = time.monotonic()
                for sock in sockets:
                    sock.sendall(AMQP + frame(0x10, 1, b"\xa1\x01x"))
                for sock in sockets:
                    self.assertEqual(sock.recv(8, socket.MSG_WAITALL), AMQP)
                    self.assertEqual(receive(sock)[10], 0x10)
                with pika_connect(port):
                    self.assertGreaterEqual(time.monotonic() - start, .36)
                # The HTTP listener reads the most recent event-loop sample.
                for _ in range(30):
                    snapshot = probe(http, "/metrics")[1]
                    if (b"amqp_sql_authentication_deferrals_total 0\n" not in snapshot
                            and b"amqp_sql_handshakes 0\n" in snapshot):
                        break
                    time.sleep(.05)
                self.assertRegex(snapshot, rb"amqp_sql_authentication_deferrals_total [1-9][0-9]*\n")
                self.assertIn(b"amqp_sql_handshakes 0\n", snapshot)

    def test_require_sasl_and_bound_preopen(self):
        with broker(binary, "--test-mode") as port:
            with connect(port) as sock:
                sock.sendall(AMQP)
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), SASL)
                self.assertEqual(sock.recv(1), b"")
            for size, offset, kind, channel in [(513, 2, 1, 0), (8, 3, 1, 0), (8, 2, 0, 0),
                                                (8, 2, 1, 1), (0xffffffff, 2, 1, 0)]:
                with connect(port) as sock:
                    sock.sendall(SASL)
                    self.assertEqual(sock.recv(8, socket.MSG_WAITALL), SASL)
                    receive(sock)
                    sock.sendall(struct.pack(">IBBH", size, offset, kind, channel))
                    self.assertEqual(sock.recv(1), b"")
            with connect(port) as sock:
                self.init(sock)
                receive(sock)
                sock.sendall(AMQP + struct.pack(">IBBH", 513, 2, 0, 0))
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), AMQP)
                self.assertEqual(sock.recv(1), b"")


if __name__ == "__main__":
    binary = sys.argv.pop(1)
    unittest.main()
