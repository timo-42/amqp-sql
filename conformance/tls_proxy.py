"""Run with the postgres_queues.py environment, HAProxy 3.4 and openssl."""

import contextlib
import hashlib
import proton_connection as wire
import os
from pathlib import Path
import selectors
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

import pika
from proton import SSLDomain
from proton.utils import BlockingConnection
from psycopg import sql

from postgres_storage import db


ROOT = Path(__file__).resolve().parents[1]
HEADER = (ROOT / "fuzz/corpus/proxy/tls").read_bytes()
AMQP = b"AMQP\0\0\x09\x01"


@contextlib.contextmanager
def running(*command, env=None):
    with subprocess.Popen(command, env=env, stderr=subprocess.PIPE, text=True) as process:
        try:
            yield process
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                raise
            if process.returncode not in (0, -15):
                raise RuntimeError(process.stderr.read())


class TLS(unittest.TestCase):
    def setUp(self):
        admin = db("postgres")
        self.addCleanup(admin.close)
        name = "amqp_tls_" + uuid.uuid4().hex
        ident = sql.Identifier(name)
        admin.execute(sql.SQL("CREATE DATABASE {}").format(ident))
        self.addCleanup(admin.execute, sql.SQL("DROP DATABASE {}").format(ident))
        self.env = dict(os.environ, PGDATABASE=name)
        subprocess.run([binary, "migrate"], env=self.env, check=True, timeout=30)
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path = self.directory / "broker.sock"

    def start(self, uid, mutual=False):
        process = self.enterContext(running(
            binary, "serve",
            "--postgres", "--accounts", "--metrics", "off", "--max-connections", "8",
            "--max-handshakes", "2", "--max-handshakes-per-ip", "1",
            "--mtls-proxy" if mutual else "--tls-proxy", f"{uid}:{self.path}", env=self.env))
        with selectors.DefaultSelector() as selector:
            selector.register(process.stderr, selectors.EVENT_READ)
            self.assertTrue(selector.select(timeout=10))
            self.assertIn("listening on", process.stderr.readline())

    def local(self, data):
        client = self.enterContext(socket.socket(socket.AF_UNIX))
        client.settimeout(3)
        client.connect(str(self.path))
        client.sendall(data)
        return client

    def rejected(self, client):
        try:
            self.assertEqual(client.recv(1), b"")
        except ConnectionResetError:
            pass

    def test_configuration(self):
        proxy = ["--tls-proxy", f"{os.getuid()}:{self.path}"]
        for flags in (["--test-mode"], ["--accounts", "--postgres", "--listen", "127.0.0.1:0"],
                      ["--accounts", "--postgres", *proxy]):
            result = subprocess.run([binary, "serve", *proxy, *flags], env=self.env,
                                    capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 2)
        self.directory.chmod(0o770)
        result = subprocess.run([binary, "serve", "--accounts", "--postgres", *proxy],
                                env=self.env, capture_output=True, timeout=5)
        self.assertIn(b"cannot listen", result.stderr)
        self.assertFalse(self.path.exists())

    def test_uid(self):
        self.start(os.getuid() + 1)
        self.rejected(self.local(HEADER + AMQP))

    def test_admission(self):
        self.start(os.getuid())
        self.rejected(self.local(AMQP * 2))
        self.rejected(self.local(HEADER[:31] + bytes(1) + HEADER[32:] + AMQP))
        stalled = self.local(HEADER[:3])
        first = self.local(HEADER + AMQP)
        self.assertEqual(first.recv(1), b"\x01")
        self.rejected(self.local(HEADER[:1]))
        stalled.close()
        time.sleep(0.1)
        self.rejected(self.local(HEADER + AMQP))
        other = self.local(HEADER[:19])
        other.sendall(b"\x02" + HEADER[20:] + AMQP)
        self.assertEqual(other.recv(1), b"\x01")

    def test_deadline(self):
        self.start(os.getuid())
        stalled = self.local(HEADER[:1])
        stalled.settimeout(13)
        start = time.monotonic()
        time.sleep(2)
        stalled.sendall(HEADER[1:])
        self.rejected(stalled)
        self.assertTrue(9 < time.monotonic() - start < 11.8)

    def proxy(self, mutual=False):
        for command, password in [("set-password", b"secret"), ("grant-root", None)]:
            subprocess.run([binary, command, "alice"], input=password, env=self.env,
                           check=True, timeout=15)
        self.start(os.getuid(), mutual)
        pem, cert = self.directory / "server.pem", self.directory / "cert.crt"
        subprocess.run(["openssl", "req", "-x509", "-nodes", "-newkey", "ec",
                        "-pkeyopt", "ec_paramgen_curve:prime256v1", "-days", "1",
                        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
                        "-out", cert, "-keyout", pem], timeout=10, check=True)
        with pem.open("ab") as f:
            f.write(cert.read_bytes())
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1", 0))
            port = reserve.getsockname()[1]
        cfg = self.directory / "haproxy.cfg"
        profile = "haproxy-mtls.cfg" if mutual else "haproxy.cfg"
        cfg.write_text((ROOT / "deploy" / profile).read_text()
                       .replace("/etc/haproxy/clients.crt", str(self.directory / "clients.crt"))
                       .replace("/etc/haproxy/accounts.map", str(self.directory / "accounts.map"))
                       .replace(":5671", f"127.0.0.1:{port}")
                       .replace("/etc/haproxy/amqps.pem", str(pem))
                       .replace("/run/amqp-sql/amqps.sock", str(self.path)))
        self.enterContext(running("haproxy", "-db", "-f", cfg))
        for _ in range(50):
            try:
                raw = socket.create_connection(("127.0.0.1", port), timeout=2)
                break
            except ConnectionRefusedError:
                time.sleep(0.1)
        else:
            self.fail("proxy startup")
        with raw, self.assertRaises(ssl.SSLCertVerificationError):
            ssl.create_default_context().wrap_socket(raw, server_hostname="localhost")
        return port, cert

    def test_tls(self):
        port, cert = self.proxy()
        ctx = ssl.create_default_context(cafile=str(cert))
        address = ("127.0.0.1", port)
        with socket.create_connection(address, timeout=13) as stalled:
            start = time.monotonic()
            stalled.sendall(b"\x16")
            self.rejected(stalled)
            self.assertTrue(9 < time.monotonic() - start < 13)
        with socket.create_connection(address, timeout=3) as raw:
            with ctx.wrap_socket(raw, server_hostname="localhost") as secure:
                self.assertEqual(secure.version(), "TLSv1.3")
                secure.sendall(AMQP)
                self.assertEqual(secure.recv(1), b"\x01")
        ctx.maximum_version = ssl.TLSVersion.TLSv1_2
        params = pika.ConnectionParameters(
            host="127.0.0.1", port=port, ssl_options=pika.SSLOptions(ctx, "localhost"),
            credentials=pika.PlainCredentials("alice", "secret"), stack_timeout=10)
        params.credentials = pika.PlainCredentials("alice", "bad")
        with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
            pika.BlockingConnection(params)
        params.credentials = pika.PlainCredentials("alice", "secret")
        with pika.BlockingConnection(params) as connection:
            channel = connection.channel()
            channel.queue_declare("work", durable=True)
            channel.confirm_delivery()
            channel.basic_publish("", "work", b"secure")
        domain = SSLDomain(SSLDomain.MODE_CLIENT)
        domain.set_trusted_ca_db(str(cert))
        domain.set_peer_authentication(SSLDomain.VERIFY_PEER_NAME)
        client = BlockingConnection(f"amqps://alice:secret@localhost:{port}",
                                    ssl_domain=domain, timeout=8, allowed_mechs="PLAIN")
        try:
            receiver = client.create_receiver("work")
            message = receiver.receive(timeout=5)
            self.assertEqual(bytes(message.body), b"secure")
            receiver.accept()
        finally:
            client.close()

    def test_external_boundary(self):
        for command, password in [("set-password", b"secret"), ("grant-root", None)]:
            subprocess.run([binary, command, "alice"], input=password, env=self.env,
                           check=True, timeout=15)
        subprocess.run([binary, "set-user-max-connections", "alice", "1"],
                       env=self.env, check=True, timeout=15)
        self.start(os.getuid(), True)
        header = (ROOT / "fuzz/corpus/proxy/mutual").read_bytes()
        self.rejected(self.local(HEADER + wire.SASL))
        self.rejected(self.local(header[:31] + b"\x05" + header[32:] + wire.SASL))

        def attempt(fields, ok=False):
            conn = self.local(header + wire.SASL)
            self.assertEqual(conn.recv(8, socket.MSG_WAITALL), wire.SASL)
            self.assertEqual(wire.receive(conn), wire.frame(0x40, 1, b"\xe0\x0b\x01\xa3\x08EXTERNAL"))
            conn.sendall(wire.frame(0x41, 2, fields))
            self.assertEqual(wire.receive(conn), wire.frame(0x44, 1, bytes([0x50, int(not ok)])))
            return conn

        mechanism = b"\xa3\x08EXTERNAL\xa0"
        attempt(mechanism + b"\x03bob")
        attempt(b"\xa3\x05PLAIN\xa0\x0d\0alice\0secret")
        active = attempt(mechanism + b"\x05alice", True)
        active.sendall(wire.AMQP + wire.frame(0x10, 1, b"\xa1\x01x"))
        self.assertEqual(active.recv(8, socket.MSG_WAITALL), wire.AMQP)
        self.assertEqual(wire.receive(active)[10], 0x10)
        attempt(mechanism + b"\0")
        subprocess.run([binary, "revoke-root", "alice"], env=self.env, check=True, timeout=15)
        active.settimeout(6)
        self.assertIn(b"amqp:connection:forced", wire.receive(active))

    def test_ordinary_proxy_ignores_certificate(self):
        self.start(os.getuid())
        header = (ROOT / "fuzz/corpus/proxy/mutual").read_bytes()
        sock = self.local(header + wire.SASL)
        self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.SASL)
        self.assertEqual(wire.receive(sock), wire.frame(0x40, 1, wire.PLAIN))
        sock.sendall(wire.frame(0x41, 2, b"\xa3\x08EXTERNAL\xa0\x00"))
        self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\x01"))

    def test_external(self):
        cert = self.directory / "client.crt"
        key = self.directory / "client.key"
        trust = self.directory / "clients.crt"
        for name in ("client", "unmapped"):
            subprocess.run(["openssl", "req", "-x509", "-nodes", "-newkey", "ec",
                            "-pkeyopt", "ec_paramgen_curve:prime256v1", "-days", "1",
                            "-subj", "/CN=unrelated", "-out", self.directory / f"{name}.crt",
                            "-keyout", self.directory / f"{name}.key"], timeout=10, check=True)
        trust.write_bytes(cert.read_bytes() + (self.directory / "unmapped.crt").read_bytes())
        fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert(cert.read_text())).hexdigest()
        (self.directory / "accounts.map").write_text(f"{fingerprint} account:alice\n")
        port, server = self.proxy(True)
        ctx = ssl.create_default_context(cafile=str(server))
        ctx.load_cert_chain(cert, key)
        params = pika.ConnectionParameters(
            host="127.0.0.1", port=port, ssl_options=pika.SSLOptions(ctx, "localhost"),
            credentials=pika.credentials.ExternalCredentials(), stack_timeout=10)
        with pika.BlockingConnection(params) as connection:
            channel = connection.channel()
            channel.queue_declare("work", durable=True)
            channel.confirm_delivery()
            channel.basic_publish("", "work", b"mapped", pika.BasicProperties(user_id="alice"))
        domain = SSLDomain(SSLDomain.MODE_CLIENT)
        domain.set_trusted_ca_db(str(server))
        domain.set_credentials(str(cert), str(key), None)
        domain.set_peer_authentication(SSLDomain.VERIFY_PEER_NAME)
        client = BlockingConnection(f"amqps://localhost:{port}", ssl_domain=domain,
                                    timeout=8, allowed_mechs="EXTERNAL")
        try:
            receiver = client.create_receiver("work")
            message = receiver.receive(timeout=5)
            self.assertEqual(bytes(message.body), b"mapped")
            receiver.accept()
        finally:
            client.close()
        for name in (None, "unmapped"):
            bad = ssl.create_default_context(cafile=str(server))
            if name:
                bad.load_cert_chain(self.directory / f"{name}.crt", self.directory / f"{name}.key")
            with socket.create_connection(("127.0.0.1", port), timeout=3) as raw:
                try:
                    with bad.wrap_socket(raw, server_hostname="localhost") as sock:
                        sock.sendall(AMQP)
                        self.rejected(sock)
                except (ssl.SSLError, ConnectionResetError):
                    pass
        subprocess.run([binary, "revoke-root", "alice"], env=self.env, check=True, timeout=15)
        with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
            pika.BlockingConnection(params)


if __name__ == "__main__":
    binary = sys.argv.pop(1)
    unittest.main()
