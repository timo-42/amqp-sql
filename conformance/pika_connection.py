"""Local AMQP 0-9-1 interoperability check.

Run with uv run --with pika==1.3.2 conformance/pika_connection.py target/debug/amqp-sql
"""

import contextlib
import http.client
import json
import os
from pathlib import Path
import resource
import selectors
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import pika


@contextlib.contextmanager
def broker(binary, *flags, observe=False, expected_exit=0, nofile=None, pass_fds=(), expected_version=None):
    process = subprocess.Popen(
        [binary, "serve", "--listen", "127.0.0.1:0",
         "--metrics", "127.0.0.1:0" if observe else "off",
         "--shutdown-delay-ms", "0", *flags],
        stderr=subprocess.PIPE,
        pass_fds=pass_fds,
        preexec_fn=(lambda: resource.setrlimit(resource.RLIMIT_NOFILE, nofile)) if nofile else None,
        text=True,
    )
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(process.stderr, selectors.EVENT_READ)
            if not selector.select(timeout=10):
                raise TimeoutError("broker startup")
            line = process.stderr.readline()
        prefix = "amqp-sql: listening on 127.0.0.1:"
        if not line.startswith(prefix):
            raise RuntimeError(line)
        if expected_version is not None and not line.rstrip().endswith(f", version {expected_version})"):
            raise RuntimeError(line)
        port = int(line[len(prefix):].split()[0])
        if observe:
            http_port = int(line.split("metrics 127.0.0.1:")[1].split(",")[0])
            yield port, http_port, process
            if process.poll() == expected_exit:
                return
        else:
            yield port
        if process.poll() is not None:
            raise RuntimeError(process.stderr.read())
    finally:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=3)
        process.stderr.close()


def probe(port, path, method="GET"):
    with contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=1)) as client:
        client.request(method, path)
        response = client.getresponse()
        return response.status, response.read()


def connect(port, password="guest", vhost="/"):
    return pika.BlockingConnection(pika.ConnectionParameters(
        host="127.0.0.1", port=port, virtual_host=vhost,
        credentials=pika.PlainCredentials("guest", password),
        heartbeat=1, socket_timeout=2, stack_timeout=5,
    ))


@contextlib.contextmanager
def supervisor(abstract=False, **settings):
    with tempfile.TemporaryDirectory() as path, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
        address = ("@" if abstract else "") + path + "/notify"
        sock.bind("\0" + address[1:] if abstract else address)
        sock.settimeout(2)
        with patch.dict(os.environ, NOTIFY_SOCKET=address, WATCHDOG_USEC="400000", **settings):
            if "WATCHDOG_PID" not in settings:
                os.environ.pop("WATCHDOG_PID", None)
            yield sock


def check_privileges(test, process, count):
    workers = list(Path(f"/proc/{process.pid}/task").iterdir())
    test.assertEqual(len(workers), count)
    for worker in workers:
        status = dict(line.split(":", 1) for line in (worker / "status").read_text().splitlines())
        test.assertEqual(status["Uid"].split(), [str(os.getuid())] * 4)
        test.assertNotEqual(os.getuid(), 0)
        test.assertEqual(status["NoNewPrivs"].strip(), "1")
        for field in ("CapInh", "CapPrm", "CapEff", "CapAmb"):
            test.assertEqual(int(status[field], 16), 0, field)


@contextlib.contextmanager
def full_log_socket():
    sender, receiver = socket.socketpair()
    with sender, receiver:
        sender.setblocking(False)
        for _ in range(1024):
            try:
                sender.send(b"x" * 4096)
            except BlockingIOError:
                break
        else:
            raise RuntimeError("failed to fill socket buffer")
        sender.setblocking(True)
        yield sender


class Negotiation(unittest.TestCase):
    def test_full_log_socket_during_shutdown(self):
        with supervisor() as notify, full_log_socket() as sender:
            process = subprocess.Popen([binary, "serve", "--test-mode",
                                        "--listen", "127.0.0.1:0", "--metrics", "off",
                                        "--message-buffers", "2", "--max-connections", "8"],
                                       stderr=sender)
            try:
                self.assertEqual(notify.recv(64), b"READY=1")
                self.assertEqual(notify.recv(64), b"WATCHDOG=1")
                process.terminate()
                self.assertEqual(process.wait(timeout=3), 0)
                self.assertTrue(os.get_blocking(sender.fileno()))
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=3)

    def test_log_pressure_during_startup_failure(self):
        with tempfile.TemporaryDirectory() as path, full_log_socket() as sender:
            result = subprocess.run([binary, "serve", "--test-mode",
                                     "--listen", "127.0.0.1:0", "--metrics", "off",
                                     "--message-buffers", "2", "--max-connections", "8"],
                                    stderr=sender, timeout=5,
                                    env=dict(os.environ, NOTIFY_SOCKET=path + "/missing"))
            self.assertEqual(result.returncode, 1)

    def test_logging_backpressure(self):
        def dropped(http):
            return next(int(line.split()[1]) for line in probe(http, "/metrics")[1].splitlines()
                        if line.startswith(b"amqp_sql_logs_dropped_total "))

        # Fill the pipe before exec. READY and AMQP must work without the
        # parent reading even the first byte of startup output.
        with supervisor() as notify, socket.socket() as a, socket.socket() as h:
            a.bind(("127.0.0.1", 0))
            h.bind(("127.0.0.1", 0))
            port, http = a.getsockname()[1], h.getsockname()[1]
            a.close()
            h.close()
            r, w = os.pipe()
            with os.fdopen(r, "rb", buffering=0) as reader, os.fdopen(w, "wb", buffering=0) as writer:
                os.set_blocking(w, False)
                for _ in range(1024):
                    try:
                        os.write(w, b"x" * 4096)
                    except BlockingIOError:
                        break
                else:
                    self.fail("failed to fill test pipe")
                os.set_blocking(w, True)
                with tempfile.TemporaryDirectory() as path:
                    failed = subprocess.run([binary, "serve", "--test-mode",
                                             "--listen", "127.0.0.1:0", "--metrics", "off",
                                             "--message-buffers", "2", "--max-connections", "8"],
                                            stderr=writer, timeout=5,
                                            env=dict(os.environ, NOTIFY_SOCKET=path + "/missing"))
                    self.assertEqual(failed.returncode, 1)
                process = subprocess.Popen([binary, "serve", "--test-mode",
                                            "--listen", f"127.0.0.1:{port}",
                                            "--metrics", f"127.0.0.1:{http}",
                                            "--max-connections", "8", "--message-buffers", "2"],
                                           stderr=writer)
                try:
                    self.assertEqual(notify.recv(64), b"READY=1")
                    self.assertTrue(os.get_blocking(w))
                    for _ in range(40):
                        if dropped(http) >= 3:
                            break
                        time.sleep(.025)
                    self.assertEqual(dropped(http), 3)
                    with connect(port) as c:
                        c.channel().close()
                    # Drain the sink. Runtime notices must resume and must
                    # never contain the password supplied by this peer.
                    os.set_blocking(r, False)
                    for _ in range(1024):
                        if reader.read(4096) is None:
                            break
                    with self.assertRaises(pika.exceptions.AMQPConnectionError):
                        connect(port, password="redacted-credential")
                    with selectors.DefaultSelector() as selector:
                        selector.register(reader, selectors.EVENT_READ)
                        self.assertTrue(selector.select(timeout=3))
                        self.assertEqual(reader.read(4096), b"amqp-sql: authentication failures\n")
                    reader.close()
                    with self.assertRaises(pika.exceptions.AMQPConnectionError):
                        connect(port, password="redacted-again")
                    for _ in range(100):
                        if dropped(http) > 3:
                            break
                        time.sleep(.025)
                    self.assertGreater(dropped(http), 3)
                    with connect(port) as c:
                        c.channel().close()
                    self.assertIn(b"amqp_sql_post_startup_allocations_total 0\n", probe(http, "/metrics")[1])
                finally:
                    process.terminate()
                    try:
                        process.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=3)
                self.assertEqual(process.returncode, 0)

    def test_service_watchdog(self):
        flags = ("--test-mode", "--max-connections", "8", "--message-buffers", "2")
        with supervisor() as sock, broker(binary, *flags, observe=True, nofile=(8, 41)) as (port, http, proc):
            check_privileges(self, proc, 3)
            self.assertEqual(resource.prlimit(proc.pid, resource.RLIMIT_NOFILE), (41, 41))
            self.assertEqual(sock.recv(64), b"READY=1")
            self.assertEqual(sock.recv(64), b"WATCHDOG=1")
            # Pause the whole process, then check recovery without catch-up bursts.
            proc.send_signal(signal.SIGSTOP)
            try:
                for _ in range(100):
                    if os.waitpid(proc.pid, os.WUNTRACED | os.WNOHANG)[0]:
                        break
                    time.sleep(.01)
                else:
                    self.fail("process did not pause")
                sock.settimeout(.35)
                with self.assertRaises(socket.timeout):
                    sock.recv(64)
            finally:
                proc.send_signal(signal.SIGCONT)
                sock.settimeout(2)
            self.assertEqual(sock.recv(64), b"WATCHDOG=1")
            # Simulate the supervisor losing its socket. Serving must continue.
            os.unlink(sock.getsockname())
            with connect(port):
                for _ in range(40):
                    body = probe(http, "/metrics")[1]
                    if b"amqp_sql_notification_errors_total 0\n" not in body:
                        break
                    time.sleep(.025)
                self.assertRegex(body, rb"amqp_sql_notification_errors_total [1-9]")
                self.assertIn(b"amqp_sql_post_startup_allocations_total 0\n", body)
            with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as resumed:
                resumed.settimeout(2)
                resumed.bind(os.environ["NOTIFY_SOCKET"])
                self.assertEqual(resumed.recv(64), b"WATCHDOG=1")
                proc.terminate()
                self.assertEqual(resumed.recv(64), b"STOPPING=1")
                self.assertEqual(proc.wait(timeout=3), 0)

        with supervisor(abstract=True) as sock, broker(binary, *flags):
            self.assertEqual(sock.recv(64), b"READY=1")
            self.assertEqual(sock.recv(64), b"WATCHDOG=1")

        with supervisor(WATCHDOG_PID=str(os.getpid())) as sock, broker(binary, *flags):
            self.assertEqual(sock.recv(64), b"READY=1")
            sock.settimeout(.35)
            with self.assertRaises(socket.timeout):
                sock.recv(64)

    def test_service_notification_pressure(self):
        with supervisor() as sock, broker(binary, "--test-mode", "--max-connections", "8",
                                           "--message-buffers", "2", observe=True) as (port, http, _):
            self.assertEqual(sock.recv(64), b"READY=1")
            # A single sender can exhaust its own send buffer first. Use a
            # fresh descriptor per datagram to fill the receiving queue.
            for _ in range(4096):
                with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
                    sender.setblocking(False)
                    try:
                        sender.sendto(b"busy", sock.getsockname())
                    except BlockingIOError:
                        break
            else:
                self.fail("notification queue exceeded test capacity")
            for _ in range(40):
                body = probe(http, "/metrics")[1]
                if b"amqp_sql_notification_errors_total 0\n" not in body:
                    break
                time.sleep(.025)
            self.assertRegex(body, rb"amqp_sql_notification_errors_total [1-9]")
            with connect(port):
                self.assertEqual(probe(http, "/health/live")[0], 200)
            sock.setblocking(False)
            for _ in range(4100):
                try:
                    sock.recv(64)
                except BlockingIOError:
                    break
            sock.settimeout(2)
            self.assertEqual(sock.recv(64), b"WATCHDOG=1")

    def test_notification_startup_errors(self):
        for addr, interval in [("relative", "400000"), ("@", "400000"),
                               ("@test", "bad"), ("@test", "199999")]:
            with self.subTest(addr=addr, interval=interval), patch.dict(
                    os.environ, NOTIFY_SOCKET=addr, WATCHDOG_USEC=interval):
                os.environ.pop("WATCHDOG_PID", None)
                with self.assertRaisesRegex(RuntimeError, "service notification failed"):
                    with broker(binary, "--test-mode"):
                        self.fail("accepted invalid notification settings")

    def test_signal_during_database_startup(self):
        for stop in [signal.SIGTERM, signal.SIGINT]:
            with self.subTest(stop=stop), tempfile.TemporaryDirectory() as path, \
                    socket.socket(socket.AF_UNIX) as server:
                server.bind(os.path.join(path, ".s.PGSQL.5432"))
                server.listen()
                server.settimeout(4)
                env = dict(os.environ, PGHOST=path, PGDATABASE="test", PGUSER="test", PGPORT="5432")
                proc = subprocess.Popen([binary, "serve", "--test-mode", "--listen", "127.0.0.1:0",
                                         "--postgres", "--message-buffers", "1", "--max-connections", "4",
                                         "--db-connections", "1", "--metrics", "off"],
                                        env=env, stderr=subprocess.PIPE)
                try:
                    # Hold the startup reply. A stop should interrupt the database
                    # wait without advertising readiness or waiting for timeout.
                    with server.accept()[0] as db:
                        db.settimeout(2)
                        self.assertTrue(db.recv(4096))
                        proc.send_signal(signal.SIGHUP)
                        time.sleep(.05)
                        self.assertIsNone(proc.poll())
                        proc.send_signal(stop)
                        self.assertEqual(proc.wait(timeout=2), 0)
                        self.assertNotIn(b"listening on", proc.stderr.read())
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait(timeout=3)
                    proc.stderr.close()

    def test_signal_hangup_preserves_connections(self):
        with broker(binary, "--test-mode", "--max-connections", "8", observe=True) as (port, http, proc), \
                connect(port) as c:
            proc.send_signal(signal.SIGHUP)
            c.channel().close()
            self.assertEqual(probe(http, "/health/live")[0], 200)
            with connect(port) as other:
                other.channel().close()

    def test_descriptor_capacity(self):
        # Eight AMQP sockets, listener and epoll, signalfd, stdio and eight spare.
        flags = ("--test-mode", "--max-connections", "8")
        for observe, needed in [(False, 22), (True, 40)]:
            with self.subTest(observe=observe):
                with self.assertRaisesRegex(RuntimeError, f"needs at least {needed} file descriptors"):
                    with broker(binary, *flags, observe=observe, nofile=(8, needed-1)):
                        self.fail("served without enough descriptors")
                with broker(binary, *flags, observe=observe, nofile=(8, needed)) as endpoint:
                    if observe:
                        port, http, proc = endpoint
                        self.assertEqual(resource.prlimit(proc.pid, resource.RLIMIT_NOFILE), (needed, needed))
                        self.assertEqual(probe(http, "/health/live")[0], 200)
                    else:
                        port = endpoint
                    with connect(port) as c:
                        c.channel().close()
        with open("/dev/null", "rb") as inherited:
            with self.assertRaisesRegex(RuntimeError, "needs at least 41 file descriptors"):
                with broker(binary, *flags, observe=True, nofile=(8, 40), pass_fds=(inherited.fileno(),)):
                    self.fail("ignored inherited descriptor")
            with broker(binary, *flags, observe=True, nofile=(8, 64),
                        pass_fds=(inherited.fileno(),)) as (_, _, proc):
                self.assertEqual(resource.prlimit(proc.pid, resource.RLIMIT_NOFILE), (41, 64))
        with broker(binary, *flags, observe=True, nofile=(60, 64)) as (_, _, proc):
            self.assertEqual(resource.prlimit(proc.pid, resource.RLIMIT_NOFILE), (60, 64))

    def test_descriptor_exhaustion_and_recovery(self):
        def turns(http):
            return next(int(line.split()[1]) for line in probe(http, "/metrics")[1].splitlines()
                        if line.startswith(b"amqp_sql_event_loop_turns_total "))

        with broker(binary, "--test-mode", "--max-connections", "8", observe=True) as (port, http, proc), \
                connect(port) as c, contextlib.ExitStack() as stack:
            before = turns(http)
            def peer(address):
                return stack.enter_context(socket.create_connection(("127.0.0.1", address), timeout=2))
            # Make sure a partially read HTTP request is already in the worker.
            path = f"/proc/{proc.pid}/fd"
            existing = peer(http)
            existing.sendall(b"GET /health/")
            for _ in range(50):
                # stdio, two listeners, two epoll fds, signalfd, AMQP and HTTP.
                if len(os.listdir(path)) == 10:
                    break
                time.sleep(.01)
            else:
                self.fail("HTTP socket was not accepted")
            soft, hard = resource.prlimit(proc.pid, resource.RLIMIT_NOFILE)
            try:
                resource.prlimit(proc.pid, resource.RLIMIT_NOFILE, (3, hard))
                queued = peer(port)
                queued.sendall(b"AMQP\0\0\x09\x01")
                health = peer(http)
                health.sendall(b"GET /health/live HTTP/1.0\r\n\r\n")
                with selectors.DefaultSelector() as selector:
                    for sock in [queued, health]:
                        selector.register(sock, selectors.EVENT_READ)
                    self.assertFalse(selector.select(timeout=.25))
                existing.sendall(b"live HTTP/1.0\r\n\r\n")
                self.assertIn(b"200 OK", existing.recv(512))
                c.channel().close()
            finally:
                resource.prlimit(proc.pid, resource.RLIMIT_NOFILE, (soft, hard))
            self.assertEqual(queued.recv(1), b"\x01")
            self.assertIn(b"200 OK", health.recv(512))
            time.sleep(.1)
            self.assertLess(turns(http) - before, 1000)
            self.assertIn(b"amqp_sql_post_startup_allocations_total 0\n", probe(http, "/metrics")[1])
            with connect(port) as fresh:
                fresh.channel().close()

    def test_memory_plan(self):
        def plan(*flags):
            output = subprocess.run([binary, "serve", "--memory-plan", *flags],
                                    env={}, capture_output=True, check=True, timeout=5)
            data = json.loads(output.stdout)
            self.assertEqual(data["total"], sum(v for k, v in data.items() if k != "total"))
            return data

        flags = ("--max-connections", "8", "--frame-max", "4097", "--message-buffers", "3",
                 "--max-message-size", "65537", "--db-connections", "1")
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            reserved.listen()
            plain = plan(*flags, "--metrics", "off", "--listen", f"127.0.0.1:{reserved.getsockname()[1]}")
        self.assertEqual(plain["frames"], 8*4097)
        for key in ["database_slots", "database_buffers", "messages", "message_slots", "password", "metrics"]:
            self.assertEqual(plain[key], 0)
        args = (*flags, "--postgres", "--accounts")
        accounts = plan(*args)
        self.assertEqual(accounts["messages"], 3*65537)
        self.assertEqual(accounts["password"], 19*1024*1024)
        self.assertGreater(accounts["metrics"], 0)
        self.assertEqual(plan(*args, "--mtls-proxy", "1:/unused")["password"], 0)
        self.assertEqual(plan(*args, "--tls-proxy", "1:/unused"), accounts)
        two = plan(*args, "--db-connections", "2")
        for key in ["database_slots", "database_buffers"]:
            self.assertEqual(two[key], 2*accounts[key])
        self.assertEqual(plan(*args, "--max-pool-bytes", str(accounts["total"])), accounts)
        for cap in ["0", "-1", "18446744073709551616", str(accounts["total"]-1)]:
            p = subprocess.run([binary, "serve", *args, "--max-pool-bytes", cap],
                               capture_output=True, env={}, timeout=5)
            self.assertEqual(p.returncode, 2)
            self.assertIn(b"pool", p.stderr)
            self.assertNotIn(b"listening", p.stderr)
        with broker(binary, "--test-mode", *flags, "--max-pool-bytes", str(plain["total"])) as port:
            with connect(port) as c:
                c.channel().close()

    def test_pool_allocation_failure(self):
        # The dry run must fit even when the default connection pools cannot.
        def constrain():
            resource.setrlimit(resource.RLIMIT_AS, (64*1024*1024, 64*1024*1024))

        args = [binary, "serve", "--test-mode", "--listen", "127.0.0.1:0", "--metrics", "off"]
        p = subprocess.run([*args, "--memory-plan"], preexec_fn=constrain, capture_output=True, timeout=5)
        self.assertEqual(p.returncode, 0)
        self.assertGreater(json.loads(p.stdout)["total"], 64*1024*1024)
        p = subprocess.run(args, preexec_fn=constrain, capture_output=True, timeout=5)
        self.assertEqual(p.returncode, 1, p.stderr)
        self.assertIn(b"startup pool allocation failed", p.stderr)
        self.assertNotIn(b"listening", p.stderr)

    def test_message_pool_configuration(self):
        for args in [("--db-connections", "0"), ("--db-connections", "17"),
                     ("--frame-max", "4095"), ("--frame-max", "1048577"),
                     ("--frame-max", "1048576", "--max-connections", "129"),
                     ("--max-message-size", "0"), ("--max-message-size", "16777217"),
                     ("--message-buffers", "0"), ("--message-buffers", "1025"),
                     ("--max-message-size", "16777216", "--message-buffers", "65")]:
            result = subprocess.run([binary, "serve", "--test-mode", *args],
                                    capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 2, args)
        with broker(binary, "--test-mode", "--message-buffers", "64",
                    "--max-message-size", "16777216") as port:
            with connect(port) as c:
                c.channel().close()

    def test_observe_configuration(self):
        for option, value in (("--metrics", "localhost"), ("--max-connections", "4294967295"),
                              ("--shutdown-delay-ms", "-1")):
            result = subprocess.run([binary, "serve", option, value], capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 2)
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            reserved.listen()
            addr = f"127.0.0.1:{reserved.getsockname()[1]}"
            result = subprocess.run([binary, "serve", "--listen", "127.0.0.1:0",
                                     "--max-connections", "1", "--metrics", addr],
                                    capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 1)
            self.assertIn(b"metrics listener failed", result.stderr)

    def test_observe_routes_and_isolation(self):
        with broker(binary, "--test-mode", "--max-connections", "32", observe=True) as (port, http_port, _):
            self.assertEqual(probe(http_port, "/health/live"), (200, b"live\n"))
            self.assertEqual(probe(http_port, "/health/ready")[0], 503)
            self.assertEqual(probe(http_port, "/metrics", "HEAD"), (200, b""))
            self.assertEqual(probe(http_port, "/metrics", "POST")[0], 405)
            self.assertEqual(probe(http_port, "/admin")[0], 404)
            with contextlib.ExitStack() as stack:
                for _ in range(16):
                    sock = stack.enter_context(socket.create_connection(("127.0.0.1", http_port), 3))
                    sock.sendall(b"GET /")
                with connect(port) as c:
                    c.channel().close()
                time.sleep(2.2)
                self.assertEqual(sock.recv(1), b"")
            status, body = probe(http_port, "/metrics")
            self.assertEqual(status, 200)
            if shutil.which("promtool"):
                subprocess.run(["promtool", "check", "metrics"], input=body, timeout=5, check=True)
            self.assertIn(b"amqp_sql_connections_accepted_total 1\n", body)
            self.assertIn(b"amqp_sql_post_startup_allocations_total 0\n", body)
            with contextlib.ExitStack() as stack:
                for _ in range(33):
                    stack.enter_context(socket.create_connection(("127.0.0.1", port), 3))
                time.sleep(.15)
                self.assertEqual(probe(http_port, "/health/live")[0], 200)
                self.assertIn(b"amqp_sql_connections_refused_total 1\n", probe(http_port, "/metrics")[1])

    def test_guest_requires_explicit_loopback_test_mode(self):
        result = subprocess.run(
            [binary, "serve", "--test-mode", "--listen", "0.0.0.0:0"],
            capture_output=True, timeout=5,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"requires a loopback address", result.stderr)
        with broker(binary) as port:
            with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                connect(port)

    def test_channels_heartbeats_and_rejections(self):
        with broker(binary, "--test-mode") as port:
            with socket.create_connection(("127.0.0.1", port), timeout=3) as slow:
                slow.sendall(b"A")
                with connect(port) as connection:
                    first = connection.channel()
                    second = connection.channel()
                    connection.sleep(2.5)
                    first.close()
                    second.close()
                    connection.channel(1).close()
            with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                connect(port, password="wrong")
            with self.assertRaises(pika.exceptions.ProbableAccessDeniedError):
                connect(port, vhost="/missing")

    def test_silent_client_expires(self):
        with broker(binary, "--test-mode") as port:
            connection = connect(port)
            # BlockingConnection sends heartbeats only while pumping events.
            time.sleep(2.6)
            with self.assertRaises(pika.exceptions.AMQPConnectionError):
                connection.process_data_events(time_limit=1)
                connection.channel()


if __name__ == "__main__":
    binary = sys.argv.pop(1)
    unittest.main()
