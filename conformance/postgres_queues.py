"""Exercise the AMQP to PostgreSQL path on a local peer/trust Unix socket.

Requires the same isolated database privileges as postgres_storage.py.
"""

import contextlib
import datetime
import json
import os
import resource
import shutil
import socket
import time
import subprocess
import sys
import unittest
import uuid
from unittest.mock import patch

import pika
import proton_connection as wire
from proton import Link, Message, int32, symbol, ulong
from proton.handlers import TransactionHandler
from proton.reactor import AtMostOnce, LinkOption
from proton.utils import BlockingConnection, LinkDetached, SendException
from psycopg import sql

from pika_connection import broker, check_privileges, connect, probe, supervisor
from postgres_storage import db


class TxEvents(TransactionHandler):
    result = None

    def on_transaction_declared(self, event):
        self.result = "declared"

    def on_transaction_declare_failed(self, event):
        self.result = "declare_failed"

    def on_transaction_commit_failed(self, event):
        self.result = "commit_failed"

    def on_transaction_committed(self, event):
        self.result = "committed"

    def on_transaction_aborted(self, event):
        self.result = "aborted"


class Queues(unittest.TestCase):
    def account(self, action, name, password=None, expected=0):
        result = subprocess.run([binary, action, name], input=password, capture_output=True, timeout=15)
        self.assertEqual(result.returncode, expected, result.stderr)
        if password:
            self.assertNotIn(password, result.stdout + result.stderr)

    def test_account_grant_rotation_and_revocation(self):
        def login(port, password="original", user="local", vhost="/"):
            return pika.BlockingConnection(pika.ConnectionParameters(
                host="127.0.0.1", port=port, virtual_host=vhost,
                credentials=pika.PlainCredentials(user, password), heartbeat=2,
                socket_timeout=5, stack_timeout=9))

        self.account("set-password", "local", b"original\n")
        first = self.sql.execute("SELECT id,salt,verifier FROM amqp.users").fetchone()
        self.assertEqual((len(first[1]), len(first[2])), (16, 32))
        with broker(binary, "--accounts", "--postgres", "--max-connections", "16") as port:
            with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                login(port)
            self.account("grant-root", "local")
            with login(port) as c:
                ch = c.channel()
                c.update_secret("replacement", "refresh")
                self.assertEqual(self.sql.execute("SELECT id,salt,verifier FROM amqp.users").fetchone(), first)
                ch.queue_declare("work", durable=True)
                ch.confirm_delivery()
                ch.basic_publish("", "work", b"account")
            for user, pwd in [("local", "wrong"), ("nobody", "original"), ("guest", "guest")]:
                with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                    login(port, pwd, user)
            with self.assertRaises(pika.exceptions.ProbableAccessDeniedError):
                login(port, vhost="/other")
            self.account("set-password", "local", b"changed")
            second = self.sql.execute("SELECT id,salt,verifier FROM amqp.users").fetchone()
            self.assertEqual(first[0], second[0])
            self.assertNotEqual(first[1], second[1])
            self.assertNotEqual(first[2], second[2])
            with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                login(port)
            with login(port, "changed") as c:
                self.assertEqual(c.channel().basic_get("work", auto_ack=True)[2], b"account")
            self.account("revoke-root", "local")
            with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                login(port, "changed")
            self.account("grant-root", "local")
            self.account("delete-user", "local")
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.vhost_access").fetchone(), (0,))
            with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                login(port, "changed")

    def test_account_proton_restart_and_denial(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        for _ in range(2):
            with broker(binary, "--accounts", "--postgres", "--max-connections", "16") as port:
                with wire.connect(port) as sock:
                    sock.sendall(wire.SASL)
                    self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.SASL)
                    wire.receive(sock)
                    sock.sendall(wire.frame(0x41, 2, b"\xa3\x05PLAIN\xa0\x0a\0alice\0bad"))
                    self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\x01"))
                c = BlockingConnection(f"amqp://alice:secret@127.0.0.1:{port}", timeout=8,
                                       allowed_mechs="PLAIN", allow_insecure_mechs=True)
                try:
                    self.assertEqual(c.conn.remote_container, "amqp-sql")
                finally:
                    c.close()

    def test_account_recheck_and_database_failure(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")

        def start(sock):
            sock.sendall(wire.SASL)
            self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.SASL)
            wire.receive(sock)
            sock.sendall(wire.frame(0x41, 2, b"\xa3\x05PLAIN\xa0\x0d\0alice\0secret"))

        # Force the grant to disappear between snapshots independent of KDF speed.
        self.sql.execute("""
            ALTER TABLE amqp.vhost_access RENAME TO real_access;
            CREATE SEQUENCE amqp.grant_reads;
            CREATE VIEW amqp.vhost_access AS SELECT * FROM amqp.real_access
              WHERE nextval('amqp.grant_reads')=1
        """)
        with broker(binary, "--accounts", "--postgres", "--max-connections", "1") as port:
            with wire.connect(port) as sock:
                start(sock)
                self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\x01"))
            self.assertEqual(self.sql.execute("SELECT last_value FROM amqp.grant_reads").fetchone(), (2,))
            self.sql.execute("""
                DROP VIEW amqp.vhost_access;
                ALTER TABLE amqp.real_access RENAME TO vhost_access
            """)
            with self.sql.transaction(), wire.connect(port) as sock:
                self.sql.execute("LOCK TABLE amqp.users IN ACCESS EXCLUSIVE MODE")
                start(sock)
                self.assertEqual(sock.recv(1), b"")
            with wire.connect(port) as sock:
                start(sock)
                self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\0"))

    def test_account_stale_slot_and_established_traffic(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "2",
                    observe=True) as (port, http, _):
            params = pika.ConnectionParameters(host="127.0.0.1", port=port, heartbeat=2,
                                                credentials=pika.PlainCredentials("alice", "secret"))
            with pika.BlockingConnection(params) as established:
                ch = established.channel()
                ch.queue_declare("work")
                ch.confirm_delivery()
                with wire.connect(port) as sock:
                    sock.sendall(wire.SASL)
                    self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.SASL)
                    wire.receive(sock)
                    sock.sendall(wire.frame(0x41, 2, b"\xa3\x05PLAIN\xa0\x0d\0alice\0secret"))
                    established.sleep(.05)
                    ch.basic_publish("", "work", b"live")
                for _ in range(40):
                    if b"amqp_sql_connections 1\n" in probe(http, "/metrics")[1]:
                        break
                    established.sleep(.05)
                with wire.connect(port) as sock:
                    sock.sendall(wire.SASL)
                    self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.SASL)
                    wire.receive(sock)
                    sock.sendall(wire.frame(0x41, 2, b"\xa3\x05PLAIN\xa0\x0a\0alice\0bad"))
                    self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\x01"))
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"live")
                self.assertIn(b"amqp_sql_post_startup_allocations_total 0\n", probe(http, "/metrics")[1])

    def account_login(self, port, user="alice", pwd="secret", vhost="/"):
        return pika.BlockingConnection(pika.ConnectionParameters(
            host="127.0.0.1", port=port, virtual_host=vhost, heartbeat=20,
            credentials=pika.PlainCredentials(user, pwd), socket_timeout=5, stack_timeout=10))

    def test_account_active_revoke_regrant_and_redelivery(self):
        for name in ("alice", "other"):
            self.account("set-password", name, b"secret")
            self.account("grant-root", name)
        flags = ("--accounts", "--postgres", "--max-connections", "16")
        with broker(binary, *flags) as first, broker(binary, *flags) as second:
            alice = self.account_login(first)
            ch = alice.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"unsettled")
            self.assertEqual(ch.basic_get("work")[2], b"unsettled")
            with self.account_login(first, "other") as other, wire.connect(second) as sock:
                sock.settimeout(6)
                sock.sendall(wire.SASL)
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.SASL)
                wire.receive(sock)
                sock.sendall(wire.frame(0x41, 2, b"\xa3\x05PLAIN\xa0\x0d\0alice\0secret"))
                self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\0"))
                sock.sendall(wire.AMQP + wire.frame(0x10, 1, b"\xa1\x01x"))
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.AMQP)
                self.assertEqual(wire.receive(sock)[10], 0x10)
                # Regrant in the same commit, so there is no externally visible gap.
                with self.sql.transaction():
                    uid, host = self.sql.execute("""DELETE FROM amqp.vhost_access
                        WHERE account=(SELECT id FROM amqp.users WHERE username='alice')
                        RETURNING account,vhost""").fetchone()
                    self.sql.execute("INSERT INTO amqp.vhost_access(account,vhost) VALUES(%s,%s)", (uid, host))
                with self.assertRaises(pika.exceptions.ConnectionClosedByBroker) as close:
                    alice.sleep(3)
                self.assertEqual(close.exception.reply_code, 320)
                self.assertIn(b"amqp:connection:forced", wire.receive(sock))
                still = other.channel()
                for _ in range(40):
                    method, _, body = still.basic_get("work", auto_ack=True)
                    if method is not None:
                        break
                    other.sleep(.05)
                self.assertEqual(body, b"unsettled")
                self.assertTrue(method.redelivered)
                with self.account_login(first) as fresh:
                    fresh.channel().close()

    def test_account_active_rotation_and_delete(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "128",
                    "--max-handshakes-per-ip", "80") as port:
            # Put the authenticated session on the second 63-slot review page.
            # Closing the first page leaves a sparse pool for the next sweep.
            with contextlib.ExitStack() as peers:
                for _ in range(63):
                    peer = peers.enter_context(socket.create_connection(("127.0.0.1", port), 3))
                    peer.sendall(b"AMQP\x00\x00\x09\x01")
                    self.assertEqual(peer.recv(1), b"\x01")
                old = self.account_login(port)
            self.account("set-password", "alice", b"changed")
            with self.assertRaises(pika.exceptions.ConnectionClosedByBroker) as close:
                old.sleep(3)
            self.assertEqual(close.exception.reply_code, 320)
            fresh = self.account_login(port, pwd="changed")
            self.account("delete-user", "alice")
            with self.assertRaises(pika.exceptions.ConnectionClosedByBroker) as close:
                fresh.sleep(3)
            self.assertEqual(close.exception.reply_code, 320)

    def test_account_active_unconfirmed_grant_expires(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            old = self.account_login(port)
            old.sleep(5.5)
            old.channel().close()
            with self.sql.transaction():
                self.sql.execute("LOCK TABLE amqp.vhost_access IN ACCESS EXCLUSIVE MODE")
                start = time.monotonic()
                with self.assertRaises(pika.exceptions.ConnectionClosedByBroker) as close:
                    old.sleep(6.5)
                self.assertEqual(close.exception.reply_code, 320)
                self.assertGreater(time.monotonic()-start, 3)
            with self.account_login(port) as fresh:
                fresh.channel().close()

    def permissions(self, configure, write, read, expected=0):
        result = subprocess.run([binary, "set-permissions", "alice", configure, write, read],
                                capture_output=True, timeout=10)
        self.assertEqual(result.returncode, expected, result.stderr)

    def test_account_declaration_names(self):
        self.account("set-password", "alice", b"secret")
        self.permissions("^(in|events)$", ".*", ".*")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port, self.account_login(port) as c:
            # Pika's blocking RPC matches DeclareOk by the original spelling.
            with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
                send, receive = self.raw_login(sock, b"\0alice\0secret")
                send(1, pika.spec.Channel.Open())
                receive(1, pika.spec.Channel.OpenOk)
                send(1, pika.spec.Queue.Declare(queue="i\r\nn\n"))
                self.assertEqual(receive(1, pika.spec.Queue.DeclareOk).queue, "in")
            ch = c.channel()
            ch.queue_declare("in", passive=True)
            ch.exchange_declare("e\nven\rts", "direct")
            ch.exchange_declare("events", passive=True)
            ch.queue_bind("", "events", "k\n")
            ch.basic_publish("events", "k", b"wrong")
            ch.basic_publish("events", "k\n", b"exact")
            self.assertEqual(ch.basic_get("in", auto_ack=True)[2], b"exact")
            for name, code in [("am\nq.test", 403), ("\r\n", 406), ("den\nied", 403)]:
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare(name)
                self.assertEqual(error.exception.reply_code, code)

    def test_account_permissions_operations(self):
        self.account("set-password", "alice", b"secret")
        self.permissions(r"^(in|events|out|amq\.gen-.*)$", "^(events|in)$", "^(events|in)$")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            with self.account_login(port) as c:
                ch = c.channel()
                ch.queue_declare("in")
                ch.queue_declare("out")
                ch.exchange_declare("events", "direct")
                ch.queue_bind("in", "events", "k")
                ch.confirm_delivery()
                ch.basic_publish("events", "k", b"permitted")
                self.assertEqual(ch.basic_get("in", auto_ack=True)[2], b"permitted")
                self.assertTrue(ch.queue_declare("", exclusive=True).method.queue.startswith("amq.gen-"))
                for denied in [
                    lambda x: x.queue_declare("invalid"),
                    lambda x: x.queue_declare("invalid", passive=True),
                    lambda x: x.queue_bind("out", "events", "k"),
                    lambda x: x.queue_bind("in", "amq.direct", "k"),
                    lambda x: x.queue_declare("in", arguments={"x-dead-letter-exchange": "secret"}),
                    lambda x: x.exchange_declare("events", "direct", arguments={"alternate-exchange": "secret"}),
                    lambda x: x.exchange_delete("amq.direct"),
                    lambda x: x.basic_get("out"),
                    lambda x: x.basic_consume("out", lambda *args: None),
                    lambda x: x.queue_purge("out"),
                    lambda x: x.queue_delete("secret"),
                ]:
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                        denied(c.channel())
                    self.assertEqual(error.exception.reply_code, 403)
                other = c.channel()
                other.confirm_delivery()
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    other.basic_publish("", "in", b"forbidden")
                self.assertEqual(error.exception.reply_code, 403)
                self.assertIsNone(ch.basic_get("in")[0])
                ch.queue_delete("out")

    def test_account_publisher_user_id(self):
        for name in ("alice", "bob"):
            self.account("set-password", name, b"secret")
            self.account("grant-root", name)
        self.tag_command("set-user-tags", "alice", "administrator", "impersonator")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "1") as port:
            for current, other in [("alice", "bob"), ("bob", "alice")]:
                with self.account_login(port, current) as c:
                    ch = c.channel()
                    ch.queue_declare("work", durable=True)
                    ch.confirm_delivery()
                    for claimed in (other, "", current.upper()):
                        bad = c.channel()
                        bad.confirm_delivery()
                        with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                            bad.basic_publish("", "work", b"forged",
                                              pika.BasicProperties(user_id=claimed))
                        self.assertEqual(error.exception.reply_code, 406)
                    self.assertIsNone(ch.basic_get("work")[0])
                    ch.basic_publish("", "work", b"ok", pika.BasicProperties(
                        user_id=current, headers={"user-id": other}, app_id="test"))
                    props = ch.basic_get("work", auto_ack=True)[1]
                    self.assertEqual((props.user_id, props.headers["user-id"]), (current, other))
                    ch.basic_publish("", "work", b"private")
                    self.assertIsNone(ch.basic_get("work", auto_ack=True)[1].user_id)

    def test_publisher_user_id_cross_protocol(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        with broker(binary, "--accounts", "--postgres") as port, self.account_login(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://alice:secret@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                sender.send(Message(body=b"from-proton", user_id=b"alice"))
                _, props, body = ch.basic_get("work", auto_ack=True)
                self.assertEqual((props.user_id, body), ("alice", b"from-proton"))
                with self.assertRaises(LinkDetached) as denied:
                    sender.send(Message(body=b"forged", user_id=b"bob"))
                self.assertIn("unauthorized-access", str(denied.exception))
                self.assertIsNone(ch.basic_get("work")[0])
                ch.basic_publish("", "work", b"from-pika", pika.BasicProperties(user_id="alice"))
                receiver = client.create_receiver("/queues/work", credit=1)
                msg = receiver.receive(timeout=5)
                self.assertEqual((bytes(msg.user_id), bytes(msg.body)), (b"alice", b"from-pika"))
                receiver.accept()
            finally:
                client.close()

    def test_publisher_user_id_dead_letter(self):
        for name in ("alice", "bob"):
            self.account("set-password", name, b"secret")
            self.account("grant-root", name)
        with broker(binary, "--accounts", "--postgres") as port:
            with self.account_login(port, "alice") as publisher:
                ch = publisher.channel()
                ch.queue_declare("sink")
                ch.queue_declare("work", arguments={"x-dead-letter-exchange": "",
                                                    "x-dead-letter-routing-key": "sink"})
                ch.confirm_delivery()
                ch.basic_publish("", "work", b"from-alice", pika.BasicProperties(user_id="alice"))
            with self.account_login(port, "bob") as consumer:
                ch = consumer.channel()
                method, _, _ = ch.basic_get("work")
                ch.basic_reject(method.delivery_tag, requeue=False)
                method, props, body = self.dead_get(consumer, ch, "sink")
                self.assertEqual((props.user_id, body), ("alice", b"from-alice"))
                ch.basic_ack(method.delivery_tag)
                ch.confirm_delivery()
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as denied:
                    ch.basic_publish("", "work", body, props)
                self.assertEqual(denied.exception.reply_code, 406)
                self.assertIsNone(consumer.channel().basic_get("work")[0])

    def test_publisher_user_id_transactions(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            tx_ch = c.channel()
            tx_ch.tx_select()
            tx_ch.basic_publish("", "work", b"staged", pika.BasicProperties(user_id="guest"))
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as bad:
                tx_ch.basic_publish("", "work", b"forged", pika.BasicProperties(user_id="alice"))
                tx_ch.tx_commit()
            self.assertEqual(bad.exception.reply_code, 406)
            self.assertIsNone(ch.basic_get("work")[0])
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="ANONYMOUS")
            try:
                sender = client.create_sender("/queues/work")
                handler = TxEvents()
                tx = client.container.declare_transaction(client.conn, handler)
                client.wait(lambda: handler.result is not None)
                self.assertEqual(handler.result, "declared")
                sent = tx.send(sender.link, Message(body=b"staged", user_id=b"guest"))
                client.wait(lambda: sent.settled)
                self.assertEqual(sent.remote.data[1].descriptor, 0x24)
                tx.send(sender.link, Message(body=b"forged", user_id=b"alice"))
                with self.assertRaises(LinkDetached) as denied:
                    client.wait(lambda: sender.link.remote_condition is not None)
                self.assertIn("unauthorized-access", str(denied.exception))
                handler.result = None
                tx.commit()
                client.wait(lambda: handler.result is not None)
                self.assertEqual(handler.result, "commit_failed")
                self.assertIsNone(ch.basic_get("work")[0])
            finally:
                client.close()

    def test_plain_queue_permissions(self):
        self.account("set-password", "alice", b"secret")
        self.permissions("^allowed$", ".*", ".*")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            client = BlockingConnection(f"amqp://alice:secret@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                for create in (client.create_sender, client.create_receiver):
                    with self.assertRaises(LinkDetached):
                        create("denied")
                client.create_sender("allowed").send(Message(body=b"ok"))
            finally:
                client.close()
            self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchall(), [("allowed",)])
        self.permissions("^none$", ".*", ".*")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            client = BlockingConnection(f"amqp://alice:secret@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver("allowed", credit=1)
                message = receiver.receive(timeout=4)
                self.assertEqual(bytes(message.body), b"ok")
                receiver.accept()
            finally:
                client.close()

    def test_plain_queue_attach_and_restart(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            client = BlockingConnection(f"amqp://127.0.0.1:{port}", timeout=5)
            try:
                with self.assertRaises(LinkDetached):
                    client.create_sender("/queues/absent")
                sender = client.create_sender("literal%2Fname")
                sender.send(Message(body=b"stored"))
                sender.close()
                receiver = client.create_receiver("from-basic", credit=1)
                with connect(port) as c:
                    ch = c.channel()
                    ch.basic_publish("", "from-basic", b"live")
                    message = receiver.receive(timeout=4)
                    self.assertEqual(bytes(message.body), b"live")
                    receiver.accept()
                    ch.queue_declare("configured", arguments={"x-max-length": 2})
                    client.create_sender("configured").send(Message(body=b"limited"))
                    self.assertEqual(ch.basic_get("configured", auto_ack=True)[2], b"limited")
            finally:
                client.close()
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            self.assertEqual(ch.basic_get("literal%2Fname", auto_ack=True)[2], b"stored")
            self.assertEqual(ch.queue_declare("from-basic", durable=True).method.message_count, 0)

    def test_plain_queue_commit_failure(self):
        self.sql.execute("""
            CREATE FUNCTION amqp.abort_plain() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN RAISE EXCEPTION 'rollback declaration'; END $$;
            CREATE CONSTRAINT TRIGGER fail_plain AFTER INSERT ON amqp.queues
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_plain()
        """)
        with broker(binary, "--test-mode", "--postgres") as port:
            client = BlockingConnection(f"amqp://127.0.0.1:{port}", timeout=5)
            try:
                for create in (client.create_sender, client.create_receiver):
                    with self.assertRaises(LinkDetached):
                        create("abort")
            finally:
                client.close()
        self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))
        self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.subscriptions").fetchone(), (0,))

    def test_account_permissions_proton(self):
        self.account("set-password", "alice", b"secret")
        self.permissions("^(in|out)$", "^in$", "^in$")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            with self.account_login(port) as c:
                ch = c.channel()
                ch.queue_declare("in")
                ch.queue_declare("out")
            client = BlockingConnection(f"amqp://alice:secret@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                for create, address in [(client.create_sender, "/queues/out"),
                                        (client.create_sender, "/exchanges/amq.direct/k"),
                                        (client.create_receiver, "/queues/%6Fut")]:
                    with self.assertRaises(LinkDetached) as err:
                        create(address)
                    self.assertIn("unauthorized-access", str(err.exception))
                sender = client.create_sender("/queues/in")
                sender.send(Message(body=b"ok"))
                receiver = client.create_receiver("/queues/in", credit=1)
                message = receiver.receive(timeout=4)
                self.assertEqual(bytes(message.body), b"ok")
                receiver.accept()
            finally:
                client.close()

    def test_account_permissions_rotation(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            old = self.account_login(port)
            old.channel().queue_declare("target")
            self.permissions("", r"^amq\.default$", "")
            with self.assertRaises(pika.exceptions.ConnectionClosedByBroker):
                old.sleep(3)
            for invalid in ["(", "x"*256, "(a)\\1", "a{999999999}"]:
                self.permissions(invalid, ".*", ".*", expected=2)
            with self.account_login(port) as c:
                ch = c.channel()
                ch.confirm_delivery()
                ch.basic_publish("", "target", b"write-only")
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker):
                    ch.basic_get("target")
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker):
                    c.channel().queue_declare("")
            self.account("grant-root", "alice")
            with self.account_login(port) as c:
                self.assertEqual(c.channel().basic_get("target", auto_ack=True)[2], b"write-only")

    def test_account_permissions_corrupt_and_recover(self):
        self.account("set-password", "alice", b"secret")
        patterns = ("^λ'queue$", "", "^λ'queue$")
        self.permissions(*patterns)
        query = "SELECT configure_pattern,write_pattern,read_pattern,revision FROM amqp.vhost_access"
        saved = self.sql.execute(query).fetchone()
        self.assertEqual(saved[:3], patterns)
        self.permissions(*patterns)
        self.assertEqual(self.sql.execute(query).fetchone(), saved)
        with broker(binary, "--accounts", "--postgres", "--max-connections", "1") as port:
            with self.account_login(port) as c:
                c.channel().queue_declare("λ'queue")
            self.sql.execute("UPDATE amqp.vhost_access SET permissions=decode('000102000101000101','hex')")
            self.assertNotEqual(self.sql.execute(query).fetchone()[3], saved[3])
            with wire.connect(port) as sock:
                sock.sendall(wire.SASL)
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.SASL)
                wire.receive(sock)
                sock.sendall(wire.frame(0x41, 2, b"\xa3\x05PLAIN\xa0\x0d\0alice\0secret"))
                self.assertEqual(sock.recv(1), b"")
            self.permissions(*patterns)
            with self.account_login(port) as c:
                c.channel().queue_declare("λ'queue", passive=True)
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker):
                    c.channel().queue_declare("other")

    def topic_permissions(self, name, write=None, read=None, expected=0):
        args = (["clear-topic-permissions", "alice", name] if write is None else
                ["set-topic-permissions", "alice", name, write, read])
        result = subprocess.run([binary, *args], capture_output=True, timeout=10)
        self.assertEqual(result.returncode, expected, result.stderr)

    def test_account_topic_implicit_binding_key(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        self.topic_permissions("events", ".*", "^$")
        with broker(binary, "--accounts", "--postgres") as port:
            with self.account_login(port) as c:
                ch = c.channel()
                ch.exchange_declare("events", "topic")
                ch.queue_declare("private")
                ch.queue_bind("private", "events", "")
                for unbind in (False, True):
                    other = c.channel()
                    other.queue_declare("private")
                    op = other.queue_unbind if unbind else other.queue_bind
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as err:
                        op("", "events", "")
                    self.assertEqual(err.exception.reply_code, 403)

    def test_account_topic_keys_and_bindings(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        self.topic_permissions("events", r"^public\.[a-z]+$", r"^public\.[*]$")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            with self.account_login(port) as c:
                ch = c.channel()
                ch.exchange_declare("events", "topic")
                ch.exchange_declare("other", "topic")
                ch.queue_declare("q")
                ch.queue_bind("q", "events", "public.*")
                ch.queue_bind("q", "other", "#")
                for denied in [
                    lambda x: x.queue_bind("q", "events", "#"),
                    lambda x: x.queue_unbind("q", "events", "private.*"),
                    lambda x: x.exchange_bind("other", "events", "private.*"),
                    lambda x: x.exchange_unbind("other", "events", "#")
                ]:
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as err:
                        denied(c.channel())
                    self.assertEqual(err.exception.reply_code, 403)
                for key, headers in [("private.key", {}), ("public.a", {"CC": ["private.x"]}),
                                     ("public.a", {"BCC": ["public.b", "private.x"]})]:
                    x = c.channel()
                    x.confirm_delivery()
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as err:
                        x.basic_publish("events", key, b"denied", pika.BasicProperties(headers=headers))
                    self.assertEqual(err.exception.reply_code, 403)
                    self.assertIsNone(ch.basic_get("q")[0])
                ch.confirm_delivery()
                ch.basic_publish("events", "public.a", b"permitted",
                                 pika.BasicProperties(headers={"BCC": ["public.b"]}))
                ch.basic_publish("other", "private.z", b"independent")
                self.assertEqual(ch.basic_get("q", auto_ack=True)[2], b"permitted")
                self.assertEqual(ch.basic_get("q", auto_ack=True)[2], b"independent")
                self.assertIsNone(ch.basic_get("q")[0])
                ch.queue_unbind("q", "events", "public.*")

    def test_account_topic_proton_and_queue_copies(self):
        self.account("set-password", "alice", b"secret")
        self.permissions(".*", "^(events|q)$", ".*")
        self.topic_permissions("events", "^ok$", ".*")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            with self.account_login(port) as c:
                ch = c.channel()
                ch.exchange_declare("events", "topic")
                ch.queue_declare("q")
                ch.queue_declare("other")
                ch.queue_bind("q", "events", "#")
                client = BlockingConnection(f"amqp://alice:secret@127.0.0.1:{port}", timeout=5,
                                            allowed_mechs="PLAIN", allow_insecure_mechs=True)
                try:
                    with self.assertRaises(LinkDetached) as err:
                        client.create_sender("/exchanges/events/b%61d")
                    self.assertIn("unauthorized-access", str(err.exception))
                    for target, subject, copies in [
                        ("/exchanges/events", "bad", []),
                        ("/exchanges/events/ok", "ignored", ["ok", "bad"]),
                        ("/queues/q", None, ["other"]),
                    ]:
                        sender = client.create_sender(target)
                        msg = Message(body=b"denied", subject=subject,
                                      annotations={symbol("x-cc"): copies} if copies else None)
                        with self.assertRaises(LinkDetached) as err:
                            sender.send(msg)
                        self.assertIn("unauthorized-access", str(err.exception))
                        self.assertIsNone(ch.basic_get("q")[0])
                        self.assertIsNone(ch.basic_get("other")[0])
                    relay = client.create_sender(None)
                    for address, subject in [("/queues/other", None), ("/exchanges/events", "bad"),
                                             ("/exchanges/events/bad", "ok")]:
                        with self.assertRaises(SendException) as err:
                            relay.send(Message(address=address, subject=subject, body=b"denied"))
                        self.assertEqual(err.exception.state, 0x25)
                    for message in [
                        Message(address="/queues/q", user_id=b"bob", body=b"wrong user"),
                        Message(address="/queues/q", body=b"copy",
                                annotations={symbol("x-cc"): ["other"]}),
                        Message(address="/exchanges/events/ok", body=b"copy",
                                annotations={symbol("x-cc"): ["bad"]}),
                    ]:
                        with self.assertRaises(SendException) as err:
                            relay.send(message)
                        self.assertEqual(err.exception.state, 0x25)
                    relay.send(Message(address="/queues/q", user_id=b"alice", body=b"authorized"))
                    self.assertEqual(ch.basic_get("q", auto_ack=True)[2], b"authorized")
                    self.assertIsNone(ch.basic_get("other")[0])
                    sender = client.create_sender("/exchanges/events")
                    sender.send(Message(body=b"valid", subject="ok"))
                    self.assertEqual(ch.basic_get("q", auto_ack=True)[2], b"valid")
                finally:
                    client.close()

    def test_account_topic_transaction_abort(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        self.topic_permissions("events", "^ok$", ".*")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            with self.account_login(port) as c:
                ch = c.channel()
                ch.exchange_declare("events", "topic")
                ch.queue_declare("work")
                ch.queue_bind("work", "events", "#")
                staged = c.channel()
                staged.tx_select()
                staged.basic_publish("events", "ok", b"staged")
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as err:
                    staged.basic_publish("events", "denied", b"blocked")
                    staged.tx_commit()
                self.assertEqual(err.exception.reply_code, 403)
                self.assertIsNone(ch.basic_get("work")[0])
                client = BlockingConnection(f"amqp://alice:secret@127.0.0.1:{port}", timeout=5,
                                            allowed_mechs="PLAIN", allow_insecure_mechs=True)
                try:
                    sender = client.create_sender("/exchanges/events")
                    handler = TxEvents()
                    tx = client.container.declare_transaction(client.conn, handler)
                    client.wait(lambda: handler.result is not None)
                    self.assertEqual(handler.result, "declared")
                    delivery = tx.send(sender.link, Message(body=b"staged", subject="ok"))
                    client.wait(lambda: delivery.settled)
                    self.assertEqual(delivery.remote.data[1].descriptor, 0x24)
                    tx.send(sender.link, Message(body=b"blocked", subject="denied"))
                    with self.assertRaises(LinkDetached) as denied:
                        client.wait(lambda: sender.link.remote_condition is not None)
                    self.assertIn("unauthorized-access", str(denied.exception))
                    handler.result = None
                    tx.commit()
                    client.wait(lambda: handler.result is not None)
                    self.assertEqual(handler.result, "commit_failed")
                    self.assertIsNone(ch.basic_get("work")[0])
                finally:
                    client.close()

    def test_account_topic_inspection(self):
        def show(name="alice", expected=0):
            p = subprocess.run([binary, "show-permissions", name], capture_output=True, timeout=10)
            self.assertEqual(p.returncode, expected, p.stderr)
            if expected:
                self.assertEqual(p.stdout, b"")
                return None
            return json.loads(p.stdout)

        show("missing", 1)
        self.account("set-password", "alice", b"secret")
        denied = {"user": "alice", "vhost": "/", "granted": False, "configure": None,
                  "write": None, "read": None, "topics": {}}
        self.assertEqual(show(), denied)
        self.permissions("^q$", ".*", "^read$")
        self.topic_permissions("λ'events", "^write$", "")
        self.assertEqual(show(), {**denied, "granted": True, "configure": "^q$", "write": ".*",
                                  "read": "^read$", "topics": {"λ'events": {"write": "^write$", "read": ""}}})
        self.account("grant-root", "alice")
        self.assertEqual(show()["topics"]["λ'events"]["read"], "")
        self.account("revoke-root", "alice")
        self.assertEqual(show(), denied)
        name = "λ'; DROP TABLE amqp.queues; --"
        self.account("set-password", name, b"secret")
        self.assertEqual(show(name), {**denied, "user": name})

    def test_account_topic_malformed_snapshot_fails_closed(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        self.topic_permissions("events", "", "")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "2") as port:
            with self.account_login(port) as c:
                c.channel().exchange_declare("events", "topic")
            # A syntactically valid SQL value with a truncated second program.
            self.sql.execute("""UPDATE amqp.vhost_access SET topic_rules=
                                '{"events":["","","0001000001"]}'""")
            with wire.connect(port) as sock:
                sock.sendall(wire.SASL)
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.SASL)
                wire.receive(sock)
                sock.sendall(wire.frame(0x41, 2, b"\xa3\x05PLAIN\xa0\x0d\0alice\0secret"))
                self.assertEqual(sock.recv(1), b"")
            self.topic_permissions("events", "", "")
            with self.account_login(port) as c:
                ch = c.channel()
                ch.confirm_delivery()
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as err:
                    ch.basic_publish("events", "anything", b"blocked")
                self.assertEqual(err.exception.reply_code, 403)

    def test_account_topic_revision_and_capacity(self):
        self.account("set-password", "alice", b"secret")
        self.topic_permissions("events", ".*", ".*", expected=1)
        self.account("grant-root", "alice")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            old = self.account_login(port)
            self.topic_permissions("λ'events", "", "^key$")
            with self.assertRaises(pika.exceptions.ConnectionClosedByBroker):
                old.sleep(3)
            query = "SELECT revision,topic_rules FROM amqp.vhost_access"
            initial = self.sql.execute(query).fetchone()
            self.assertEqual(initial[1]["λ'events"][:2], ["", "^key$"])
            self.topic_permissions("λ'events", "", "^key$")
            self.topic_permissions("bad", "(", ".*", expected=2)
            self.topic_permissions("", ".*", ".*", expected=2)
            self.assertEqual(self.sql.execute(query).fetchone(), initial)
            for i in range(15):
                self.topic_permissions(f"ex{i}", ".*", ".*")
            full = self.sql.execute(query).fetchone()
            self.topic_permissions("overflow", ".*", ".*", expected=1)
            self.assertEqual(self.sql.execute(query).fetchone(), full)
            current = self.account_login(port)
            self.topic_permissions("λ'events")
            with self.assertRaises(pika.exceptions.ConnectionClosedByBroker):
                current.sleep(3)
            self.topic_permissions("replacement", ".*", "")
            with self.account_login(port) as fresh:
                fresh.channel().close()

    def tag_command(self, *args, expected=0):
        result = subprocess.run([binary, *args], capture_output=True, timeout=10)
        self.assertEqual(result.returncode, expected, result.stderr)
        if expected:
            self.assertEqual(result.stdout, b"")
        elif args[0] != "set-user-tags":
            return json.loads(result.stdout)

    def test_account_tags_metadata_and_rotation(self):
        self.account("set-password", "alice", b"secret")
        self.assertEqual(self.tag_command("show-user", "alice"), {"name": "alice", "tags": []})
        self.tag_command("set-user-tags", "alice", "monitoring", "administrator", "monitoring")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                self.account_login(port)
            self.permissions("", "", "")
            before = self.sql.execute("SELECT revision FROM amqp.vhost_access").fetchone()
            with self.account_login(port) as c:
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as denied:
                    c.channel().queue_declare("forbidden")
                self.assertEqual(denied.exception.reply_code, 403)
                self.tag_command("set-user-tags", "alice", "administrator", "λ", "administrator")
                self.assertEqual(self.sql.execute("SELECT revision FROM amqp.vhost_access").fetchone(), before)
                c.sleep(1.5)
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as denied:
                    c.channel().queue_declare("still-forbidden")
                self.assertEqual(denied.exception.reply_code, 403)
            self.account("set-password", "alice", b"changed")
            self.account("revoke-root", "alice")
            self.assertEqual(self.tag_command("show-user", "alice"),
                             {"name": "alice", "tags": ["administrator", "λ"]})
            self.tag_command("set-user-tags", "alice")
            self.assertEqual(self.tag_command("show-user", "alice")["tags"], [])
            self.account("delete-user", "alice")
            self.tag_command("show-user", "alice", expected=1)
            self.tag_command("set-user-tags", "alice", "new", expected=1)

    def test_account_tags_input_and_pagination(self):
        self.assertEqual(self.tag_command("list-users"), {"users": [], "next": None})
        name = "λ'; DROP TABLE amqp.users; --"
        self.account("set-password", name, b"secret")
        tags = ["λ" * 32, "';DROP TABLE amqp.users;--", "$$\\.", "a,b", "team lead"]
        self.tag_command("set-user-tags", name, *tags)
        for invalid in [("",), ("x"*65,), ("λ"*33,), ("a\tb",), ("\u0085",), ("x",)*33]:
            self.tag_command("set-user-tags", name, *invalid, expected=2)
        self.assertEqual(self.tag_command("show-user", name), {"name": name, "tags": sorted(tags)})
        self.sql.execute("""
            INSERT INTO amqp.users(username,salt,verifier)
            SELECT 'u'||lpad(n::text,3,'0'),decode(repeat('00',16),'hex'),decode(repeat('ab',32),'hex')
            FROM generate_series(1,128) n
        """)
        first = self.tag_command("list-users")
        self.assertEqual(first["next"], "u064")
        self.account("delete-user", "u064")
        second = self.tag_command("list-users", first["next"])
        self.assertEqual(second["next"], "u128")
        self.assertEqual(first["users"] + second["users"],
                         [{"name": f"u{n:03}", "tags": []} for n in range(1, 129)])
        last = self.tag_command("list-users", second["next"])
        self.assertEqual(last, {"users": [{"name": name, "tags": sorted(tags)}], "next": None})
        self.assertEqual(self.tag_command("list-users", name), {"users": [], "next": None})
        self.tag_command("list-users", name, "extra", expected=2)
        self.tag_command("show-user", "", expected=2)

    def vhost_cmd(self, *args, expected=0):
        result = subprocess.run([binary, *args], capture_output=True, timeout=10)
        self.assertEqual(result.returncode, expected, result.stderr)
        return result.stdout

    def vhost_setup(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        self.account("add-vhost", "blue")
        self.vhost_cmd("grant-vhost", "alice", "blue")
        return "--accounts", "--postgres", "--max-connections", "8"

    def test_vhost_routing_and_restart(self):
        flags = self.vhost_setup()
        with broker(binary, *flags) as root, broker(binary, *flags, "--vhost", "blue") as blue, \
                self.account_login(root) as a, self.account_login(blue, vhost="blue") as b:
            with self.assertRaises(pika.exceptions.ProbableAccessDeniedError):
                self.account_login(blue)
            for c, body in [(a, b"root"), (b, b"blue")]:
                ch = c.channel()
                ch.queue_declare("work", durable=True)
                ch.exchange_declare("events", "direct", durable=True)
                ch.queue_bind("work", "events", "k")
                ch.tx_select()
                ch.basic_publish("events", "k", body, pika.BasicProperties(delivery_mode=2))
                ch.tx_commit()
            self.assertEqual(a.channel().basic_get("work", auto_ack=True)[2], b"root")
            a.channel().queue_delete("work")
        with broker(binary, *flags, "--vhost", "blue") as blue:
            client = BlockingConnection(f"amqp://alice:secret@127.0.0.1:{blue}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True,
                                        virtual_host="vhost:blue")
            try:
                receiver = client.create_receiver("/queues/work", credit=1)
                msg = receiver.receive(timeout=4)
                self.assertEqual(bytes(msg.body), b"blue")
                receiver.accept()
            finally:
                client.close()

    def test_vhost_admin(self):
        host = "team's space"
        for _ in range(2):
            self.vhost_cmd("add-vhost", host)
        self.assertCountEqual(json.loads(self.vhost_cmd("list-vhosts")), ["/", host])
        self.vhost_cmd("add-vhost", "", expected=2)
        self.vhost_cmd("add-vhost", "x" * 256, expected=2)
        self.vhost_cmd("serve", "--postgres", "--vhost", host, expected=2)
        self.vhost_cmd("serve", "--postgres", "--accounts", "--vhost", "unknown",
                       "--listen", "127.0.0.1:0", "--metrics", "off", expected=1)
        for i in range(14):
            self.vhost_cmd("add-vhost", str(i))
        self.vhost_cmd("add-vhost", "overflow", expected=1)
        self.assertEqual(len(json.loads(self.vhost_cmd("list-vhosts"))), 16)

    def test_channel_limit_shared_vhost(self):
        flags = self.vhost_setup()
        self.account("set-password", "bob", b"secret")
        self.account("grant-root", "bob")
        setting = "set-vhost-max-channels"
        for invalid in ("-1", "4294967296"):
            self.vhost_cmd(setting, "/", invalid, expected=2)
        self.vhost_cmd(setting, "missing", "1", expected=1)
        self.vhost_cmd(setting, "/", "1")

        def check(count, limit):
            self.assertEqual(json.loads(self.vhost_cmd("show-vhost-channels", "/")),
                             {"channels": count, "max_channels": limit})

        with broker(binary, *flags) as first, broker(binary, *flags) as second, \
                broker(binary, *flags, "--vhost", "blue") as blue, \
                self.account_login(first) as a, wire.connect(second) as sock, \
                self.account_login(blue, vhost="blue") as other:
            ch = a.channel()
            other.channel().queue_declare("independent")
            check(1, 1)
            wire.Transport().init(sock, b"\0bob\0secret")
            self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\0"))
            sock.sendall(wire.AMQP + wire.frame(0x10, 1, b"\xa1\x01x"))
            self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.AMQP)
            self.assertEqual(wire.receive(sock)[10], 0x10)
            begin = wire.frame(0x11, 4, b"\x40\x43\x52\x05\x52\x08", 3)
            end = wire.frame(0x17, 0, b"", 3)
            sock.sendall(begin)
            self.assertEqual(wire.receive(sock)[10], 0x11)
            self.assertIn(b"amqp:resource-limit-exceeded", wire.receive(sock))
            sock.sendall(end)
            self.assertEqual(json.loads(self.vhost_cmd("show-user-channels", "bob"))["channels"], 0)
            ch.close()
            check(0, 1)
            sock.sendall(begin)
            accepted = wire.receive(sock)
            self.assertEqual(accepted[10], 0x11)
            local = int.from_bytes(accepted[6:8], "big")
            check(1, 1)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as denied:
                a.channel()
            self.assertEqual(denied.exception.reply_code, 506)
            self.vhost_cmd(setting, "/", "0")
            sock.sendall(end)
            self.assertEqual(wire.receive(sock), wire.frame(0x17, 0, b"", local))
            check(0, 0)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker):
                a.channel()
            self.vhost_cmd(setting, "/", "off")
            a.channel()
            a.channel()
            check(2, None)
        check(0, None)

    def test_channel_limit_cross_host_and_protocol(self):
        flags = self.vhost_setup()
        setting = "set-user-max-channels"
        self.vhost_cmd(setting, "alice", "-1", expected=2)
        self.vhost_cmd(setting, "alice", "4294967296", expected=2)
        self.vhost_cmd(setting, "nobody", "1", expected=1)
        self.vhost_cmd(setting, "alice", "1")
        with broker(binary, *flags) as first, broker(binary, *flags, "--vhost", "blue") as second, \
                self.account_login(first) as a, wire.connect(second) as sock:
            ch = a.channel()
            self.assertEqual(json.loads(self.vhost_cmd("show-user-channels", "alice")),
                             {"channels": 1, "max_channels": 1})
            wire.Transport().init(sock, b"\0alice\0secret")
            self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\0"))
            sock.sendall(wire.AMQP + wire.frame(0x10, 2, b"\xa1\x01x\xa1\x0avhost:blue"))
            self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.AMQP)
            self.assertEqual(wire.receive(sock)[10], 0x10)
            begin = wire.frame(0x11, 4, b"\x40\x43\x52\x05\x52\x08", 3)
            end = wire.frame(0x17, 0, b"", 3)
            sock.sendall(begin)
            self.assertEqual(wire.receive(sock)[10], 0x11)
            denial = wire.receive(sock)
            self.assertEqual(denial[10], 0x17)
            self.assertIn(b"amqp:resource-limit-exceeded", denial)
            sock.sendall(end)
            ch.queue_declare("work")
            ch.close()
            sock.sendall(begin)
            self.assertEqual(wire.receive(sock)[10], 0x11)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as denied:
                a.channel()
            self.assertEqual(denied.exception.reply_code, 506)
            sock.sendall(end)
            self.assertEqual(wire.receive(sock), wire.frame(0x17, 0, b""))
            ch = a.channel()
            self.vhost_cmd(setting, "alice", "0")
            ch.queue_declare("work", passive=True)
            ch.close()
            self.assertEqual(json.loads(self.vhost_cmd("show-user-channels", "alice"))["channels"], 0)
            self.vhost_cmd(setting, "alice", "off")
            a.channel()
            a.channel()
        self.assertEqual(json.loads(self.vhost_cmd("show-user-channels", "alice")),
                         {"channels": 0, "max_channels": None})

    def delay_channel_commit(self):
        self.sql.execute("""
            CREATE FUNCTION amqp.slow_change() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN PERFORM pg_sleep(0.85); RETURN NEW; END $$;
            CREATE CONSTRAINT TRIGGER delay_change AFTER UPDATE ON amqp.connection_leases
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.channels<>NEW.channels)
            EXECUTE FUNCTION amqp.slow_change()
        """)

    def test_channel_heartbeat_during_commit(self):
        flags = self.vhost_setup()
        self.delay_channel_commit()
        with broker(binary, *flags) as port, wire.connect(port) as sock:
            send, receive = self.raw_login(sock, b"\0alice\0secret", heartbeat=1)
            for request, reply, before in [(pika.spec.Channel.Open(), pika.spec.Channel.OpenOk, 0),
                                           (pika.spec.Channel.Close(200, "bye", 0, 0), pika.spec.Channel.CloseOk, 1)]:
                send(1, request)
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), pika.frame.Heartbeat().marshal())
                self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (before,))
                receive(1, reply)
                self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (1 - before,))

    def after_heartbeats(self, sock):
        for _ in range(8):
            reply = wire.receive(sock)
            if reply != wire.EMPTY:
                return reply
        self.fail("no committed reply after eight heartbeats")

    def test_session_heartbeat_during_commit(self):
        flags = self.vhost_setup()
        self.delay_channel_commit()
        with broker(binary, *flags) as port, wire.connect(port) as sock:
            wire.Transport().init(sock, b"\0alice\0secret")
            self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"P\0"))
            sock.sendall(wire.AMQP + wire.frame(0x10, 5, b"\xa1\x01x@@@p\0\0\x01\xf4"))
            self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.AMQP)
            self.assertEqual(wire.receive(sock)[10], 0x10)
            for code, request, before in [(0x11, wire.frame(0x11, 4, b"@CR\x7fR\x7f"), 0),
                                          (0x17, wire.frame(0x17, 0, b""), 1)]:
                sock.sendall(request)
                self.assertEqual(wire.receive(sock), wire.EMPTY)
                self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (before,))
                self.assertEqual(self.after_heartbeats(sock)[10], code)
                self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (1 - before,))

    def test_link_cleanup_heartbeat_during_commit(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            c.channel().queue_declare("work")
            wire.Transport().init(sock)
            self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"P\0"))
            sock.sendall(wire.AMQP + wire.frame(0x10, 5, b"\xa1\x01x@@@p\0\0\x01\xf4")
                         + wire.frame(0x11, 4, b"@CR\x7fR\x7f"))
            self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.AMQP)
            self.assertEqual(wire.receive(sock)[10], 0x10)
            self.assertEqual(wire.receive(sock)[10], 0x11)
            self.source(sock, 0)
            self.sql.execute("""
                CREATE FUNCTION amqp.slow_cleanup() RETURNS trigger LANGUAGE plpgsql
                AS $$ BEGIN PERFORM pg_sleep(0.85); RETURN OLD; END $$;
                CREATE CONSTRAINT TRIGGER delay_cleanup AFTER DELETE ON amqp.subscriptions
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.slow_cleanup()
            """)
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            self.assertEqual(wire.receive(sock), wire.EMPTY)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.subscriptions").fetchone(), (1,))
            self.assertEqual(self.after_heartbeats(sock), wire.frame(0x16, 2, b"p\0\0\0\0A"))
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.subscriptions").fetchone(), (0,))

    def test_channel_limit_late_commit_failure(self):
        flags = self.vhost_setup()
        self.vhost_cmd("set-user-max-channels", "alice", "1")
        with broker(binary, *flags) as port:
            for opening in (True, False):
                with self.subTest(opening=opening), wire.connect(port) as sock:
                    send, receive = self.raw_login(sock, b"\0alice\0secret")
                    if not opening:
                        send(1, pika.spec.Channel.Open())
                        receive(1, pika.spec.Channel.OpenOk)
                    self.sql.execute("""
                        CREATE OR REPLACE FUNCTION amqp.abort_change() RETURNS trigger LANGUAGE plpgsql
                        AS $$ BEGIN RAISE EXCEPTION 'rollback channel change'; END $$;
                        CREATE CONSTRAINT TRIGGER fail_change AFTER UPDATE ON amqp.connection_leases
                        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.channels<>NEW.channels)
                        EXECUTE FUNCTION amqp.abort_change()
                    """)
                    send(1, pika.spec.Channel.Open() if opening else pika.spec.Channel.Close(200, "bye", 0, 0))
                    self.assertEqual(sock.recv(1), b"")
                    self.sql.execute("DROP TRIGGER fail_change ON amqp.connection_leases")
                    for _ in range(40):
                        row = self.sql.execute("SELECT connection_count,channel_count FROM amqp.users").fetchone()
                        if row == (0, 0):
                            break
                        time.sleep(.05)
                    self.assertEqual(row, (0, 0))
                    self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.vhosts WHERE name='/'").fetchone(), (0,))
            with self.account_login(port) as a:
                a.channel().close()

    def test_channel_limit_commit_fence(self):
        flags = self.vhost_setup()
        self.vhost_cmd("set-user-max-channels", "alice", "1")
        with broker(binary, *flags) as port, wire.connect(port) as sock:
            send, receive = self.raw_login(sock, b"\0alice\0secret")
            for method, expected, before in [
                    (pika.spec.Channel.Open(), pika.spec.Channel.OpenOk, 0),
                    (pika.spec.Channel.Close(200, "bye", 0, 0), pika.spec.Channel.CloseOk, 1)]:
                with self.sql.transaction():
                    self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users FOR UPDATE")
                                     .fetchone(), (before,))
                    send(1, method)
                    sock.settimeout(.1)
                    with self.assertRaises(socket.timeout):
                        sock.recv(1)
                sock.settimeout(3)
                receive(1, expected)
                self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(),
                                 (1 - before,))

    def test_channel_limit_session_deadline_and_slot_reuse(self):
        self.vhost_setup()
        self.vhost_cmd("set-user-max-channels", "alice", "0")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "1") as port:
            with wire.connect(port) as sock:
                wire.Transport().init(sock, b"\0alice\0secret")
                self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\0"))
                sock.sendall(wire.AMQP + wire.frame(0x10, 1, b"\xa1\x01x"))
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.AMQP)
                self.assertEqual(wire.receive(sock)[10], 0x10)
                sock.sendall(wire.frame(0x11, 4, b"\x40\x43\x52\x05\x52\x08"))
                self.assertEqual(wire.receive(sock)[10], 0x11)
                self.assertEqual(wire.receive(sock)[10], 0x17)
                # Omit the End response. Heartbeats cannot extend its deadline.
                sock.settimeout(14)
                sock.sendall(wire.EMPTY)
                self.assertEqual(sock.recv(1), b"")
            self.vhost_cmd("set-user-max-channels", "alice", "1")
            with self.account_login(port) as a:
                a.sleep(.2)
                a.channel().queue_declare("work")

    def test_flow_advance_empty_drain(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=0)
            sock.sendall(wire.frame(0x13, 9, b"CR\x7fR\x01R\x7fCCR\x01@A"))
            drained = wire.receive(sock)
            self.assertEqual(drained[10], 0x13)
            self.assertEqual(drained[14:19], b"p\0\0\0\x01")
            self.assertTrue(drained.endswith(b"p\0\0\0\x01p\0\0\0\0@A"))
            # The next delivery needs fresh credit after the unused slot was drained.
            ch.basic_publish("", "work", b"after-drain")
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fR\x01R\x7fCR\x01R\x01"))
            self.assertTrue(wire.receive(sock).endswith(b"after-drain"))
            sock.sendall(wire.frame(0x13, 4, b"R\x01R\x7fCR\x7f"))
            end = wire.receive(sock)
            self.assertEqual(end[10], 0x17)
            self.assertTrue(end.endswith(b"amqp:session:window-violation"))

    def test_duplicate_receiver_name(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            fields = b"\xa1\x01AR\x01A@@\0S(\xc0\x0f\x01\xa1\x0c/queues/work"
            sock.sendall(wire.frame(0x12, 6, fields))
            self.assertEqual(wire.receive(sock)[10], 0x12)
            detach = wire.receive(sock)
            self.assertEqual(detach[10], 0x16)
            self.assertTrue(detach.endswith(b"amqp:resource-locked"))
            sock.sendall(wire.frame(0x16, 2, b"R\x01A"))
            self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 1)
            ch.basic_publish("", "work", b"original")
            self.assertTrue(wire.receive(sock).endswith(b"original"))
            self.source(sock, 1)
            ch.basic_publish("", "work", b"reused")
            self.assertTrue(wire.receive(sock).endswith(b"reused"))

    def test_channel_limit_session_flow_error(self):
        flags = self.vhost_setup()
        self.vhost_cmd("set-user-max-channels", "alice", "1")
        with broker(binary, *flags) as port, self.account_login(port) as a, wire.connect(port) as sock:
            ch = a.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"unsettled")
            ch.close()
            self.open_session(sock, credentials=b"\0alice\0secret")
            self.source(sock, 0)
            self.assertTrue(wire.receive(sock).endswith(b"unsettled"))
            unknown = b"amqp:session:unattached-handle"
            duplicate = b"\xa1\x01BCB@@@\0S)\xc0\x0f\x01\xa1\x0c/queues/work@@C"
            for invalid, condition in (
                    (wire.frame(0x13, 5, b"CR\x7fCR\x7fR\x09"), unknown),
                    (wire.frame(0x14, 4, b"R\x09C\xa0\x01xC", payload=b"\0Su\xa0\0"), unknown),
                    (wire.frame(0x16, 2, b"R\x09A"), unknown),
                    (wire.frame(0x12, 10, duplicate), b"amqp:session:handle-in-use")):
                sock.sendall(invalid)
                end = wire.receive(sock)
                self.assertEqual(end[10], 0x17)
                self.assertTrue(end.endswith(condition))
                self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (0,))
                sock.sendall(wire.frame(0x17, 0, b"") + wire.frame(0x11, 4, b"@CR\x7fR\x7f"))
                self.assertEqual(wire.receive(sock)[10], 0x11)
                self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (1,))
                self.source(sock, 0)
                self.assertTrue(wire.receive(sock).endswith(b"unsettled"))

    def test_channel_limit_invalid_disposition(self):
        flags = self.vhost_setup()
        self.vhost_cmd("set-user-max-channels", "alice", "2")
        with broker(binary, *flags) as port, self.account_login(port) as a, wire.connect(port) as sock:
            ch = a.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            for body in (b"one", b"two"):
                ch.basic_publish("", "work", body)
            ch.close()
            self.open_session(sock, credentials=b"\0alice\0secret")
            sock.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f", channel=1))
            self.assertEqual(wire.receive(sock)[10], 0x11)
            for fields, condition in (
                    (b"ACp\x80\0\0\0A\0S$E", b"amqp:invalid-field"),
                    (b"BCp\xff\xff\xff\xffA\0S$E", b"amqp:invalid-field"),
                    (b"AC@A\0S#\xc0\x03\x02CD", b"amqp:illegal-state"),
                    (b"ACR\x01A\0S$E", b"amqp:illegal-state")):
                # A premature settlement on the second link must also leave
                # the first claim uncommitted when both are in the range.
                for handle in (0, 1):
                    self.source(sock, handle, second=bool(handle))
                    self.assertEqual(wire.receive(sock)[10], 0x14)
                sock.sendall(wire.frame(0x15, 5, fields) + wire.frame(0x15, 5, b"AC@A\0S$E"))
                end = wire.receive(sock)
                self.assertEqual(end[10], 0x17)
                self.assertTrue(end.endswith(condition))
                self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (2, 0))
                self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (1,))
                sock.sendall(wire.frame(0x17, 0, b"") + wire.frame(0x11, 4, b"@CR\x7fR\x7f"))
                self.assertEqual(wire.receive(sock)[10], 0x11)
            sock.sendall(wire.frame(0x17, 0, b"", channel=1))
            self.assertEqual(wire.receive(sock)[6:11], b"\0\x01\0S\x17")

    def test_channel_limit_errant_link(self):
        flags = self.vhost_setup()
        self.vhost_cmd("set-user-max-channels", "alice", "2")
        with broker(binary, *flags) as port, self.account_login(port) as a, wire.connect(port) as sock:
            ch = a.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"leased")
            ch.close()
            self.open_session(sock, credentials=b"\0alice\0secret")
            begin = wire.frame(0x11, 4, b"@CR\x7fR\x7f")
            sock.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f", channel=1))
            self.assertEqual(wire.receive(sock)[10], 0x11)
            sender = wire.frame(0x12, 10, b"\xa1\x01BR\x01B@@@\0S)\xc0\x0f\x01\xa1\x0c/queues/work@@C")
            for extra in (wire.frame(0x14, 1, b"R\x01"), wire.frame(0x13, 5, b"CCR\x01CR\x01"),
                          wire.frame(0x15, 4, b"BC@A"), sender):
                self.source(sock, 0)
                self.assertTrue(wire.receive(sock).endswith(b"leased"))
                sock.sendall(sender)
                self.assertEqual(wire.receive(sock)[10], 0x12)
                self.assertEqual(wire.receive(sock)[10], 0x13)
                # The missing tag faults one link. Reusing the failed handle
                # before completing Detach escalates to a session error.
                sock.sendall(wire.frame(0x14, 4, b"R\x01C@C") + extra)
                self.assertIn(b"amqp:invalid-field", wire.receive(sock))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                end = wire.receive(sock)
                self.assertEqual(end[10], 0x17)
                self.assertTrue(end.endswith(b"amqp:session:errant-link"))
                self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 0))
                self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (1,))
                sock.sendall(wire.frame(0x17, 0, b"") + begin)
                self.assertEqual(wire.receive(sock)[10], 0x11)
            sock.sendall(wire.frame(0x17, 0, b"", channel=1))
            self.assertEqual(wire.receive(sock)[6:11], b"\0\x01\0S\x17")

    def test_channel_limit_session_links_release(self):
        flags = self.vhost_setup()
        self.vhost_cmd("set-user-max-channels", "alice", "1")
        with broker(binary, *flags) as port, self.account_login(port) as a, wire.connect(port) as sock:
            ch = a.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"unsettled")
            ch.close()
            self.open_session(sock, credentials=b"\0alice\0secret")
            self.source(sock, 0)
            self.assertTrue(wire.receive(sock).endswith(b"unsettled"))
            self.source(sock, 1)
            self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (1,))
            sock.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock), wire.frame(0x17, 0, b""))
            self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (0,))
            ch = a.channel()
            self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 0)
            method, _, body = ch.basic_get("work", auto_ack=True)
            self.assertTrue(method.redelivered)
            self.assertEqual(body, b"unsettled")

    def test_channel_limit_server_close_and_cleanup(self):
        flags = self.vhost_setup()
        self.vhost_cmd("set-user-max-channels", "alice", "1")
        with broker(binary, *flags) as port, self.account_login(port) as a:
            ch = a.channel()
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as denied:
                a.channel()
            self.assertEqual(denied.exception.reply_code, 506)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as missing:
                ch.queue_declare("missing", passive=True)
            self.assertEqual(missing.exception.reply_code, 404)
            ch = a.channel()
            ch.queue_declare("work")
            ch.basic_publish("", "work", b"unsettled")
            self.assertEqual(ch.basic_get("work")[2], b"unsettled")
            ch.close()
            self.assertEqual(a.channel().basic_get("work", auto_ack=True)[2], b"unsettled")

    def open_unacked_gets(self, peer, sock):
        spec = pika.spec
        ch = peer.channel()
        ch.confirm_delivery()
        send, receive = self.raw_login(sock, b"\0guest\0guest")
        for channel in (1, 2):
            queue = f"work-{channel}"
            ch.queue_declare(queue)
            ch.basic_publish("", queue, b"")
            send(channel, spec.Channel.Open())
            receive(channel, spec.Channel.OpenOk)
            send(channel, spec.Basic.Get(queue=queue))
            receive(channel, spec.Basic.GetOk)
            prefix = sock.recv(7, socket.MSG_WAITALL)
            self.assertEqual(prefix[:1], b"\x02")
            size = int.from_bytes(prefix[3:], "big")
            self.assertLessEqual(size, 4096)
            self.assertEqual(sock.recv(size + 1, socket.MSG_WAITALL)[-1:], b"\xce")
        return ch, send, receive

    def test_connection_close_requeue_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as peer, \
                wire.connect(port) as sock:
            ch, send, _ = self.open_unacked_gets(peer, sock)
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_second() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF OLD.queue_id=(SELECT id FROM amqp.queues WHERE name='work-2') THEN
                        RAISE EXCEPTION 'rollback at commit' USING ERRCODE='23514';
                    END IF;
                    RETURN NULL;
                END $$;
                CREATE CONSTRAINT TRIGGER fail_second AFTER UPDATE ON amqp.outstanding
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
                WHEN (OLD.delivery IS NOT NULL AND NEW.delivery IS NULL)
                EXECUTE FUNCTION amqp.abort_second()
            """)
            send(0, pika.spec.Connection.Close(200, "bye", 0, 0))
            sock.settimeout(3)
            self.assertEqual(sock.recv(1), b"")
            self.assertTrue(ch.basic_get("work-1", auto_ack=True)[0].redelivered)
            live = self.sql.execute("""SELECT q.name FROM amqp.outstanding o
                JOIN amqp.queues q ON q.id=o.queue_id WHERE o.delivery IS NOT NULL""")
            self.assertEqual(live.fetchall(), [("work-2",)])

    def test_connection_close_waits_for_all_gets(self):
        spec = pika.spec
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as peer, \
                wire.connect(port) as sock:
            ch, send, receive = self.open_unacked_gets(peer, sock)
            with self.sql.transaction():
                locked = self.sql.execute("""SELECT o.tag FROM amqp.outstanding o
                    JOIN amqp.queues q ON q.id=o.queue_id WHERE q.name='work-2' FOR UPDATE OF o""")
                self.assertEqual(locked.rowcount, 1)
                send(0, spec.Connection.Close(200, "bye", 0, 0))
                sock.settimeout(.1)
                with self.assertRaises(socket.timeout):
                    sock.recv(1)
            sock.settimeout(3)
            receive(0, spec.Connection.CloseOk)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.outstanding WHERE delivery IS NOT NULL").fetchone(), (0,))
            for channel in (1, 2):
                delivery, _, _ = ch.basic_get(f"work-{channel}", auto_ack=True)
                self.assertTrue(delivery.redelivered)

    def test_connection_limit_close_waits_for_release(self):
        flags = self.vhost_setup()
        with broker(binary, *flags) as port:
            for protocol in ("0-9-1", "1.0"):
                with self.subTest(protocol=protocol), wire.connect(port) as sock:
                    if protocol == "0-9-1":
                        send, receive = self.raw_login(sock, b"\0alice\0secret")
                    else:
                        wire.Transport().init(sock, b"\0alice\0secret")
                        self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\0"))
                        sock.sendall(wire.AMQP + wire.frame(0x10, 1, b"\xa1\x01x"))
                        self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.AMQP)
                        self.assertEqual(wire.receive(sock)[10], 0x10)
                    with self.sql.transaction():
                        locked = self.sql.execute("SELECT client FROM amqp.connection_leases FOR UPDATE")
                        self.assertEqual(locked.rowcount, 1)
                        if protocol == "0-9-1":
                            send(0, pika.spec.Connection.Close(200, "bye", 0, 0))
                        else:
                            sock.sendall(wire.frame(0x18, 0, b""))
                        sock.settimeout(.1)
                        with self.assertRaises(socket.timeout):
                            sock.recv(1)
                    sock.settimeout(3)
                    if protocol == "0-9-1":
                        receive(0, pika.spec.Connection.CloseOk)
                    else:
                        self.assertEqual(wire.receive(sock), wire.frame(0x18, 0, b""))
                    self.assertEqual(self.sql.execute("SELECT connection_count FROM amqp.users")
                                     .fetchone(), (0,))

    def test_connection_limit_accounts(self):
        flags = self.vhost_setup()
        setting = "set-user-max-connections"
        self.vhost_cmd(setting, "alice", "-1", expected=2)
        self.vhost_cmd(setting, "alice", "4294967296", expected=2)
        self.vhost_cmd(setting, "missing", "1", expected=1)
        self.vhost_cmd(setting, "alice", "1")
        with broker(binary, *flags) as first, broker(binary, *flags, "--vhost", "blue") as second:
            with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                self.account_login(first, pwd="wrong")
            with self.account_login(first) as a:
                self.assertEqual(json.loads(self.vhost_cmd("show-user-limits", "alice")),
                                 {"connections": 1, "max_connections": 1})
                with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                    self.account_login(second, vhost="blue")
                self.assertEqual(json.loads(self.vhost_cmd("show-vhost-limits", "blue")),
                                 {"connections": 0, "max_connections": None})
                self.vhost_cmd(setting, "alice", "0")
                a.channel().queue_declare("work")
            self.assertEqual(json.loads(self.vhost_cmd("show-user-limits", "alice"))["connections"], 0)
            with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                self.account_login(second, vhost="blue")
            self.vhost_cmd(setting, "alice", "off")
            with self.account_login(second, vhost="blue"), self.account_login(first):
                self.assertEqual(json.loads(self.vhost_cmd("show-user-limits", "alice")),
                                 {"connections": 2, "max_connections": None})

    def test_connection_limit_shared_host(self):
        flags = self.vhost_setup()
        self.account("set-password", "bob", b"secret")
        self.account("grant-root", "bob")
        self.vhost_cmd("set-vhost-max-connections", "/", "1")
        with broker(binary, *flags) as first, broker(binary, *flags) as second:
            client = BlockingConnection(f"amqp://alice:secret@127.0.0.1:{first}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                    self.account_login(second, "bob")
                self.assertEqual(json.loads(self.vhost_cmd("show-vhost-limits", "/")),
                                 {"connections": 1, "max_connections": 1})
            finally:
                client.close()
            with self.account_login(second, "bob"):
                self.assertEqual(json.loads(self.vhost_cmd("show-user-limits", "alice"))["connections"], 0)

    def test_connection_limit_crash_recovery(self):
        flags = self.vhost_setup()
        self.vhost_cmd("set-user-max-connections", "alice", "1")
        with broker(binary, *flags, "--vhost", "blue") as second:
            with broker(binary, *flags, observe=True, expected_exit=-9) as (first, _, process):
                a = self.account_login(first)
                a.channel()
                initial = self.sql.execute("SELECT expires FROM amqp.connection_leases").fetchone()[0]
                for _ in range(60):
                    a.sleep(.05)
                    expiry = self.sql.execute("SELECT expires FROM amqp.connection_leases").fetchone()[0]
                    if expiry > initial:
                        break
                self.assertGreater(expiry, initial)
                process.kill()
                self.assertEqual(process.wait(timeout=3), -9)
                with self.assertRaises(pika.exceptions.StreamLostError):
                    a.sleep(1)
            with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                self.account_login(second, vhost="blue")
            for _ in range(130):
                if self.sql.execute("SELECT connection_count FROM amqp.users").fetchone() == (0,):
                    break
                time.sleep(.1)
            self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (0,))
            self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.vhosts WHERE name='/'").fetchone(), (0,))
            with self.account_login(second, vhost="blue"):
                self.assertEqual(json.loads(self.vhost_cmd("show-vhost-limits", "/"))["connections"], 0)

    def test_vhost_queue_limit(self):
        flags = self.vhost_setup()
        limit = "set-vhost-max-queues"
        self.vhost_cmd(limit, "blue", "-1", expected=2)
        self.vhost_cmd(limit, "blue", "4294967296", expected=2)
        self.vhost_cmd(limit, "missing", "1", expected=1)
        self.vhost_cmd(limit, "blue", "1")
        with broker(binary, *flags, "--vhost", "blue", observe=True) as (first, http, _), \
                broker(binary, *flags, "--vhost", "blue") as second, \
                self.account_login(first, vhost="blue") as a, \
                self.account_login(second, vhost="blue") as b:
            one, two = a.channel(), b.channel()
            one.queue_declare("work")
            two.queue_declare("work")
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as full:
                b.channel().queue_declare("next")
            self.assertEqual(full.exception.reply_code, 506)
            one.queue_delete("work")
            two.queue_declare("next")
            self.vhost_cmd(limit, "blue", "0")
            one.queue_declare("next")
            self.assertEqual(json.loads(self.vhost_cmd("show-vhost", "blue")),
                             {"name": "blue", "queues": 1, "max_queues": 0})
            self.vhost_cmd(limit, "blue", "off")
            self.assertIsNone(json.loads(self.vhost_cmd("show-vhost", "blue"))["max_queues"])
            one.queue_declare("work")
            with broker(binary, *flags) as root, self.account_login(root) as c:
                c.channel().queue_declare("root")
                one.confirm_delivery()
                one.basic_publish("", "work", b"sample")
                for _ in range(65):
                    body = probe(http, "/metrics")[1]
                    if b"amqp_sql_messages_ready 1\n" in body:
                        break
                    a.sleep(.1)
                self.assertIn(b"amqp_sql_queues 2\n", body)
                self.assertIn(b"amqp_sql_messages_ready 1\n", body)

    def test_vhost_grants(self):
        flags = self.vhost_setup()
        args = "--vhost", "blue", "alice"
        self.vhost_cmd("set-permissions", *args, "^work$", ".*", ".*")
        self.vhost_cmd("set-topic-permissions", *args, "events", "^key$", ".*")
        self.assertIn(b"^key$", self.vhost_cmd("show-permissions", *args))
        self.assertNotIn(b"^work$", self.vhost_cmd("show-permissions", "alice"))
        self.vhost_cmd("clear-topic-permissions", *args, "events")
        with broker(binary, *flags) as root, broker(binary, *flags, "--vhost", "blue") as blue, \
                self.account_login(root) as a:
            b = self.account_login(blue, vhost="blue")
            b.channel().queue_declare("work")
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as denied:
                b.channel().queue_declare("other")
            self.assertEqual(denied.exception.reply_code, 403)
            self.vhost_cmd("revoke-vhost", "alice", "blue")
            with self.assertRaises(pika.exceptions.ConnectionClosedByBroker) as closed:
                b.sleep(4)
            self.assertEqual(closed.exception.reply_code, 320)
            with self.assertRaises(pika.exceptions.ProbableAuthenticationError):
                self.account_login(blue, vhost="blue")
            a.channel().queue_declare("other")

    def test_vhost_reply_slots(self):
        flags = self.vhost_setup()
        pseudo = "amq.rabbitmq.reply-to"
        with broker(binary, *flags) as root, broker(binary, *flags, "--vhost", "blue") as blue, \
                self.account_login(root) as a, self.account_login(blue, vhost="blue") as b:
            request, worker = b.channel(), b.channel()
            request.confirm_delivery()
            worker.confirm_delivery()
            worker.queue_declare("rpc")
            seen = []
            request.basic_consume(pseudo, lambda _, m, p, body: seen.append(body), auto_ack=True)
            request.basic_publish("", "rpc", b"call", pika.BasicProperties(reply_to=pseudo))
            address = worker.basic_get("rpc", auto_ack=True)[1].reply_to
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as missing:
                a.channel().queue_declare(address, passive=True)
            self.assertEqual(missing.exception.reply_code, 404)
            foreign = a.channel()
            foreign.confirm_delivery()
            foreign.basic_publish("", address, b"foreign", mandatory=True)
            worker.basic_publish("", address, b"local", mandatory=True)
            self.wait_deliveries(b, seen, 1)
            self.assertEqual(seen, [b"local"])

    def test_vhost_dead_letter(self):
        flags = self.vhost_setup()
        with broker(binary, *flags) as root, broker(binary, *flags, "--vhost", "blue") as blue, \
                self.account_login(root) as a, self.account_login(blue, vhost="blue") as b:
            other, ch = a.channel(), b.channel()
            other.queue_declare("sink")
            ch.queue_declare("sink")
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "",
                                                "x-dead-letter-routing-key": "sink"})
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"dead")
            delivery = ch.basic_get("work")[0]
            ch.basic_reject(delivery.delivery_tag, requeue=False)
            self.assertEqual(self.dead_get(b, ch, "sink")[2], b"dead")
            self.assertIsNone(other.basic_get("sink")[0])

    def test_account_cli_validation(self):
        name = "λ'; DROP TABLE amqp.queues; --"
        self.account("grant-root", "missing", expected=1)
        self.account("set-password", name, b"sensitive")
        self.account("grant-root", name)
        self.assertEqual(self.sql.execute("SELECT username FROM amqp.users").fetchone(), (name,))
        self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))
        for pwd in (b"", b"bad\0password", b"x"*256, b"\xff"):
            self.account("set-password", "bad", pwd, expected=2)
        for args in [["--accounts"], ["--accounts", "--postgres", "--test-mode"],
                     ["--accounts", "--postgres", "--listen", "0.0.0.0:0"]]:
            result = subprocess.run([binary, "serve", *args], capture_output=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)

    def test_coordinator_capacity_and_reuse(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                handler = TxEvents()
                tx = client.container.declare_transaction(client.conn, handler)
                client.wait(lambda: handler.result is not None)
                duplicate = TxEvents()
                client.container.declare_transaction(client.conn, duplicate)
                client.wait(lambda: duplicate.result is not None)
                self.assertEqual(duplicate.result, "declare_failed")
                for i in range(33):
                    delivery = tx.send(sender.link, Message(body=b"discard"))
                    client.wait(lambda: delivery.settled)
                    self.assertEqual(delivery.remote.data[1].descriptor, 0x24 if i < 32 else 0x26)
                handler.result = None
                tx.commit()
                client.wait(lambda: handler.result is not None)
                self.assertEqual(handler.result, "commit_failed")
                self.assertIsNone(ch.basic_get("work")[0])
                handler.result = None
                tx = client.container.declare_transaction(client.conn, handler)
                client.wait(lambda: handler.result is not None)
                self.assertEqual(handler.result, "declared")
                delivery = tx.send(sender.link, Message(body=b"live"))
                client.wait(lambda: delivery.settled)
                handler.result = None
                tx.commit()
                client.wait(lambda: handler.result is not None)
                self.assertEqual(handler.result, "committed")
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"live")
            finally:
                client.close()

    def test_coordinator_cross_session_and_stale_transfer(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            self.open_session(sock)
            txn = self.coordinator(sock)
            sock.sendall(wire.frame(0x11, 4, b"\x40\x43\x52\x7f\x52\x7f", channel=1))
            self.assertEqual(wire.receive(sock)[10], 0x11)
            target = b"\0S\x29\xc0\x0f\x01\xa1\x0c/queues/work"
            sock.sendall(wire.frame(0x12, 10, b"\xa1\x01S\x43\x42\x40\x40\x40" + target + b"\x40\x40\x43", channel=1))
            self.assertEqual(wire.receive(sock)[10], 0x12)
            self.assertEqual(wire.receive(sock)[10], 0x13)
            state = b"\0S4\xc0\x0b\x01\xa0\x08" + txn
            fields = b"\x43\x43\xa0\x01x\x43\x42\x42\x40"
            sock.sendall(wire.frame(0x14, 8, fields + state, channel=1, payload=b"\0Su\xa0\x01a"))
            self.assertIn(txn, wire.receive(sock))
            self.assertIsNone(ch.basic_get("work")[0])
            discharge = b"\0Sw\0S2\xc0\x0b\x01\xa0\x08" + txn
            sock.sendall(wire.frame(0x14, 4, b"\x52\x02\x52\x01\xa0\x01b\x43", payload=discharge))
            self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"a")
            fields = b"\x43\x52\x01\xa0\x01y\x43\x42\x42\x40"
            sock.sendall(wire.frame(0x14, 8, fields + state, channel=1, payload=b"\0Su\xa0\x01b"))
            self.assertIn(b"amqp:transaction:unknown-id", wire.receive(sock))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertIsNone(ch.basic_get("work")[0])

    def test_coordinator_delivery_deadline(self):
        with broker(binary, "--test-mode", "--postgres", "--consumer-timeout-ms", "800") as port, \
                connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            txn = self.coordinator(sock)
            ch.basic_publish("", "work", b"original")
            self.assertTrue(wire.receive(sock).endswith(b"original"))
            state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
            sock.sendall(wire.frame(0x15, 5, b"\x41\x43\x40\x41" + state))
            self.assertIn(b"amqp:transaction:timeout", wire.receive(sock))
            sock.sendall(wire.frame(0x16, 2, b"\x52\x02\x41"))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"original")

    def coordinator(self, sock, outcomes=None):
        source = b"@"
        if outcomes is not None:
            symbols = b"".join(bytes([len(name)]) + name for name in outcomes)
            array = bytes([0xe0, 2 + len(symbols), len(outcomes), 0xa3]) + symbols
            source = b"\0S(\xc0" + bytes([10 + len(array), 10]) + b"@" * 9 + array
        fields = b"\xa1\x01T\x52\x02\x42\x40\x40" + source + b"\0S0E\x40\x40\x43"
        sock.sendall(wire.frame(0x12, 10, fields))
        self.assertIn(b"amqp:local-transactions", wire.receive(sock))
        self.assertEqual(wire.receive(sock)[10], 0x13)
        sock.sendall(wire.frame(0x14, 4, b"\x52\x02\x43\xa0\x01a\x43", payload=b"\0Sw\0S1E"))
        result = wire.receive(sock)
        self.assertIn(b"\0S3\xc0\x0b\x01\xa0\x08", result)
        self.assertEqual(wire.receive(sock)[10], 0x13)
        return result[-8:]

    def test_coordinator_rejection_detaches_and_releases(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            txn = self.coordinator(sock, [b"amqp:accepted:list"])
            ch.basic_publish("", "work", b"original")
            self.assertTrue(wire.receive(sock).endswith(b"original"))
            state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
            sock.sendall(wire.frame(0x15, 5, b"\x41\x43\x40\x41" + state))
            sock.sendall(wire.frame(0x14, 4, b"\x52\x02\x52\x01\xa0\x01b\x43",
                                    payload=b"\0Sw\0S2\xc0\x06\x01\xa0\x03bad"))
            detach = wire.receive(sock)
            self.assertEqual(detach[10], 0x16)
            self.assertTrue(detach.endswith(b"amqp:transaction:unknown-id"))
            self.assertEqual(self.sql.execute("SELECT leased FROM amqp.dispatch").fetchone(), (0,))
            sock.sendall(wire.frame(0x16, 2, b"\x52\x02\x41"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            sock.sendall(wire.frame(0x13, 7, b"\x52\x01\x52\x7f\x52\x02\x52\x7f\x43\x52\x01\x52\x01"))
            self.assertTrue(wire.receive(sock).endswith(b"original"))

    def test_coordinator_foreign_discharge(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock)
            valid = self.coordinator(sock)
            for i, txn in enumerate((b"", valid[:7], valid + b"x", valid), 1):
                payload = b"\0Sw\0S2\xc0" + bytes([3 + len(txn), 1, 0xa0, len(txn)]) + txn
                fields = bytes([0x52, 2, 0x52, i, 0xa0, 1, i, 0x43])
                sock.sendall(wire.frame(0x14, 4, fields, payload=payload))
                outcome = wire.receive(sock)
                self.assertEqual(outcome[10], 0x15)
                if txn == valid:
                    self.assertTrue(outcome.endswith(b"\0S$E"))
                else:
                    self.assertIn(b"amqp:transaction:unknown-id", outcome)
                self.assertEqual(wire.receive(sock)[10], 0x13)

    def test_coordinator_second_range(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, second=True)
            self.source(sock, 1, second=True)
            txn = self.coordinator(sock)
            for body in (b"left", b"right"):
                ch.basic_publish("", "work", body)
            for _ in range(2):
                self.assertEqual(wire.receive(sock)[10], 0x14)
            state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
            sock.sendall(wire.frame(0x15, 5, b"\x41\x43\x52\x01\x42" + state))
            sock.sendall(wire.frame(0x13, 10, b"\x52\x02\x52\x7f\x52\x01\x52\x7f" + b"\x40" * 5 + b"\x41"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual(self.sql.execute("SELECT leased FROM amqp.dispatch").fetchone(), (2,))
            discharge = b"\0Sw\0S2\xc0\x0b\x01\xa0\x08" + txn
            sock.sendall(wire.frame(0x14, 4, b"\x52\x02\x52\x01\xa0\x01b\x43", payload=discharge))
            replies = [wire.receive(sock) for _ in range(2)]
            self.assertCountEqual(replies, [wire.frame(0x15, 4, b"\x42\x70" + n.to_bytes(4, "big") + b"\x40\x41")
                                             for n in (0, 1)])
            self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
            self.assertEqual(self.sql.execute("SELECT leased FROM amqp.dispatch").fetchone(), (0,))

    def test_coordinator_presettled_invalid_message(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            self.open_session(sock)
            target = b"\0S\x29\xc0\x0f\x01\xa1\x0c/queues/work"
            sock.sendall(wire.frame(0x12, 10, b"\xa1\x01S\x43\x42\x40\x40\x40" + target + b"\x40\x40\x43"))
            self.assertEqual(wire.receive(sock)[10], 0x12)
            self.assertEqual(wire.receive(sock)[10], 0x13)
            txn = self.coordinator(sock)
            state = b"\0S4\xc0\x0b\x01\xa0\x08" + txn
            for i, body in enumerate((b"\0Su\xa0\x01x", b"invalid"), 1):
                fields = bytes([0x43, 0x52, i, 0xa0, 1, i, 0x43, 0x41, 0x42, 0x40])
                sock.sendall(wire.frame(0x14, 8, fields + state, payload=body))
                if i == 2:
                    self.assertEqual(wire.receive(sock)[10], 0x16)
                    sock.sendall(wire.frame(0x16, 2, b"\x43\x41"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
            discharge = b"\0Sw\0S2\xc0\x0b\x01\xa0\x08" + txn
            sock.sendall(wire.frame(0x14, 4, b"\x52\x02\x52\x03\xa0\x01b\x43", payload=discharge))
            self.assertIn(b"amqp:transaction:rollback", wire.receive(sock))
            self.assertIsNone(ch.basic_get("work")[0])

    def test_coordinator_stale_id_and_large_message(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            now, = self.sql.execute("SELECT floor(extract(epoch FROM clock_timestamp()))::bigint").fetchone()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                handler = TxEvents()
                first = client.container.declare_transaction(client.conn, handler)
                client.wait(lambda: handler.result is not None)
                handler.result = None
                first.commit()
                client.wait(lambda: handler.result is not None)
                self.assertEqual(handler.result, "committed")
                current = TxEvents()
                tx = client.container.declare_transaction(client.conn, current)
                client.wait(lambda: current.result is not None)
                self.assertNotEqual(tx.id, first.id)
                handler.result = None
                first.commit()
                client.wait(lambda: handler.result is not None)
                self.assertEqual(handler.result, "commit_failed")
                payload = b"abc" * 80000
                for body, expiry in ((b"expired", now - 60), (payload, now + 60)):
                    delivery = tx.send(sender.link, Message(body=body, expiry_time=expiry))
                    client.wait(lambda: delivery.settled)
                    self.assertEqual(delivery.remote_state, 0x34)
                current.result = None
                tx.commit()
                client.wait(lambda: current.result is not None)
                self.assertEqual(current.result, "committed")
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], payload)
                self.assertIsNone(ch.basic_get("work")[0])
            finally:
                client.close()

    def test_coordinator_detach_aborts(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"original")
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                receiver = client.create_receiver("/queues/work", credit=1)
                receiver.receive()
                handler = TxEvents()
                tx = client.container.declare_transaction(client.conn, handler, settle_before_discharge=True)
                client.wait(lambda: handler.result is not None)
                tx.accept(receiver.fetcher.unsettled.popleft())
                delivery = tx.send(sender.link, Message(body=b"discard"))
                client.wait(lambda: delivery.settled)
                tx.txn_ctrl.close()
                client.wait(lambda: tx.txn_ctrl.state & tx.txn_ctrl.REMOTE_CLOSED)
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.outstanding WHERE delivery IS NOT NULL").fetchone(), (0,))
                receiver.close()
                sender.send(Message(body=b"next"))
                self.assertEqual([ch.basic_get("work", auto_ack=True)[2] for _ in range(2)],
                                 [b"original", b"next"])
            finally:
                client.close()

    def test_coordinator_mixed_dispositions(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("source")
            ch.queue_declare("output")
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/output")
                for settle in (True, False):
                    for abort in (False, True):
                        ch.basic_publish("", "source", b"original")
                        receiver = client.create_receiver("/queues/source", credit=1)
                        msg = receiver.receive()
                        self.assertEqual(bytes(msg.body), b"original")
                        handler = TxEvents()
                        tx = client.container.declare_transaction(client.conn, handler,
                                                                  settle_before_discharge=settle)
                        client.wait(lambda: handler.result is not None)
                        self.assertEqual(handler.result, "declared")
                        tx.accept(receiver.fetcher.unsettled.popleft())
                        delivery = tx.send(sender.link, Message(body=b"replacement"))
                        client.wait(lambda: delivery.settled)
                        self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.outstanding").fetchone(), (1,))
                        self.assertEqual(ch.basic_get("output"), (None, None, None))
                        handler.result = None
                        if abort:
                            tx.abort()
                        else:
                            tx.commit()
                        client.wait(lambda: handler.result is not None)
                        self.assertEqual(handler.result, "aborted" if abort else "committed")
                        receiver.close()
                        queue, body = ("source", b"original") if abort else ("output", b"replacement")
                        self.assertEqual(ch.basic_get(queue, auto_ack=True)[2], body)
                        self.assertEqual(ch.basic_get("output"), (None, None, None))
                        self.assertEqual(ch.basic_get("source"), (None, None, None))
            finally:
                client.close()

    def test_coordinator_failed_commit(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("source")
            ch.queue_declare("output")
            ch.confirm_delivery()
            ch.basic_publish("", "source", b"original")
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_discharge() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'rollback at commit' USING ERRCODE='23514'; END $$;
                CREATE CONSTRAINT TRIGGER fail_discharge AFTER INSERT ON amqp.messages_1
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_discharge()
            """)
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/output")
                receiver = client.create_receiver("/queues/source", credit=1)
                receiver.receive()
                handler = TxEvents()
                tx = client.container.declare_transaction(client.conn, handler, settle_before_discharge=True)
                client.wait(lambda: handler.result is not None)
                tx.accept(receiver.fetcher.unsettled.popleft())
                delivery = tx.send(sender.link, Message(body=b"replacement"))
                client.wait(lambda: delivery.settled)
                handler.result = None
                tx.commit()
                client.wait(lambda: handler.result is not None)
                self.assertEqual(handler.result, "commit_failed")
                self.assertEqual(ch.basic_get("output"), (None, None, None))
                receiver.close()
                self.assertEqual(ch.basic_get("source", auto_ack=True)[2], b"original")
            finally:
                client.close()

    def test_coordinator_commit_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            ch.exchange_declare("events", "direct")
            ch.queue_bind("work", "events", "ready")
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                route = client.create_sender("/exchanges/events/ready")
                for abort in (True, False):
                    handler = TxEvents()
                    tx = client.container.declare_transaction(client.conn, handler)
                    client.wait(lambda: handler.result is not None)
                    self.assertEqual(handler.result, "declared")
                    self.assertEqual(len(tx.id), 8)
                    for link, body in ((sender, b"first"), (route, b"second")):
                        delivery = tx.send(link.link, Message(body=body))
                        client.wait(lambda: delivery.settled)
                        self.assertEqual(delivery.remote_state, 0x34)
                        self.assertEqual(delivery.remote.data[0], tx.id)
                        self.assertEqual(delivery.remote.data[1].descriptor, 0x24)
                    self.assertEqual(ch.basic_get("work"), (None, None, None))
                    handler.result = None
                    if abort:
                        tx.abort()
                    else:
                        tx.commit()
                    client.wait(lambda: handler.result is not None)
                    self.assertEqual(handler.result, "aborted" if abort else "committed")
                    if abort:
                        self.assertEqual(ch.basic_get("work"), (None, None, None))
                self.assertEqual([ch.basic_get("work", auto_ack=True)[2] for _ in range(2)],
                                 [b"first", b"second"])
            finally:
                client.close()

    def check_pressure_credit(self, peer, expected):
        flow = wire.receive(peer)
        self.assertEqual(flow[10], 0x13)
        self.assertEqual(flow[19:21], b"\x52\x08")
        self.assertEqual(flow[-2:], bytes([0x52, expected]))

    def pressure_publisher(self, stack, port, expected):
        peer = stack.enter_context(wire.connect(port))
        target = b"\0S\x29\xc0\x0f\x01\xa1\x0c/queues/work"
        attach = wire.frame(0x12, 10, b"\xa1\x01SCB@@@" + target + b"@@C")
        peer.sendall(wire.AMQP + wire.frame(0x10, 1, b"\xa1\x01x")
                     + wire.frame(0x11, 4, b"@CR\x7fR\x7f") + attach)
        self.assertEqual(peer.recv(8, socket.MSG_WAITALL), wire.AMQP)
        for code in (0x10, 0x11, 0x12):
            self.assertEqual(wire.receive(peer)[10], code)
        self.check_pressure_credit(peer, expected)
        return peer

    def test_publish_waits_once_for_background_session(self):
        # Gate the periodic maintenance query in this test's private database.
        self.sql.execute("""
            CREATE OR REPLACE FUNCTION amqp.maintain_segments(after_seq bigint)
            RETURNS bigint LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_advisory_xact_lock(7391); RETURN after_seq; END $$
        """)

        def hold_background():
            self.sql.execute("SELECT pg_advisory_lock(7391)")
            for _ in range(250):
                if self.sql.execute("""
                    SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
                    AND application_name='amqp-sql' AND wait_event='advisory'
                    AND query LIKE '%maintain_segments%'
                """).fetchone():
                    return
                time.sleep(.01)
            self.fail("no maintenance query reached the lock")

        with broker(binary, "--test-mode", "--postgres", "--db-connections", "2") as port, \
                connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            spec = pika.spec
            send, receive = self.raw_login(sock, b"\0guest\0guest")
            send(1, spec.Channel.Open())
            receive(1, spec.Channel.OpenOk)
            send(1, spec.Confirm.Select())
            receive(1, spec.Confirm.SelectOk)
            sock.settimeout(2)
            for release in (True, False):
                hold_background()
                try:
                    sock.sendall(pika.frame.Method(1, spec.Basic.Publish(routing_key="work")).marshal()
                                 + pika.frame.Header(1, 0, pika.BasicProperties()).marshal())
                    if release:
                        sock.settimeout(.025)
                        with self.assertRaises(socket.timeout):
                            sock.recv(1)
                        sock.settimeout(2)
                    else:
                        self.assertEqual(receive(1, spec.Channel.Close).reply_code, 506)
                        send(1, spec.Channel.CloseOk())
                finally:
                    self.sql.execute("SELECT pg_advisory_unlock(7391)")
                if release:
                    self.assertEqual(receive(1, spec.Basic.Ack).delivery_tag, 1)
            self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 1)

    def test_database_pressure_reserves_settlement_capacity(self):
        self.sql.execute("""
            CREATE FUNCTION amqp.delay_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_sleep(2); RETURN NEW; END $$;
            CREATE CONSTRAINT TRIGGER delay_commit AFTER INSERT ON amqp.messages_1
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (octet_length(NEW.body) = 0)
            EXECUTE FUNCTION amqp.delay_commit()
        """)
        flags = ("--test-mode", "--allow-direct-amqp10", "--postgres", "--db-connections", "3")
        with broker(binary, *flags, observe=True) as (port, http, _), connect(port) as c, \
                contextlib.ExitStack() as stack:
            events = []
            c.add_on_connection_blocked_callback(lambda _, frame: events.append(frame.method.reason))
            c.add_on_connection_unblocked_callback(lambda *_: events.append("resumed"))
            ch = c.channel()
            ch.confirm_delivery()
            ch.queue_declare("work")
            ch.basic_publish("", "work", b"before")
            first = ch.basic_get("work")[0]
            self.assertIsNotNone(first)
            active = self.pressure_publisher(stack, port, 8)
            spec = pika.spec
            writers = []
            for queue in ("slow1", "slow2", "excess"):
                ch.queue_declare(queue)
                sock = stack.enter_context(wire.connect(port))
                sock.settimeout(5)
                send, receive = self.raw_login(sock, b"\0guest\0guest")
                send(1, spec.Channel.Open())
                receive(1, spec.Channel.OpenOk)
                send(1, spec.Confirm.Select())
                receive(1, spec.Confirm.SelectOk)
                writers.append((queue, sock, send, receive))

            def publish(writer):
                queue, sock, send, _ = writer
                send(1, spec.Basic.Publish(exchange="", routing_key=queue))
                sock.sendall(pika.frame.Header(1, 0, pika.BasicProperties()).marshal())

            for writer in writers[:2]:
                publish(writer)
            for _ in range(24):
                c.process_data_events(time_limit=.05)
                if events:
                    break
            self.assertEqual(events, ["database capacity"])
            self.check_pressure_credit(active, 0)
            publish(writers[2])
            self.assertEqual(writers[2][3](1, spec.Channel.Close).reply_code, 506)
            writers[2][2](1, spec.Channel.CloseOk())
            ch.basic_ack(first.delivery_tag)
            ch.basic_qos(prefetch_count=1)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.outstanding").fetchone(), (0,))
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.messages WHERE octet_length(body)=0").fetchone(), (0,))
            for _ in range(20):
                body = probe(http, "/metrics")[1]
                if b"amqp_sql_database_pressure 1\n" in body:
                    break
                c.sleep(.05)
            self.assertIn(b"amqp_sql_database_pressure 1\n", body)
            self.assertIn(b"amqp_sql_message_buffer_pressure 0\n", body)
            for _, _, _, receive in writers[:2]:
                self.assertEqual(receive(1, spec.Basic.Ack).delivery_tag, 1)
            self.check_pressure_credit(active, 8)
            c.sleep(.25)
            self.assertEqual(events, ["database capacity", "resumed"])
            self.assertIn(b"amqp_sql_database_pressure 0\n", probe(http, "/metrics")[1])
            ch.basic_publish("", "work", b"after")
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"after")
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.messages WHERE octet_length(body)=0").fetchone(), (2,))

    def test_connection_blocked_recovers_with_acks(self):
        spec = pika.spec
        flags = ("--test-mode", "--allow-direct-amqp10", "--postgres", "--message-buffers", "10")
        with broker(binary, *flags, observe=True) as (port, http, _), connect(port) as c, \
                connect(port) as idle, contextlib.ExitStack() as stack:
            events, idle_events = [], []
            for client, seen in [(c, events), (idle, idle_events)]:
                self.assertTrue(client._impl.server_capabilities["connection.blocked"])
                client.add_on_connection_blocked_callback(
                    lambda _, frame, target=seen: target.append(frame.method.reason))
                client.add_on_connection_unblocked_callback(
                    lambda _, frame, target=seen: target.append("resumed"))
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"before")
            first = ch.basic_get("work")[0]
            self.assertIsNotNone(first)

            def wait_for(expected):
                for _ in range(24):
                    c.process_data_events(time_limit=.05)
                    if len(events) >= expected:
                        return
                self.fail(f"missing pressure transition {expected}, got {events}")

            active = self.pressure_publisher(stack, port, 8)
            # Reserve slots with incomplete publishes from other clients.
            # These clients have not negotiated the extension.
            sockets = []
            for _ in range(9):
                sock = stack.enter_context(wire.connect(port))
                send, receive = self.raw_login(sock, b"\0guest\0guest")
                send(1, spec.Channel.Open())
                receive(1, spec.Channel.OpenOk)
                send(1, spec.Basic.Publish(exchange="", routing_key="work"))
                sockets.append(sock)
            wait_for(1)
            self.check_pressure_credit(active, 0)
            late = self.pressure_publisher(stack, port, 0)
            self.assertEqual(events, ["message buffers"])
            for _ in range(20):
                if b"amqp_sql_message_buffer_pressure 1\n" in probe(http, "/metrics")[1]:
                    break
                c.sleep(.05)
            else:
                self.fail("pressure gauge stayed inactive")
            ch.basic_ack(first.delivery_tag)
            ch.basic_qos(prefetch_count=1)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.outstanding").fetchone(), (0,))
            sockets.pop().close()
            c.sleep(.35)
            idle.process_data_events(time_limit=.1)
            self.assertEqual(idle_events, [])
            self.assertEqual(events, ["message buffers"])
            # Still above the low watermark. No duplicate or premature resume.
            sockets[-1].settimeout(.1)
            with self.assertRaises(socket.timeout):
                sockets[-1].recv(1)
            sockets.pop().close()
            wait_for(2)
            self.check_pressure_credit(active, 8)
            self.check_pressure_credit(late, 8)
            late.sendall(wire.frame(0x14, 5, b"CC\xa0\x01tCB", payload=b"\0Su\xa0\x01x"))
            self.assertEqual(wire.receive(late)[10], 0x15)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"x")
            self.assertEqual(events, ["message buffers", "resumed"])
            ch.basic_publish("", "work", b"after")
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"after")
            c.sleep(.15)
            body = probe(http, "/metrics")[1]
            self.assertIn(b"amqp_sql_message_buffer_pressure 0\n", body)
            self.assertIn(b"amqp_sql_message_buffer_pressure_events_total 1\n", body)
            self.assertIn(b"amqp_sql_publishers_blocked_total 1\n", body)
            self.assertIn(b"amqp_sql_publisher_credit_withheld_total 2\n", body)

    def test_channel_flow_auto_ack_and_get(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch, peer = c.channel(), c.channel()
            ch.queue_declare("work")
            peer.confirm_delivery()
            self.assertFalse(ch.flow(False))
            seen = []
            ch.basic_consume("work", lambda *args: seen.append(args[-1]), auto_ack=True)
            peer.basic_publish("", "work", b"pull")
            peer.basic_publish("", "work", b"push")
            c.process_data_events(time_limit=0.25)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"pull")
            self.assertEqual(seen, [])
            self.assertTrue(ch.flow(True))
            for _ in range(30):
                c.process_data_events(time_limit=0.1)
                if seen:
                    break
            self.assertEqual(seen, [b"push"])

    def test_channel_flow_pause_resume(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch, peer = c.channel(), c.channel()
            ch.queue_declare("work")
            peer.queue_declare("other")
            peer.confirm_delivery()
            seen, other = [], []
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume("work", lambda _, m, __, body: seen.append((m.delivery_tag, body)))
            peer.basic_consume("other", lambda *args: other.append(args[-1]), auto_ack=True)
            peer.basic_publish("", "work", b"first")
            for _ in range(30):
                c.process_data_events(time_limit=0.1)
                if seen:
                    break
            self.assertEqual(seen, [(1, b"first")])
            self.assertFalse(ch.flow(False))
            ch.basic_ack(1)
            peer.basic_publish("", "work", b"second")
            ch.basic_publish("", "other", b"live")
            for _ in range(30):
                c.process_data_events(time_limit=0.1)
                if other:
                    break
            self.assertEqual(other, [b"live"])
            self.assertFalse(ch.flow(False))
            self.assertEqual(seen, [(1, b"first")])
            self.assertEqual(peer.queue_declare("work", passive=True).method.message_count, 1)
            self.assertTrue(ch.flow(True))
            for _ in range(30):
                c.process_data_events(time_limit=0.1)
                if len(seen) == 2:
                    break
            self.assertEqual(seen, [(1, b"first"), (2, b"second")])
            ch.basic_ack(2)

    def test_tx_limits_and_reuse(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            peer = c.channel()
            peer.queue_declare("q")
            for bodies in ([b"x"] * 33, [b"x" * 550000] * 2):
                ch = c.channel()
                ch.tx_select()
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    for body in bodies:
                        ch.basic_publish("", "q", body)
                    ch.tx_commit()
                self.assertEqual(error.exception.reply_code, 506)
                self.assertEqual(peer.basic_get("q"), (None, None, None))
            ch = c.channel()
            ch.tx_select()
            for _ in range(32):
                ch.basic_publish("", "q", b"accepted")
            ch.tx_commit()
            self.assertEqual(peer.queue_declare("q", passive=True).method.message_count, 32)

    def test_tx_prefetch_credit(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch, peer = c.channel(), c.channel()
            peer.queue_declare("q")
            peer.confirm_delivery()
            for body in (b"a", b"b"):
                peer.basic_publish("", "q", body)
            seen = []
            ch.basic_qos(prefetch_count=1)
            ch.tx_select()
            ch.basic_consume("q", lambda _, m, __, body: seen.append((m.delivery_tag, body)))
            for _ in range(30):
                c.process_data_events(time_limit=0.1)
                if seen:
                    break
            self.assertEqual(seen, [(1, b"a")])
            ch.basic_ack(1)
            ch.tx_rollback()
            ch.basic_ack(1)
            c.process_data_events(time_limit=0.2)
            self.assertEqual(seen, [(1, b"a")])
            ch.tx_commit()
            for _ in range(30):
                c.process_data_events(time_limit=0.1)
                if len(seen) == 2:
                    break
            self.assertEqual(seen, [(1, b"a"), (2, b"b")])
            ch.basic_ack(2)
            ch.tx_commit()

    def test_tx_stale_routing_snapshot(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch, peer = c.channel(), c.channel()
            peer.queue_declare("q")
            peer.exchange_declare("route", "direct")
            peer.queue_bind("q", "route", "key")
            ch.tx_select()
            ch.basic_publish("", "q", b"discard")
            ch.basic_publish("route", "key", b"stale")
            peer.queue_unbind("q", "route", "key")
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker):
                ch.tx_commit()
            self.assertEqual(peer.basic_get("q"), (None, None, None))

    def test_tx_atomic_ack_publish_and_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch, peer = c.channel(), c.channel()
            peer.queue_declare("in")
            peer.queue_declare("out")
            peer.exchange_declare("route", "topic")
            peer.queue_bind("out", "route", "a.*")
            peer.confirm_delivery()
            peer.basic_publish("", "in", b"original")
            ch.tx_select()
            method, _, body = ch.basic_get("in")
            self.assertEqual(body, b"original")
            ch.basic_ack(method.delivery_tag)
            ch.basic_publish("", "out", b"discard")
            ch.tx_rollback()
            self.assertEqual(peer.basic_get("out"), (None, None, None))
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.outstanding").fetchone(), (1,))
            ch.basic_ack(method.delivery_tag)
            ch.basic_publish("route", "a.b", b"first")
            ch.basic_publish("", "out", b"second")
            ch.tx_select()
            self.assertEqual(peer.basic_get("out"), (None, None, None))
            ch.tx_commit()
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.outstanding").fetchone(), (0,))
            self.assertEqual([peer.basic_get("out", auto_ack=True)[2] for _ in range(2)],
                             [b"first", b"second"])
            ch.tx_commit()
            ch.tx_rollback()

    def test_tx_ack_all_and_requeue(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch, peer = c.channel(), c.channel()
            peer.queue_declare("q")
            peer.confirm_delivery()
            for body in (b"a", b"b", b"c"):
                peer.basic_publish("", "q", body)
            ch.tx_select()
            for _ in range(2):
                ch.basic_get("q")
            ch.basic_ack(0, multiple=True)
            last, _, body = ch.basic_get("q")
            self.assertEqual(body, b"c")
            ch.tx_commit()
            self.assertEqual(self.sql.execute("SELECT tag FROM amqp.outstanding").fetchall(),
                             [(last.delivery_tag,)])
            ch.basic_nack(last.delivery_tag, requeue=True)
            ch.tx_rollback()
            self.assertEqual(peer.basic_get("q"), (None, None, None))
            ch.basic_reject(last.delivery_tag, requeue=True)
            ch.tx_commit()
            self.assertEqual(peer.basic_get("q", auto_ack=True)[2], b"c")

    def test_tx_duplicate_before_commit(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            peer = c.channel()
            peer.queue_declare("q")
            peer.confirm_delivery()
            for body in [b"a", b"b"]:
                peer.basic_publish("", "q", body)
            for mode in ("single", "multiple", "all"):
                with self.subTest(mode=mode):
                    ch = c.channel()
                    ch.tx_select()
                    first = ch.basic_get("q")[0].delivery_tag
                    last = ch.basic_get("q")[0].delivery_tag
                    if mode == "single":
                        ch.basic_ack(first)
                    else:
                        ch.basic_nack(last if mode == "multiple" else 0, multiple=True)
                    ch.basic_publish("", "q", b"discard")
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                        ch.basic_reject(first)
                        ch.queue_declare("q", passive=True)
                    self.assertEqual(error.exception.reply_code, 406)
                    self.assertEqual(peer.queue_declare("q", passive=True).method.message_count, 2)

    def test_tx_deferred_failure(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch, peer = c.channel(), c.channel()
            peer.queue_declare("q")
            peer.confirm_delivery()
            peer.basic_publish("", "q", b"original")
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_tx() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'rollback at commit' USING ERRCODE='23514'; END $$;
                CREATE CONSTRAINT TRIGGER fail_tx AFTER INSERT ON amqp.messages_1
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_tx()
            """)
            ch.tx_select()
            method, _, _ = ch.basic_get("q")
            ch.basic_ack(method.delivery_tag)
            ch.basic_publish("", "q", b"discard")
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                ch.tx_commit()
            self.assertEqual(error.exception.reply_code, 506)
            self.assertEqual(self.sql.execute("SELECT body FROM amqp.messages").fetchall(),
                             [(b"original",)])
            self.assertEqual(peer.basic_get("q", auto_ack=True)[2], b"original")

    def test_tx_mode_isolation(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            peer = c.channel()
            peer.queue_declare("q")
            for action in ("commit", "rollback", "select", "confirm"):
                ch = c.channel()
                if action == "select":
                    ch.confirm_delivery()
                if action == "confirm":
                    ch.tx_select()
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    {"commit": ch.tx_commit, "rollback": ch.tx_rollback,
                     "select": ch.tx_select, "confirm": ch.confirm_delivery}[action]()
                self.assertEqual(error.exception.reply_code, 406)
            ch = c.channel()
            ch.tx_select()
            ch.basic_publish("", "q", b"discard")
            ch.close()
            peer.confirm_delivery()
            peer.basic_publish("", "q", b"live")
            self.assertEqual(peer.basic_get("q", auto_ack=True)[2], b"live")

    def test_tx_recover_retains_prefetch(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch, peer = c.channel(), c.channel()
            peer.queue_declare("q")
            peer.confirm_delivery()
            for body in (b"a", b"b", b"c"):
                peer.basic_publish("", "q", body)
            seen = []
            ch.basic_qos(prefetch_count=2)
            ch.tx_select()
            ch.basic_consume("q", lambda _, m, __, body: seen.append((m.delivery_tag, body)))
            def wait_for(count):
                for _ in range(30):
                    c.process_data_events(time_limit=0.1)
                    if len(seen) >= count:
                        break
                self.assertEqual(len(seen), count)
            wait_for(2)
            ch.basic_ack(1)
            ch.basic_recover(requeue=True)
            wait_for(3)
            c.process_data_events(time_limit=0.2)
            self.assertEqual(seen, [(1, b"a"), (2, b"b"), (3, b"b")])
            ch.tx_commit()
            wait_for(4)
            self.assertEqual(seen[-1], (4, b"c"))
            ch.basic_ack(0, multiple=True)
            ch.tx_commit()

    def test_tx_recover_preserves_staged_tags(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch, peer = c.channel(), c.channel()
            peer.queue_declare("q")
            peer.confirm_delivery()
            for body in (b"a", b"b", b"c", b"d"):
                peer.basic_publish("", "q", body)
            ch.tx_select()
            ch.basic_get("q")
            ch.basic_ack(0, multiple=True)
            for _ in range(3):
                ch.basic_get("q")
            ch.basic_ack(3)
            ch.basic_recover(requeue=True)
            self.assertEqual([peer.basic_get("q", auto_ack=True)[2] for _ in range(2)], [b"b", b"d"])
            self.assertEqual(peer.basic_get("q"), (None, None, None))
            ch.tx_rollback()
            ch.basic_recover(requeue=True)
            self.assertEqual([peer.basic_get("q", auto_ack=True)[2] for _ in range(2)], [b"a", b"c"])
            peer.basic_publish("", "q", b"commit")
            m, _, _ = ch.basic_get("q")
            ch.basic_ack(m.delivery_tag)
            ch.basic_recover(requeue=True)
            ch.tx_commit()
            self.assertEqual(peer.basic_get("q"), (None, None, None))

    def test_tx_return_order_and_deleted_queue(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("old")
            ch.queue_declare("live")
            ch.exchange_declare("none", "direct")
            ch.tx_select()
            seen = []
            ch.add_on_return_callback(lambda _, m, p, b: seen.append(
                (m.reply_code, m.exchange, m.routing_key, p.message_id, b)))
            ch.basic_publish("", "absent", b"rollback", mandatory=True)
            ch.tx_rollback()
            large = b"abc" * 100000
            ch.basic_publish("none", "key", large, pika.BasicProperties(message_id="a"), mandatory=True)
            ch.basic_publish("", "live", b"delivered", mandatory=True)
            ch.basic_publish("", "old", b"lost")
            ch.basic_publish("", "old", b"", pika.BasicProperties(message_id="b"), mandatory=True)
            ch.queue_delete("old")
            ch.queue_declare("old")
            c.process_data_events(time_limit=0.1)
            self.assertEqual(seen, [])
            ch.tx_commit()
            c.process_data_events(time_limit=0.1)
            self.assertEqual(seen, [(312, "none", "key", "a", large), (312, "", "old", "b", b"")])
            self.assertEqual(ch.basic_get("old"), (None, None, None))
            self.assertEqual(ch.basic_get("live")[2], b"delivered")
            ch.basic_ack(1)
            for i in range(31):
                ch.basic_publish("", "absent", bytes([i]), mandatory=True)
            ch.tx_commit()
            c.process_data_events(time_limit=0.1)
            self.assertEqual([r[-1] for r in seen[2:]], [bytes([i]) for i in range(31)])

    def test_tx_rejection_and_mandatory(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch, peer = c.channel(), c.channel()
            peer.queue_declare("q")
            peer.queue_declare("full", arguments={"x-max-length": 0, "x-overflow": "reject-publish"})
            ch.tx_select()
            returned = []
            ch.add_on_return_callback(lambda *args: returned.append(args[-1]))
            ch.basic_publish("", "absent", b"unrouted", mandatory=True)
            ch.tx_commit()
            c.process_data_events(time_limit=0.1)
            self.assertEqual(returned, [b"unrouted"])
            ch.basic_publish("", "q", b"discard")
            ch.basic_publish("", "missing", b"abort", mandatory=True)
            ch.basic_publish("", "full", b"reject")
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker):
                ch.tx_commit()
            c.process_data_events(time_limit=0.1)
            self.assertEqual(returned, [b"unrouted"])
            self.assertEqual(peer.basic_get("q"), (None, None, None))

    def test_direct_reply_commit_failure_and_reuse(self):
        pseudo = "amq.rabbitmq.reply-to"
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch, worker = c.channel(), c.channel()
            worker.confirm_delivery()
            seen = []
            ch.basic_consume(pseudo, lambda *args: seen.append(args[-1]),
                             consumer_tag="reader", auto_ack=True)
            address = self.sql.execute("SELECT address FROM amqp.reply_slots").fetchone()[0]
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_reply() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    RAISE EXCEPTION 'rollback at commit' USING ERRCODE='23514';
                END $$;
                CREATE CONSTRAINT TRIGGER fail_reply AFTER UPDATE ON amqp.reply_slots
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
                WHEN (NEW.pending IS NOT NULL) EXECUTE FUNCTION amqp.abort_reply()
            """)
            with self.assertRaises(pika.exceptions.NackError):
                worker.basic_publish("", address, b"uncommitted")
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.reply_log").fetchone(), (0,))
            self.sql.execute("DROP TRIGGER fail_reply ON amqp.reply_slots")
            ch.close()
            replacement = c.channel(channel_number=ch.channel_number)
            replacement.basic_consume(pseudo, lambda *args: seen.append(args[-1]),
                                      consumer_tag="reader", auto_ack=True)
            fresh, = self.sql.execute("SELECT address FROM amqp.reply_slots").fetchone()
            self.assertNotEqual(fresh, address)
            worker.basic_publish("", address, b"stale", mandatory=True)
            worker.basic_publish("", fresh, b"valid", mandatory=True)
            self.wait_deliveries(c, seen, 1)
            self.assertEqual(seen, [b"valid"])

    def test_direct_reply_dynamic_source(self):
        from proton import Array, Data, Terminus, UNDESCRIBED

        class ReplySource(LinkOption):
            def apply(self, link):
                link.source.expiry_policy = Terminus.EXPIRE_WITH_LINK
                link.source.capabilities.put_object(Array(
                    UNDESCRIBED, Data.SYMBOL, symbol("rabbitmq:volatile-queue")))

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("rpc")
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver(dynamic=True, credit=1, options=[AtMostOnce(), ReplySource()])
                address = receiver.link.remote_source.address
                self.assertTrue(address.startswith("/queues/amq.rabbitmq.reply-to."))
                self.assertTrue(receiver.link.remote_source.dynamic)
                sender = client.create_sender("/queues/rpc")
                unique = uuid.uuid4()
                for mid, basic in [("42", "42"), (unique, "AMQP_UUID:" + str(unique).upper())]:
                    sender.send(Message(body=b"request", reply_to=address, id=mid))
                    _, props, body = ch.basic_get("rpc", auto_ack=True)
                    self.assertEqual((props.reply_to, props.message_id, body), (address[8:], basic, b"request"))
                    ch.basic_publish("", props.reply_to, b"answer",
                                     pika.BasicProperties(correlation_id=props.message_id))
                    reply = receiver.receive(timeout=5)
                    self.assertEqual((bytes(reply.body), reply.correlation_id), (b"answer", mid))
                receiver.close()
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.reply_slots").fetchone(), (0,))
            finally:
                client.close()

    def test_direct_reply_cross_broker(self):
        pseudo = "amq.rabbitmq.reply-to"
        with broker(binary, "--test-mode", "--postgres") as a, broker(
                binary, "--test-mode", "--postgres") as b, connect(a) as c, connect(b) as other:
            request, worker = c.channel(), other.channel()
            request.confirm_delivery()
            worker.confirm_delivery()
            worker.queue_declare("rpc")
            request.queue_declare(pseudo)
            seen = []
            tag = request.basic_consume(pseudo, lambda _, m, p, body: seen.append((m, p, body)),
                                        auto_ack=True)
            props = pika.BasicProperties(content_type="text/plain", reply_to=pseudo,
                                         headers={"traceparent": "trace", "BCC": ["missing"]},
                                         correlation_id="job", message_id="42", expiration="30000")
            request.basic_publish("", "rpc", b"call", props, mandatory=True)
            _, forwarded, body = worker.basic_get("rpc", auto_ack=True)
            self.assertEqual(body, b"call")
            self.assertEqual(forwarded.headers, {"traceparent": "trace"})
            self.assertEqual((forwarded.correlation_id, forwarded.message_id), ("job", "42"))
            address = forwarded.reply_to
            self.assertTrue(address.startswith(pseudo + "."))
            info = worker.queue_declare(address, passive=True).method
            self.assertEqual((info.consumer_count, info.message_count), (1, 0))
            self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchall(), [("rpc",)])
            reply = pika.BasicProperties(correlation_id="job")
            worker.basic_publish("", address, b"answer" * 30000, reply, mandatory=True)
            self.wait_deliveries(c, seen, 1)
            method, info, body = seen[0]
            self.assertEqual((method.consumer_tag, method.routing_key), (tag, address))
            self.assertEqual((info.correlation_id, body), ("job", b"answer" * 30000))
            request.basic_cancel(tag)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.reply_slots").fetchone(), (0,))
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                other.channel().queue_declare(address, passive=True)
            self.assertEqual(error.exception.reply_code, 404)
            worker.basic_publish("", address, b"late", mandatory=True)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.messages").fetchone(), (1,))

    def test_direct_reply_consume_rules(self):
        pseudo = "amq.rabbitmq.reply-to"
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("rpc")
            ch.confirm_delivery()
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                c.channel().basic_consume(pseudo, lambda *_: None)
            self.assertEqual(error.exception.reply_code, 406)
            ch.basic_consume(pseudo, lambda *_: None, auto_ack=True)
            other = c.channel()
            other.confirm_delivery()
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                other.basic_publish("", "rpc", b"invalid", pika.BasicProperties(reply_to=pseudo))
            self.assertEqual(error.exception.reply_code, 406)
            self.assertIsNone(ch.basic_get("rpc", auto_ack=True)[0])
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                ch.basic_consume(pseudo, lambda *_: None, auto_ack=True)
            self.assertEqual(error.exception.reply_code, 406)
            c.channel().queue_declare("rpc", passive=True)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.reply_slots").fetchone(), (0,))

    def test_direct_reply_proton_worker(self):
        pseudo = "amq.rabbitmq.reply-to"
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("rpc")
            ch.confirm_delivery()
            seen = []
            ch.basic_consume(pseudo, lambda *args: seen.append(args[-1]), auto_ack=True)
            ch.basic_publish("", "rpc", b"", pika.BasicProperties(reply_to=pseudo))
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver("/queues/rpc", credit=1)
                msg = receiver.receive()
                self.assertTrue(msg.reply_to.startswith("/queues/" + pseudo + "."))
                sender = client.create_sender(msg.reply_to)
                sender.send(Message(body=b"answer"))
                receiver.accept()
                self.wait_deliveries(c, seen, 1)
                self.assertEqual(seen, [b"answer"])
            finally:
                client.close()

    def test_timeout_failed_requeue(self):
        self.sql.execute("""
            CREATE FUNCTION amqp.abort_timeout() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'rollback timeout at commit' USING ERRCODE='23514';
            END $$;
            CREATE CONSTRAINT TRIGGER fail_timeout AFTER UPDATE ON amqp.outstanding
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
            WHEN (OLD.delivery IS NOT NULL AND NEW.delivery IS NULL)
            EXECUTE FUNCTION amqp.abort_timeout()
        """)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-consumer-timeout": 300})
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"uncommitted")
            self.assertTrue(wire.receive(sock).endswith(b"uncommitted"))
            # A failed cleanup can close the transport. It must never
            # produce a successful Released disposition.
            header = sock.recv(8, socket.MSG_WAITALL)
            if header:
                self.assertEqual(len(header), 8)
                self.assertEqual(sock.recv(3, socket.MSG_WAITALL)[2], 0x16)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 1))
            self.sql.execute("DROP TRIGGER fail_timeout ON amqp.outstanding")
            self.sql.execute("UPDATE amqp.dispatch SET lease_until='-infinity'")
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"uncommitted")

    def test_timeout_queue_args(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            args = {"x-consumer-timeout": 120000}
            ch.queue_declare("work", arguments=args)
            ch.queue_declare("work", arguments=args)
            ch.queue_declare("work", passive=True)
            for value in (0, -1, "1000", 4294967296, True, 120001, None):
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("work", arguments=(
                        {} if value is None else {"x-consumer-timeout": value}))
                self.assertEqual(error.exception.reply_code, 406)
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"long")
            method, _, _ = ch.basic_get("work")
            self.assertEqual(self.sql.execute("""
                SELECT deadline_ns-issued_ns,expires>clock_timestamp()+interval '120 seconds'
                FROM amqp.outstanding""").fetchone(), (120000000000, True))
            self.sql.execute("UPDATE amqp.dispatch SET lease_until=clock_timestamp()+interval '10 seconds'")
            for _ in range(30):
                if self.sql.execute("""SELECT lease_until>clock_timestamp()+interval '45 seconds'
                                    FROM amqp.dispatch""").fetchone()[0]:
                    break
                c.sleep(0.05)
            else:
                self.fail("long delivery lease was not renewed")
            ch.basic_ack(method.delivery_tag)

    def test_timeout_global_get(self):
        with broker(binary, "--test-mode", "--postgres", "--consumer-timeout-ms", "250") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-delivery-limit": 2})
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"item")
            self.assertEqual(ch.basic_get("work")[2], b"item")
            for _ in range(30):
                if ch.is_closed:
                    break
                c.sleep(0.05)
            self.assertTrue(ch.is_closed)
            method, props, body = c.channel().basic_get("work", auto_ack=True)
            self.assertTrue(method.redelivered)
            self.assertEqual((props.headers["x-delivery-count"], body), (1, b"item"))

    def test_timeout_cancel_one_consumer(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.confirm_delivery()
            cancelled, seen = [], []
            ch.add_on_cancel_callback(lambda frame: cancelled.append(frame.method.consumer_tag))
            for queue, timeout in [("slow", 60000), ("fast", 400)]:
                ch.queue_declare(queue, arguments={"x-consumer-timeout": timeout})
                ch.basic_consume(queue, lambda _, m, p, body: seen.append((m.delivery_tag, body)), consumer_tag=queue)
                ch.basic_publish("", queue, queue.encode())
                self.wait_deliveries(c, seen, 1 if queue == "slow" else 2)
            self.wait_deliveries(c, cancelled, 1)
            self.assertEqual(cancelled, ["fast"])
            self.assertTrue(ch.is_open)
            ch.basic_ack(seen[0][0])
            self.assertEqual(ch.basic_get("fast", auto_ack=True)[2], b"fast")
            ch.basic_publish("", "slow", b"still active")
            self.wait_deliveries(c, seen, 3)
            self.assertEqual(seen[-1][1], b"still active")
            ch.basic_ack(seen[-1][0])

    def test_timeout_link_release(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-consumer-timeout": 400})
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=2)
            ch.basic_publish("", "work", b"item")
            self.assertTrue(wire.receive(sock).endswith(b"item"))
            release = wire.receive(sock)
            self.assertEqual(release[10], 0x15)
            self.assertTrue(release.endswith(b"\x42\x70\0\0\0\0\x40\x41\0\x53\x26\x45"))
            self.assertTrue(wire.receive(sock).endswith(b"item"))
            sock.sendall(wire.frame(0x15, 5, b"\x41\x52\x01\x40\x42\0\x53\x24\x45"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_dlx_commit_failure(self):
        self.sql.execute("""
            CREATE FUNCTION amqp.abort_forward() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'rollback forward at commit' USING ERRCODE='23514';
            END $$;
            CREATE CONSTRAINT TRIGGER fail_forward AFTER DELETE ON amqp.dead_letters
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_forward()
        """)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("sink")
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "",
                                                "x-dead-letter-routing-key": "sink",
                                                "x-max-length": 0})
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"retry")
            # A second lease proves the first attempt finished without consuming the pointer.
            for _ in range(80):
                if self.sql.execute("SELECT due > died + interval '1.9 seconds' FROM amqp.dead_letters").fetchone() == (True,):
                    break
                c.sleep(0.05)
            else:
                self.fail("failed forward was not retried")
            self.assertIsNone(ch.basic_get("sink")[0])
            self.sql.execute("DROP TRIGGER fail_forward ON amqp.dead_letters")
            method, props, body = self.dead_get(c, ch, "sink")
            self.assertEqual(body, b"retry")
            self.assertEqual(props.headers["x-death"][0]["count"], 1)
            ch.basic_ack(method.delivery_tag)
            self.assertEqual(self.sql.execute("SELECT pending FROM amqp.dead_sources").fetchone(), (0,))
            self.assertIsNone(ch.basic_get("sink")[0])

    def test_dlx_legacy_history_is_advisory(self):
        old = {"queue": "sink", "exchange": "old", "routing-keys": ["other"],
               "reason": "expired", "extra": {"discard": "me"}}
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            for queue in ("sink", "other"):
                ch.queue_declare(queue)
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "",
                                                "x-dead-letter-routing-key": "sink"})
            ch.confirm_delivery()
            # Naming the actual destination in history cannot block the hop,
            # change routing or forge the broker's first/last death metadata.
            for history in [[old, dict(old, count=4)], [old, dict(old, count=-1)],
                            [old, dict(old, reason="bogus")], [old, dict(old, **{"routing-keys": [1]})],
                            [old, dict(old, **{"original-expiration": "bad"})], [old] * 65]:
                headers = {"x-death": history, "x-first-death-queue": "forged",
                           "x-last-death-queue": "forged", "traceparent": "trace"}
                ch.basic_publish("", "work", b"legacy", pika.BasicProperties(expiration="0", headers=headers))
                method, props, body = self.dead_get(c, ch, "sink")
                self.assertEqual((method.routing_key, body), ("sink", b"legacy"))
                self.assertEqual(props.headers["traceparent"], "trace")
                self.assertEqual(props.headers["x-first-death-queue"], "work")
                self.assertEqual(props.headers["x-last-death-queue"], "work")
                first, *rest = props.headers["x-death"]
                self.assertEqual((first["queue"], first["count"]), ("work", 1))
                if history[1].get("count") == 4:
                    self.assertEqual(rest, [{"queue": "sink", "reason": "expired", "count": 5,
                                             "exchange": "old", "routing-keys": ["other"]}])
                else:
                    self.assertEqual(rest, [])
                ch.basic_ack(method.delivery_tag)
            self.assertIsNone(ch.basic_get("other")[0])

    def test_dlx_legacy_history_to_proton(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("sink")
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "",
                                                "x-dead-letter-routing-key": "sink"})
            ch.confirm_delivery()
            old = {"routing-keys": ["prior"], "exchange": "old", "queue": "before",
                   "reason": "maxlen", "original-expiration": "321", "extra": "discard"}
            ch.basic_publish("", "work", b"expired", pika.BasicProperties(
                expiration="0", headers={"x-death": [old, old]}))
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver("/queues/sink", credit=1)
                msg = receiver.receive()
                active, previous = msg.annotations[symbol("x-opt-deaths")]
                self.assertEqual(active[symbol("queue")], "work")
                self.assertEqual(previous[symbol("queue")], "before")
                self.assertEqual(previous[symbol("routing-keys")], ["prior"])
                self.assertEqual(previous[symbol("count")], 2)
                self.assertEqual(previous[symbol("ttl")], 321)
                self.assertNotIn(symbol("extra"), previous)
                self.assertNotIn(symbol("first-time"), previous)
                receiver.accept()
            finally:
                client.close()

    def test_dlx_expired_to_proton(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("sink")
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "",
                                                "x-dead-letter-routing-key": "sink"})
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"expired", pika.BasicProperties(
                expiration="0", headers={"traceparent": "trace", "CC": ["second"]}))
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver("/queues/sink", credit=1)
                msg = receiver.receive()
                self.assertEqual(bytes(msg.body), b"expired")
                self.assertEqual(msg.properties["traceparent"], "trace")
                death, = msg.annotations[symbol("x-opt-deaths")]
                self.assertEqual(death[symbol("reason")], symbol("expired"))
                self.assertEqual(death[symbol("queue")], "work")
                self.assertEqual(death[symbol("routing-keys")], ["work", "second"])
                self.assertEqual(death[symbol("ttl")], 0)
                self.assertNotIn(symbol("x-cc"), msg.annotations)
                receiver.accept()
            finally:
                client.close()

    def test_dlx_limit(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("sink")
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "",
                                                "x-dead-letter-routing-key": "sink",
                                                "x-delivery-limit": 0})
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"failed")
            method, _, _ = ch.basic_get("work")
            ch.basic_reject(method.delivery_tag, requeue=True)
            method, props, body = self.dead_get(c, ch, "sink")
            self.assertEqual(body, b"failed")
            self.assertEqual(props.headers["x-first-death-reason"], "delivery_limit")
            ch.basic_ack(method.delivery_tag)

    def dead_get(self, c, ch, queue):
        for _ in range(60):
            result = ch.basic_get(queue)
            if result[0]:
                return result
            c.sleep(0.05)
        self.fail(f"No dead letter on {queue}")

    def test_dlx_reject_forward_aborts_at_commit(self):
        self.sql.execute("""
            CREATE FUNCTION amqp.abort_rejection_forward() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'abort rejected forward' USING ERRCODE='23514';
            END $$;
            CREATE CONSTRAINT TRIGGER fail_rejected AFTER DELETE ON amqp.dead_letters
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_rejection_forward()
        """)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("sink")
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "",
                                                "x-dead-letter-routing-key": "sink"})
            ch.basic_publish("", "work", b"retry")
            method, _, _ = ch.basic_get("work")
            ch.basic_reject(method.delivery_tag, requeue=False)
            self.assertEqual(ch.basic_get("sink"), (None, None, None))
            self.assertEqual(ch.basic_get("work"), (None, None, None))
            self.assertEqual(self.sql.execute("SELECT reason FROM amqp.dead_letters").fetchall(),
                             [("rejected",)])
            self.sql.execute("DROP TRIGGER fail_rejected ON amqp.dead_letters")
            method, props, body = self.dead_get(c, ch, "sink")
            self.assertEqual(body, b"retry")
            self.assertEqual(props.headers["x-death"][0]["count"], 1)
            ch.basic_ack(method.delivery_tag)
            self.assertEqual(ch.basic_get("sink"), (None, None, None))

    def test_dlx_reject_before_immediate_get(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("dead", "direct")
            ch.queue_declare("sink")
            ch.queue_bind("sink", "dead", "out")
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "dead",
                                                "x-dead-letter-routing-key": "out"})
            for i in range(12):
                payload = bytes([i])
                ch.basic_publish("", "work", payload)
                method, _, _ = ch.basic_get("work")
                reject = ch.basic_reject if i % 2 else ch.basic_nack
                reject(method.delivery_tag, requeue=False)
                _, props, body = ch.basic_get("sink", auto_ack=True)
                self.assertEqual(body, payload)
                self.assertEqual(props.headers["x-death"][0]["reason"], "rejected")
            self.assertEqual(ch.basic_get("sink"), (None, None, None))
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.dead_letters").fetchone(), (0,))

    def test_dlx_bulk_nack_before_immediate_get(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("sink")
            ch.queue_declare("work", arguments={"x-max-length": 4, "x-dead-letter-exchange": "",
                                                "x-dead-letter-routing-key": "sink"})
            ch.confirm_delivery()
            for requeue in (True, False):
                for i in range(4):
                    ch.basic_publish("", "work", bytes([i]))
                for i in range(4):
                    method, _, body = ch.basic_get("work")
                    self.assertEqual(body, bytes([i]))
                if requeue:
                    for i in range(4):
                        ch.basic_publish("", "work", bytes([i + 4]))
                ch.basic_nack(method.delivery_tag if requeue else 0, multiple=True, requeue=requeue)
                for i in range(4):
                    head, props, body = ch.basic_get("sink", auto_ack=True)
                    self.assertEqual(body, bytes([i]))
                    self.assertEqual(head.message_count, 3 - i)
                    self.assertEqual(props.headers["x-death"][0]["reason"], "maxlen" if requeue else "rejected")
                if requeue:
                    for i in range(4):
                        self.assertEqual(ch.basic_get("work", auto_ack=True)[2], bytes([i + 4]))
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.dead_letters").fetchone(), (0,))

    def test_dlx_reject_nack(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "",
                                                "x-dead-letter-routing-key": "work"})
            ch.confirm_delivery()
            props = pika.BasicProperties(content_type="text/plain", expiration="60000",
                                         headers={"traceparent": "trace", "x-death": "forged"})
            ch.basic_publish("", "work", b"test", props)
            method, _, _ = ch.basic_get("work")
            ch.basic_reject(method.delivery_tag, requeue=False)
            for count in (1, 2):
                method, props, body = self.dead_get(c, ch, "work")
                self.assertEqual(body, b"test")
                self.assertIsNone(props.expiration)
                self.assertEqual(props.content_type, "text/plain")
                self.assertEqual(props.headers["traceparent"], "trace")
                death, = props.headers["x-death"]
                self.assertEqual(death["reason"], "rejected")
                self.assertEqual(death["queue"], "work")
                self.assertEqual(death["count"], count)
                self.assertEqual(death["original-expiration"], "60000")
                self.assertEqual(death["routing-keys"], ["work"])
                if count == 1:
                    ch.basic_nack(method.delivery_tag, requeue=False)
                else:
                    ch.basic_ack(method.delivery_tag)

    def test_dlx_unavailable_routes_do_not_stall_ready_work(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("sink", durable=True)
            for name, exchange, key in [("unbound", "", "missing"), ("absent", "late", "missing"),
                                        ("live", "", "sink")]:
                ch.queue_declare(name, durable=True, arguments={
                    "x-max-length": 0, "x-dead-letter-exchange": exchange,
                    "x-dead-letter-routing-key": key})

        # All entries become visible together. The final one has a live route.
        ids = dict(self.sql.execute("SELECT name,id FROM amqp.queues").fetchall())
        with self.sql.transaction():
            pub = self.sql.execute("INSERT INTO amqp.publishers(vhost) VALUES(1) RETURNING id").fetchone()[0]
            for seq, name in enumerate(["unbound", "absent"] * 12 + ["live"], 1):
                self.sql.execute("SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],'','',%s,%s)",
                                 (pub, seq, ids[name], b"\x00\x00", name.encode()))
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            # The worker must visit the live entry before retrying the first
            # unavailable one. Compare database timestamps, not client time.
            for _ in range(100):
                row = self.sql.execute("""
                    SELECT count(*),min(due)>clock_timestamp(),
                        (SELECT ready FROM amqp.dispatch WHERE queue_id=%s)
                    FROM amqp.dead_letters
                """, (ids["sink"],)).fetchone()
                if row[2]:
                    break
                c.sleep(.05)
            self.assertEqual(row, (24, True, 1))
            self.assertEqual(c.channel().basic_get("sink", auto_ack=True)[2], b"live")

    def test_dlx_retry_after_restart(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "late",
                                                "x-max-length": 0, "x-overflow": "reject-publish-dlx"})
            ch.confirm_delivery()
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("", "work", b"retry")
            self.assertEqual(self.sql.execute("SELECT pending FROM amqp.dead_sources").fetchone(), (1,))
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("late", "topic", internal=True)
            ch.queue_declare("sink")
            ch.queue_bind("sink", "late", "#")
            method, props, body = self.dead_get(c, ch, "sink")
            self.assertEqual((method.exchange, method.routing_key, body), ("late", "work", b"retry"))
            self.assertEqual(props.headers["x-last-death-reason"], "maxlen")
            ch.basic_ack(method.delivery_tag)
            self.assertEqual(self.sql.execute("SELECT pending FROM amqp.dead_sources").fetchone(), (0,))

    def setUp(self):
        admin = db("postgres")
        self.addCleanup(admin.close)
        name = "amqp_wire_" + uuid.uuid4().hex
        ident = sql.Identifier(name)
        admin.execute(sql.SQL("CREATE DATABASE {}").format(ident))
        self.addCleanup(admin.execute, sql.SQL("DROP DATABASE {}").format(ident))
        env = patch.dict(os.environ, PGDATABASE=name)
        env.start()
        self.addCleanup(env.stop)
        subprocess.run([binary, "migrate"], check=True, timeout=30)
        self.sql = db(name)
        self.addCleanup(self.sql.close)

    def test_stream_proton_resume(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"before")
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"held")
            transfer = wire.receive(sock)
            self.assertTrue(transfer.endswith(b"held"))
            self.assertIn(b"\xa3\x0fx-stream-offset\x81" + (1).to_bytes(8, "big"), transfer)
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            ch.basic_publish("", "work", b"while-suspended")
            self.resume_source(sock, 1, [0])
            self.resume_credit(sock, 1, 1, 1)
            replay = wire.receive(sock)
            self.assertEqual(replay[36:], transfer[33:])
            self.assertEqual(replay[35], 0x41)
            sock.sendall(wire.frame(0x15, 5, b"AR\x01@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.resume_credit(sock, 2, 2, 1)
            self.assertTrue(wire.receive(sock).endswith(b"while-suspended"))
            sock.sendall(wire.frame(0x16, 2, b"\x52\x01A"))
            self.assertEqual(wire.receive(sock)[-1], 0x41)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (3, 0))
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.retired").fetchone()[0], 0)

    def test_stream_filter_proton(self):
        from proton import Described

        class Select(LinkOption):
            def __init__(self, descriptor, value, offset=None, reverse=False):
                self.fields = [(symbol("match"), Described(symbol(descriptor), value))]
                if offset is not None:
                    self.fields.append((symbol("at"), Described(symbol("rabbitmq:stream-offset-spec"), offset)))
                if reverse:
                    self.fields.reverse()

            def apply(self, link):
                link.source.filter.put_object(dict(self.fields))

        exact = "apache.org:legacy-amqp-direct-binding:string"
        topic = "apache.org:legacy-amqp-topic-binding:string"
        selector = "apache.org:selector-filter:string"
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("events", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/events")
                ch.basic_publish("", "events", b"key")
                sender.send(Message(body=b"red", subject="color.red", properties={"n": 2}))
                ch.basic_publish("", "events", b"blue", pika.BasicProperties(
                    headers={"x-amqp-subject": "color.blue", "n": 12}))
                sender.send(Message(body=b"green", subject="color.green", properties={"n": 40}))
                for selection, expected in (
                        (Select(exact, "events", "first"), [(0, b"key")]),
                        (Select(topic, "color.*", int32(2), True), [(2, b"blue"), (3, b"green")]),
                        (Select(selector, "n BETWEEN 10 AND 20", "first"), [(2, b"blue")])):
                    reader = client.create_receiver("/queues/events", credit=0, options=selection)
                    filters = reader.link.remote_source.filter
                    filters.rewind()
                    self.assertTrue(filters.next())
                    reply = filters.get_object()
                    self.assertEqual(len(reply), 2)
                    for key, described in selection.fields:
                        self.assertEqual(reply[key].value, described.value)
                    for pos, body in expected:
                        msg = reader.receive(timeout=4)
                        self.assertEqual((msg.annotations[symbol("x-stream-offset")], bytes(msg.body)), (pos, body))
                        reader.accept()
                    reader.close()
                # Without an offset only matching records published after Attach qualify.
                reader = client.create_receiver("/queues/events", credit=0, options=Select(topic, "color.#"))
                ch.basic_publish("", "events", b"skip")
                sender.send(Message(body=b"new", subject="color.green"))
                msg = reader.receive(timeout=4)
                self.assertEqual(bytes(msg.body), b"new")
                reader.accept()
                reader.close()
                self.assertEqual(ch.queue_declare("events", passive=True).method.message_count, 6)
            finally:
                client.close()

    def test_stream_filter_transaction(self):
        position = b"\xa3\x02at\0\xa3\x1brabbitmq:stream-offset-spec\xa1\x05first"
        predicate = b"\xa3\x01p\0\x80\0\0\x46\x8c\0\0\0\x04\xa1\x05n > 1"
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            for i in range(6):
                ch.basic_publish("", "work", bytes([i]), pika.BasicProperties(headers={"n": i%3}))
            self.stream_window_attach(sock, filters=(position,predicate))
            txn = self.coordinator(sock)
            self.acquire_credit(sock, txn, credit=4)
            for i in (2,5):
                frame = wire.receive(sock)
                self.assertIn(b"\0S4\xc0\x0b\x01\xa0\x08" + txn, frame)
                self.assertEqual(frame[26:34], i.to_bytes(8,"big"))
            self.assertEqual(self.stream_window(), [(6,[2,5])])
            self.discharge_acquisition(sock, txn, True)
            for _ in range(2):
                self.assertTrue(wire.receive(sock).endswith(b"\0S&E"))
            self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            for i in (2,5):
                frame = wire.receive(sock)
                self.assertEqual(frame[26:34], i.to_bytes(8,"big"))
                self.assertEqual((frame[39],frame[-1]),(0x42,i))
            self.stream_accept(sock, 2)
            self.stream_accept(sock, 3)
            self.assertEqual(self.stream_window(), [(6,[])])

    def test_stream_filter_metadata_limit(self):
        position = b"\xa3\x02at\0\xa3\x1brabbitmq:stream-offset-spec\xa1\x05first"
        predicate = b"\xa3\x01p\0\x80\0\0\x46\x8c\0\0\0\x04\xa1\x05n > 1"
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"large", pika.BasicProperties(headers={"n": 2, "field":"x"*8192}))
            self.stream_window_attach(sock, filters=(position,predicate))
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
            self.assertIn(b"amqp:resource-limit-exceeded",wire.receive(sock))
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            self.assertEqual(self.stream_window(), [(0,[])])
            self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 1)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.retired").fetchone(), (0,))

    def test_stream_filter_drain_and_resume(self):
        position = b"\xa3\x02at\0\xa3\x1brabbitmq:stream-offset-spec\xa1\x05first"
        predicate = b"\xa3\x01p\0\x80\0\0\x46\x8c\0\0\0\0\xa1\x04blue"
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            # More than one selection page before the first match.
            for _ in range(260):
                ch.basic_publish("", "work", b"skip")
            for body in (b"found", b"again"):
                ch.basic_publish("", "work", body, pika.BasicProperties(headers={"x-amqp-subject": "blue"}))
            ch.basic_publish("", "work", b"skip")
            with wire.connect(port) as sock:
                reply = self.stream_window_attach(sock, filters=(position,predicate))
                self.assertIn(position, reply)
                self.assertIn(predicate, reply)
                sock.sendall(wire.frame(0x13, 9, b"CR\x7fCR\x7fCCR\x04@A"))
                for i, body in enumerate((b"found", b"again")):
                    transfer = wire.receive(sock)
                    self.assertTrue(transfer.endswith(body), transfer)
                    self.assertEqual(transfer[26:34], (260+i).to_bytes(8, "big"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                self.stream_accept(sock, 1)
                self.assertEqual(self.stream_window(), [(263,[260])])
                sock.sendall(wire.frame(0x17, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x17)
        with broker(binary, "--test-mode", "--postgres") as port:
            with wire.connect(port) as sock:
                self.stream_window_attach(sock, filters=(predicate,), error=b"amqp:precondition-failed")
            with wire.connect(port) as sock:
                self.stream_window_attach(sock, [(260,b"@")], filters=(predicate,position))
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                replay = wire.receive(sock)
                self.assertTrue(replay.endswith(b"found"), replay)
                self.assertEqual(replay[39], 0x41)
                self.stream_accept(sock, 0)
                self.assertEqual(self.stream_window(), [(263,[])])

    def test_stream_proton_positions(self):
        from proton import Described, timestamp

        class Position(LinkOption):
            def __init__(self, value):
                self.value = value

            def apply(self, link):
                link.source.filter.put_object({
                    symbol("cursor"): Described(symbol("rabbitmq:stream-offset-spec"), self.value)})

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("events", durable=True, arguments={"x-queue-type": "stream"})
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            ch.basic_publish("", "events", b"first", pika.BasicProperties(
                headers={"x-stream-offset": 888, "x-other": 123, "key": "value"}))
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/events")
                sender.send(Message(body=b"second", annotations={symbol("x-stream-offset"): 999}))
                for pos, index in (("first", 0), (symbol("last"), 1), (int32(1), 1),
                                   (ulong(0), 0), (timestamp(1), 0), ("1h", 0)):
                    receiver = client.create_receiver("/queues/events", credit=0, options=Position(pos))
                    filters = receiver.link.remote_source.filter
                    filters.rewind()
                    self.assertTrue(filters.next())
                    selected = filters.get_object()[symbol("cursor")]
                    self.assertEqual((selected.descriptor, selected.value), (symbol("rabbitmq:stream-offset-spec"), pos))
                    msg = receiver.receive(timeout=4)
                    self.assertEqual(bytes(msg.body), [b"first", b"second"][index])
                    self.assertEqual(msg.annotations[symbol("x-stream-offset")], index)
                    if index == 0:
                        self.assertEqual(msg.annotations[symbol("x-other")], 123)
                        self.assertEqual(msg.properties["key"], "value")
                    receiver.accept()
                    receiver.close()
                for path, pos in (("/queues/work", "first"), ("/queues/events", -1),
                                  ("/queues/events", "bad"), ("/queues/events", ulong(1 << 63)),
                                  ("/queues/events", True), ("missing", "first")):
                    with self.assertRaises(LinkDetached):
                        client.create_receiver(path, credit=0, options=Position(pos))
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues WHERE name='missing'").fetchone()[0], 0)
                released = client.create_receiver("/queues/events", credit=0, options=Position("first"))
                # Proton can expose a body view backed by the received message.
                msg = released.receive(timeout=4)
                self.assertEqual(bytes(msg.body), b"first")
                released.release(delivered=False)
                msg = released.receive(timeout=4)
                self.assertEqual(bytes(msg.body), b"second")
                released.accept()
                released.close()
                settled = client.create_receiver("/queues/events", credit=0,
                                                 options=[Position("first"), AtMostOnce()])
                self.assertEqual(settled.link.remote_snd_settle_mode, Link.SND_SETTLED)
                for index in range(2):
                    self.assertEqual(settled.receive(timeout=4).annotations[symbol("x-stream-offset")], index)
                settled.close()
                current = client.create_receiver("/queues/events", credit=0)
                new = client.create_receiver("/queues/events", name="explicit-next", credit=0, options=Position("next"))
                payload = b"x" * 200000
                ch.basic_publish("", "events", payload)
                for receiver in (current, new):
                    msg = receiver.receive(timeout=5)
                    self.assertEqual(bytes(msg.body), payload)
                    self.assertEqual(msg.annotations[symbol("x-stream-offset")], 2)
                    receiver.accept()
                    receiver.close()
                self.assertEqual(ch.queue_declare("events", passive=True).method.message_count, 3)
            finally:
                client.close()

    def test_stream_management_and_consumer_limits(self):
        args = {"x-queue-type": "stream", "x-max-length-bytes": 512, "x-max-age": "60s"}
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, connect(port) as c:
            self.open_session(sock)
            self.management_pair(sock, 0)
            self.management_send(sock, 0, "PUT", "/queues/history", {"arguments": args}, split=True)
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.management_credit(sock, 1, 16, outgoing=2)
            self.assertEqual(self.management_receive(sock, 0)["type"], "stream")
            self.management_send(sock, 1, "GET", "/queues/history")
            info = self.management_receive(sock, 1)
            self.assertEqual((info["arguments"], info["type"]), (args, "stream"))
            c.channel().queue_declare("work")
            for name, count, auto, offset in (("history", 0, False, None),
                                               ("history", 1, True, None),
                                               ("history", 1, False, "invalid"),
                                               ("history", 1, False, -1),
                                               ("work", 1, False, "first")):
                ch = c.channel()
                ch.basic_qos(prefetch_count=count)
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as err:
                    ch.basic_consume(name, lambda *args: None, auto_ack=auto,
                                     arguments={} if offset is None else {"x-stream-offset": offset})
                self.assertEqual(err.exception.reply_code, 406)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.subscriptions").fetchone()[0], 0)

    def test_stream_retention_during_unacked_delivery(self):
        flags = ("--test-mode", "--postgres")
        with broker(binary, *flags) as first, broker(binary, *flags) as second, \
                connect(first) as publisher, connect(second) as reader:
            p = publisher.channel()
            p.queue_declare("events", durable=True, arguments={"x-queue-type": "stream", "x-max-length-bytes": 1})
            p.confirm_delivery()
            p.basic_publish("", "events", b"a")
            r = reader.channel()
            r.basic_qos(prefetch_count=1)
            seen = []
            r.basic_consume("events", lambda _, m, h, body: seen.append((m.delivery_tag, h.headers, body)),
                            arguments={"x-stream-offset": "first"})
            self.wait_deliveries(reader, seen, 1)
            self.assertEqual(seen[0][1:], ({"x-stream-offset": 0}, b"a"))
            for body in (b"b", b"c", b"d"):
                p.basic_publish("", "events", body)
            r.basic_ack(seen[0][0])
            self.wait_deliveries(reader, seen, 2)
            self.assertEqual(seen[1][1:], ({"x-stream-offset": 3}, b"d"))
            r.basic_nack(seen[1][0], requeue=False)
            self.assertEqual(r.queue_declare("events", passive=True).method.message_count, 1)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.retired").fetchone()[0], 0)

    def test_stream_consumer_replay(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("history", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            for body in (b"zero", b"one", b"two"):
                ch.basic_publish("", "history", body, pika.BasicProperties(
                    headers={"x-stream-offset": 99, "keep": True}))
            def reader(offset):
                consumer = c.channel()
                consumer.basic_qos(prefetch_count=1)
                received = []
                def take(channel, method, props, body):
                    received.append((method.delivery_tag, props.headers["x-stream-offset"], body))
                    self.assertTrue(props.headers["keep"])
                consumer.basic_consume("history", take, arguments={} if offset is None else {"x-stream-offset": offset})
                return consumer, received
            a, first = reader("first")
            b, second = reader(1)
            self.wait_deliveries(c, first, 1)
            self.wait_deliveries(c, second, 1)
            self.assertEqual(first[0][1:], (0, b"zero"))
            self.assertEqual(second[0][1:], (1, b"one"))
            a.basic_ack(first[0][0])
            self.wait_deliveries(c, first, 2)
            self.assertEqual(first[1][1:], (1, b"one"))
            self.assertEqual(len(second), 1)
            b.basic_ack(second[0][0])
            self.wait_deliveries(c, second, 2)
            self.assertEqual(second[1][1:], (2, b"two"))
            a.close()
            b.close()
            for start in ("1h", datetime.datetime.fromtimestamp(1, datetime.timezone.utc)):
                replay, old = reader(start)
                self.wait_deliveries(c, old, 1)
                self.assertEqual(old[0][1:], (0, b"zero"))
                replay.close()
            latest, last = reader("last")
            self.wait_deliveries(c, last, 1)
            self.assertEqual(last[0][1:], (2, b"two"))
            latest.close()
            tail, new = reader(None)
            ch.basic_publish("", "history", b"three", pika.BasicProperties(headers={"keep": True}))
            self.wait_deliveries(c, new, 1)
            self.assertEqual(new[0][1:], (3, b"three"))
            tail.basic_ack(new[0][0])
            tail.close()
            self.assertEqual(ch.queue_declare("history", passive=True).method.message_count, 4)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.retired").fetchone()[0], 0)

    def test_stream_policy_live_and_definitions(self):
        def admin(*args, data=None):
            return subprocess.check_output([binary, *args], input=data, timeout=25)

        for flags in [[], ["--max-age", "0s"], ["--max-age", "1D", "--max-age", "1D"],
                      ["--max-length-bytes", "-1"], ["--max-length", "10"]]:
            with self.assertRaises(subprocess.CalledProcessError):
                admin("set-stream-policy", "/", "bad", ".*", "1", *flags)
        with self.assertRaises(subprocess.CalledProcessError):
            admin("set-operator-stream-policy", "/", "bad", ".*", "1", "--max-age", "1h")
        args = {"x-queue-type": "stream", "x-max-length-bytes": 4}
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("events", durable=True, arguments=args)
            admin("set-stream-policy", "/", "age", "^events$", "2",
                  "--max-age", "1D", "--max-length-bytes", "12")
            ch.confirm_delivery()
            for body in (b"aaaa", b"bbbb", b"cccc"):
                ch.basic_publish("", "events", body)
            self.assertEqual(ch.queue_declare("events", durable=True, arguments=args).method.message_count, 3)
            admin("set-operator-stream-policy", "/", "cap", "^events$", "1", "--max-length-bytes", "8")
            self.assertEqual(ch.queue_declare("events", passive=True).method.message_count, 2)
            self.assertEqual(json.loads(admin("list-stream-policies", "/"))[0]["max-age"], "86400s")
            self.assertEqual(json.loads(admin("list-operator-stream-policies", "/"))[0]["max-length-bytes"], 8)
        doc = json.loads(admin("export-definitions"))
        self.assertEqual(doc["queues"][0]["arguments"], args)
        self.assertEqual(doc["policies"][0]["apply-to"], "streams")
        doc["policies"][0]["definition"]["max-age"] = "24h"
        admin("import-definitions", data=json.dumps(doc).encode())
        admin("clear-operator-stream-policy", "/", "cap")
        admin("clear-stream-policy", "/", "age")
        admin("import-definitions", data=json.dumps(doc).encode())
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.confirm_delivery()
            for body in (b"dddd", b"eeee", b"ffff"):
                ch.basic_publish("", "events", body)
            self.assertEqual(ch.queue_declare("events", passive=True).method.message_count, 2)
            seen = []
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume("events", lambda _, m, h, body: seen.append((h.headers["x-stream-offset"], body)),
                             arguments={"x-stream-offset": "first"})
            self.wait_deliveries(c, seen, 1)
            self.assertEqual(seen, [(4, b"eeee")])

    def test_stream_declare_append_restart(self):
        args = {"x-queue-type": "stream", "x-max-length-bytes": 8, "x-max-age": "1h"}
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("history", durable=True, arguments=args)
            ch.exchange_declare("logs", "fanout", durable=True)
            ch.queue_bind("history", "logs")
            ch.confirm_delivery()
            for body in (b"aaaa", b"bbbb", b"cccc"):
                ch.basic_publish("logs", "", body, pika.BasicProperties(expiration="0", delivery_mode=2))
            self.assertEqual(ch.queue_declare("history", passive=True).method.message_count, 2)
            for op in (lambda x: x.queue_declare("history", durable=True),
                       lambda x: x.queue_declare("history", durable=True, arguments=dict(args, **{"x-max-age": "2h"})),
                       lambda x: x.queue_declare("temporary", arguments=args),
                       lambda x: x.queue_purge("history"),
                       lambda x: x.basic_get("history", auto_ack=True)):
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as err:
                    op(c.channel())
                self.assertEqual(err.exception.reply_code, 406)
        doc = subprocess.check_output([binary, "export-definitions"], timeout=25)
        self.assertEqual(json.loads(doc)["queues"][0]["arguments"], dict(args, **{"x-max-age": "3600s"}))
        subprocess.run([binary, "import-definitions"], input=doc, check=True, timeout=25)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            self.assertEqual(ch.queue_declare("history", durable=True, arguments=args).method.message_count, 2)
            ch.confirm_delivery()
            ch.basic_publish("", "history", b"dddd")
            q = self.sql.execute("SELECT id FROM amqp.queues WHERE name='history'").fetchone()[0]
            self.assertEqual(self.sql.execute("SELECT stream_offset,body FROM amqp.stream_record(%s,0)",
                                              (q,)).fetchone(), (2, b"cccc"))
            self.assertEqual(self.sql.execute("SELECT stream_offset,body FROM amqp.stream_record(%s,3)",
                                              (q,)).fetchone(), (3, b"dddd"))
            ch.queue_delete("history")

    def test_definitions_grants(self):
        def dump():
            return subprocess.check_output([binary, "export-definitions"], timeout=25)

        def load(doc, success=True):
            result = subprocess.run([binary, "import-definitions"], input=json.dumps(doc).encode(),
                                    capture_output=True, timeout=25)
            self.assertEqual(result.returncode == 0, success, result.stderr)

        def revision():
            return self.sql.execute("SELECT revision FROM amqp.vhost_access").fetchone()[0]

        self.account("set-password", "alice", b"secret")
        self.permissions("^(events|jobs)$", "^(events|jobs)$", "^(events|jobs)$")
        self.topic_permissions("events", "^public$", "^public$")
        exported = dump()
        doc = json.loads(exported)
        self.assertNotIn("users", doc)
        self.assertEqual(doc["permissions"], [{"user": "alice", "vhost": "/", "configure": "^(events|jobs)$",
                                              "write": "^(events|jobs)$", "read": "^(events|jobs)$"}])
        self.assertEqual(doc["topic_permissions"], [{"user": "alice", "vhost": "/", "exchange": "events",
                                                    "write": "^public$", "read": "^public$"}])
        self.account("revoke-root", "alice")
        load({"topic_permissions": doc["topic_permissions"]}, False)
        rules = [dict(doc["topic_permissions"][0], exchange=f"ev{i}") for i in range(17)]
        load(dict(doc, topic_permissions=rules), False)
        self.assertEqual(json.loads(dump())["permissions"], [])
        load({"permissions": doc["permissions"]})
        previous = revision()
        load(doc)
        self.assertGreater(revision(), previous)
        current = revision()
        load(doc)
        self.assertEqual(revision(), current)
        self.assertEqual(dump(), exported)
        for section in ("permissions", "topic_permissions"):
            for change in ({"read": ".*"}, {"user": "unknown"}, {"write": "("}, {"program": "01"}):
                load({"vhosts": [{"name": "rolled-back"}], section: [dict(doc[section][0], **change)]}, False)
                self.assertEqual(revision(), current)
                self.assertEqual(dump(), exported)
        with broker(binary, "--accounts", "--postgres") as port, self.account_login(port) as c:
            ch = c.channel()
            ch.exchange_declare("events", "topic")
            ch.queue_declare("jobs")
            ch.queue_bind("jobs", "events", "public")
            for action in (lambda other: other.queue_declare("forbidden"),
                           lambda other: other.queue_bind("jobs", "events", "private"),
                           lambda other: other.basic_publish("events", "private", b"blocked")):
                other = c.channel()
                other.confirm_delivery()
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as err:
                    action(other)
                self.assertEqual(err.exception.reply_code, 403)
            ch.confirm_delivery()
            ch.basic_publish("events", "public", b"accepted")
            self.assertEqual(ch.basic_get("jobs", auto_ack=True)[2], b"accepted")
            client = BlockingConnection(f"amqp://alice:secret@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                for address in ("/exchanges/events/private", "/queues/forbidden"):
                    with self.assertRaises(LinkDetached) as err:
                        client.create_sender(address)
                    self.assertIn("unauthorized-access", str(err.exception))
                client.create_sender("/exchanges/events/public").send(Message(body=b"restored"))
                self.assertEqual(ch.basic_get("jobs", auto_ack=True)[2], b"restored")
            finally:
                client.close()
        self.sql.execute("UPDATE amqp.vhost_access SET read_pattern='.*'")
        result = subprocess.run([binary, "export-definitions"], capture_output=True, timeout=25)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, b"")

    def test_definitions_roundtrip(self):
        def load(data):
            subprocess.run([binary, "import-definitions"], input=data, check=True, timeout=25)

        def dump():
            return subprocess.check_output([binary, "export-definitions"], timeout=25)

        settings = {"x-message-ttl": 123456, "x-max-length": 20, "x-max-priority": 4,
                    "x-consumer-timeout": 60000, "custom": ["v", True, 1]}
        other = "sales' $import$"
        load(json.dumps({
            "vhosts": [{"name": "/"}, {"name": other, "limits": {"max-queues": 1, "max-channels": 7}}],
            "parameters": [{"name": "limits", "component": "vhost-limits", "vhost": other,
                            "value": {"max-connections": 3}}],
            "exchanges": [{"name": "ev", "vhost": "/", "type": "topic"},
                          {"name": "ae", "vhost": "/", "type": "fanout"},
                          {"name": "hdr", "vhost": "/", "type": "headers"}],
            "queues": [{"name": "jobs", "vhost": "/", "arguments": settings},
                       {"name": "jobs", "vhost": other, "type": "quorum"}],
            "bindings": [{"source": "ev", "destination_type": "exchange", "destination": "hdr",
                          "routing_key": "a.*", "vhost": "/"},
                         {"source": "hdr", "destination_type": "queue", "destination": "jobs",
                          "routing_key": "", "vhost": "/", "arguments": {"x-match": "all", "color": "red"}}],
            "policies": [{"vhost": "/", "name": "cap", "apply-to": "queues", "pattern": "^jobs$",
                          "priority": 1, "definition": {"max-length": 5}}],
            "operator_policies": [{"vhost": "/", "name": "alt", "apply-to": "exchanges",
                                   "pattern": "^ev$", "definition": {"alternate-exchange": "ae"}}],
        }).encode())
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            q = ch.queue_declare("", exclusive=True).method.queue
            ch.queue_bind(q, "ev", "private")
            ch.queue_declare("typed", durable=True, arguments={"custom": b"binary"})
            ch.confirm_delivery()
            ch.basic_publish("", "jobs", b"left behind")
            exported = dump()
        doc = json.loads(exported)
        self.assertEqual(doc["parameters"][0]["value"], {"max-connections": 3, "max-queues": 1, "max-channels": 7})
        self.assertEqual(len(doc["bindings"]), 2)
        queues = {(row["vhost"], row["name"]): row for row in doc["queues"]}
        self.assertEqual(len(queues), 3)
        self.assertEqual(queues[other, "jobs"]["type"], "quorum")
        self.assertEqual(queues["/", "jobs"]["arguments"], dict(settings, **{"x-queue-type": "classic"}))
        self.assertEqual(doc["policies"][0]["definition"], {"max-length": 5})
        self.assertEqual(doc["operator_policies"][0]["definition"], {"alternate-exchange": "ae"})
        self.assertIn("amqp_sql_arguments", queues["/", "typed"])
        queues["/", "typed"]["arguments"]["custom"] = "changed"
        self.assertNotEqual(subprocess.run([binary, "import-definitions"], input=json.dumps(doc).encode(),
                                           capture_output=True, timeout=25).returncode, 0)
        admin = db("postgres")
        self.addCleanup(admin.close)
        name = "amqp_wire_" + uuid.uuid4().hex
        ident = sql.Identifier(name)
        admin.execute(sql.SQL("CREATE DATABASE {}").format(ident))
        self.addCleanup(admin.execute, sql.SQL("DROP DATABASE {}").format(ident))
        with patch.dict(os.environ, PGDATABASE=name):
            subprocess.run([binary, "migrate"], check=True, timeout=30)
            load(exported)
            load(exported)
            self.assertEqual(dump(), exported)
            with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
                ch = c.channel()
                ch.queue_declare("typed", durable=True, arguments={"custom": b"binary"})
                ch.confirm_delivery()
                self.assertIsNone(ch.basic_get("jobs", auto_ack=True)[0])
                ch.basic_publish("ev", "a.1", b"picked", pika.BasicProperties(headers={"color": "red"}))
                self.assertEqual(ch.basic_get("jobs", auto_ack=True)[2], b"picked")

    def test_definitions_rollback(self):
        before = subprocess.check_output([binary, "export-definitions"], timeout=25)
        for data in (
            b'{"vhosts":[{"name":"new","name":"wrong"}]}',
            b'{"vhosts":[{"name":"new","limits":{"max-queues":0}}],"queues":[{"vhost":"new","name":"q"}]}',
            b'{"vhosts":[{"name":"new","limits":{"max-queues":2}}],"parameters":[{"name":"limits",'
            b'"component":"vhost-limits","vhost":"new","value":{"max-queues":3}}]}',
            b'{"vhosts":[{"name":"new","limits":{"max-channels":4294967296}}]}',
            b'{"vhosts":[{"name":"new","limits":{"max-channels":2}}],"parameters":[{"name":"limits",'
            b'"component":"vhost-limits","vhost":"new","value":{"max-channels":3}}]}',
            b'{"vhosts":[{"name":"new","limits":{"max-connections":4294967296}}]}',
            b'{"vhosts":[{"name":"new"}],"users":[{"name":"ignored"}]}',
            b'{"vhosts":[{"name":"new"}],"queues":[{"vhost":"new","name":"q","type":"unknown"}]}',
            b'{"vhosts":[{"name":"new"}],"queues":[{"vhost":"new","name":"q"},'
            b'{"vhost":"new","name":"q","durable":false}]}',
            b'{"vhosts":[{"name":"new"}],"queues":[{"vhost":"new","name":"q"}],'
            b'"bindings":[{"vhost":"new","source":"absent","destination_type":"queue",'
            b'"destination":"q","routing_key":"r"}]}',
            b'{"vhosts":[{"name":"new"}],"policies":[{"vhost":"new","name":"a","apply-to":"queues",'
            b'"pattern":".*","definition":{"max-length":3}},{"vhost":"new","name":"a",'
            b'"apply-to":"queues","pattern":".*","definition":{"max-length":4}}]}',
        ):
            with self.subTest(data=data):
                result = subprocess.run([binary, "import-definitions"], input=data, capture_output=True, timeout=25)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(subprocess.check_output([binary, "export-definitions"], timeout=25), before)

    def wait_deliveries(self, connection, deliveries, count):
        for _ in range(40):
            if len(deliveries) >= count:
                break
            connection.process_data_events(time_limit=0.05)
        self.assertEqual(len(deliveries), count)

    def wait_segments(self, connection, expected):
        for _ in range(80):
            actual = [row[0] for row in self.sql.execute(
                "SELECT first_seq FROM amqp.segments ORDER BY first_seq")]
            if actual == expected:
                return
            connection.sleep(0.05)
        self.assertEqual(actual, expected)

    def open_session(self, sock, frame_max=131072, credentials=b"\0guest\0guest"):
        wire.Transport().init(sock, credentials)
        self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\0"))
        sock.sendall(wire.AMQP + wire.frame(0x10, 3, b"\xa1\x01x\x40\x70" + frame_max.to_bytes(4, "big"))
                     + wire.frame(0x11, 4, b"\x40\x43\x52\x7f\x52\x7f"))
        self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.AMQP)
        self.assertEqual(wire.receive(sock)[10], 0x10)
        self.assertEqual(wire.receive(sock)[10], 0x11)

    def source(self, sock, handle, count=0, credit=1, settled=False, window=127, second=False, next_outgoing=0):
        fields = bytes([0xa1, 1, 65 + handle, 0x52, handle, 0x41])
        fields += b"\x50\x01" if settled else b"\x40"
        fields += b"\x50\x01" if second else b"\x40"
        source = b"\0\x53\x28\xc0\x0f\x01\xa1\x0c/queues/work"
        sock.sendall(wire.frame(0x12, 6, fields + source))
        reply = wire.receive(sock)
        self.assertEqual(reply[10], 0x12)
        self.assertEqual(reply[23:27], bytes([0x50, int(settled), 0x50, int(second)]))
        sock.sendall(wire.frame(0x13, 7, bytes([0x43, 0x52, window, 0x52, next_outgoing, 0x52, 127])
                               + bytes([0x52, handle, 0x52, count, 0x52, credit])))

    def management_pair(self, sock, credit=16, name=b"pair", handles=(0, 1), maximum=0):
        for receiver, handle in enumerate(handles):
            fields = bytes([0xa1, len(name)]) + name + bytes([0x52, handle, 0x41 if receiver else 0x42])
            fields += b"\x50\x01\x50\0"
            for code in [0x28, 0x29]:
                fields += bytes([0, 0x53, code]) + b"\xc0\x0e\x01\xa1\x0b/management"
            fields += b"@@C" + (b"\x80" + maximum.to_bytes(8, "big") if receiver and maximum else b"@")
            fields += b"@@\xc1\x0a\x02\xa3\x06paired\x41"
            sock.sendall(wire.frame(0x12, 14, fields))
            self.assertEqual(wire.receive(sock)[10], 0x12)
            if not receiver:
                self.assertEqual(wire.receive(sock)[10], 0x13)
        if credit:
            self.management_credit(sock, handles[1], credit)

    def management_credit(self, sock, handle, credit, outgoing=0):
        sock.sendall(wire.frame(0x13, 7, bytes([0x43, 0x52, 127, 0x52, outgoing, 0x52, 127])
                                + bytes([0x52, handle, 0x43, 0x52, credit])))

    def management_send(self, sock, seq, verb, path, body=None, handle=0, split=False):
        msg = Message(id=seq, address=path, subject=verb, reply_to="$me", body=body)
        data = msg.encode()
        fields = bytes([0x52, handle, 0x52, seq, 0xa0, 1, seq, 0x43, 0x41])
        if split:
            sock.sendall(wire.frame(0x14, 6, fields+b"\x41", payload=data[:12]))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            fields = bytes([0x52, handle, 0x40, 0x40, 0x40, 0x41])
            data = data[12:]
        sock.sendall(wire.frame(0x14, 5, fields, payload=data))

    def management_receive(self, sock, seq, status="200", handle=1, frame_max=3833):
        transfer = wire.receive(sock, frame_max)
        self.assertEqual(transfer[10], 0x14, transfer)
        self.assertEqual(int.from_bytes(transfer[15:19], "big"), handle)
        msg = Message()
        msg.decode(transfer[33:])
        self.assertEqual((msg.correlation_id, msg.subject), (seq, status))
        self.assertEqual(wire.receive(sock)[10], 0x13)
        return msg.body

    def test_management_exchange_routing(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, connect(port) as c:
            self.open_session(sock)
            self.management_pair(sock)
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            link = {"source": "a/b", "destination_exchange": "fan", "binding_key": "x;+ "}
            bind = {"source": "fan", "destination_queue": "work", "binding_key": ""}
            for i, (verb, path, body, code) in enumerate([
                ("PUT", "/exchanges/a%2Fb", {}, "204"),
                ("PUT", "/exchanges/a%2Fb", {"type": "topic"}, "409"),
                ("POST", "/bindings", link, "404"),
                ("PUT", "/exchanges/fan", {"type": "fanout", "internal": True}, "204"),
                ("POST", "/bindings", link, "204"),
                ("POST", "/bindings", bind, "204"),
                ("POST", "/bindings", bind, "204"),
            ]):
                self.management_send(sock, i, verb, path, body)
                self.assertIsNone(self.management_receive(sock, i, code))
            ch.basic_publish("a/b", "x;+ ", b"routed")
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"routed")
            self.management_send(sock, 7, "GET", "/bindings?src=a%2Fb&dste=fan&key=x%3B%2B%20")
            location = "/bindings/src=a%2Fb;dste=fan;key=x%3B%2B%20;args="
            self.assertEqual(self.management_receive(sock, 7), [dict(link, location=location, arguments={})])
            for seq, path in enumerate([location, "/bindings/src=fan;dstq=work;key=;args="], 8):
                self.management_send(sock, seq, "DELETE", path)
                self.management_receive(sock, seq, "204")
            ch.basic_publish("a/b", "x;+ ", b"unbound")
            self.assertIsNone(ch.basic_get("work")[0])
            self.management_send(sock, 10, "DELETE", "/exchanges/a%2Fb")
            self.management_receive(sock, 10, "204")
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.exchanges WHERE name='a/b'").fetchone(), (0,))

    def test_management_header_locations(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, connect(port) as c:
            self.open_session(sock)
            self.management_pair(sock)
            ch = c.channel()
            ch.queue_declare("work")
            ch.exchange_declare("match", "headers")
            query = "/bindings?dstq=work&key=&src=match"
            bind = {"source": "match", "destination_queue": "work", "binding_key": ""}
            for seq, color in enumerate(["red", "blue"]):
                args = {"x-match": "all", "color": color, "urgent": True}
                self.management_send(sock, seq, "POST", "/bindings", dict(bind, arguments=args))
                self.management_receive(sock, seq, "204")
            self.management_send(sock, 2, "DELETE", "/bindings/src=match;dstq=work;key=;args=")
            self.management_receive(sock, 2, "204")
            self.management_send(sock, 3, "GET", query)
            rows = self.management_receive(sock, 3)
            self.assertEqual([r["arguments"]["color"] for r in rows], ["red", "blue"])
            self.assertEqual(rows[1]["arguments"], args)
            for seq in [4, 5]:
                self.management_send(sock, seq, "DELETE", rows[0]["location"])
                self.management_receive(sock, seq, "204")
            self.management_send(sock, 6, "GET", query)
            self.assertEqual(self.management_receive(sock, 6), rows[1:])
            ch.queue_unbind("work", "match", "", arguments=args)
            self.management_send(sock, 7, "GET", query)
            self.assertEqual(self.management_receive(sock, 7), [])
            for i in range(17):
                ch.queue_bind("work", "match", "", arguments={"i": i})
            self.management_send(sock, 8, "GET", query)
            self.management_receive(sock, 8, "413")

    def test_management_topology_errors(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock)
            self.management_pair(sock)
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_exchange() RETURNS trigger LANGUAGE plpgsql
                AS $$ BEGIN RAISE EXCEPTION 'rollback exchange'; END $$;
                CREATE CONSTRAINT TRIGGER fail_put AFTER INSERT ON amqp.exchanges
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_exchange()
            """)
            for seq, (verb, path, body, status) in enumerate([
                ("PUT", "/exchanges/bad", {"type": "unknown"}, "400"),
                ("DELETE", "/exchanges/amq.direct", None, "403"),
                ("POST", "/bindings", {"source": "amq.direct", "destination_queue": "",
                                       "binding_key": ""}, "400"),
                ("GET", "/bindings?src=a&dstq=b&dste=c&key=", None, "400"),
                ("DELETE", "/bindings/src=a;dstq=b;key=;args=0", None, "400"),
                ("PUT", "/exchanges/rollback", {}, "409"),
            ]):
                self.management_send(sock, seq, verb, path, body)
                self.management_receive(sock, seq, status)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.exchanges WHERE name='rollback'").fetchone(), (0,))

    def test_management_queue_extensions_restart(self):
        args = {"x-queue-leader-locator": "balanced", "tenant": "sales", "active": True,
                "reference": b"\x00\xff", "x-max-priority": 3, "x-max-length": 4}
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock)
            self.management_pair(sock)
            self.management_send(sock, 0, "PUT", "/queues/info", {"arguments": args})
            created = self.management_receive(sock, 0)
            identity = self.sql.execute("SELECT broker_id FROM amqp.schema_version").fetchone()[0]
            self.assertEqual(created["leader"], "rabbit@amqp-sql-" + identity.hex.upper())
            self.assertEqual(list(created["replicas"]), [created["leader"]])
            self.assertEqual(created["arguments"], {**args, "x-queue-type": "classic"})
            self.management_send(sock, 1, "PUT", "/queues/info",
                                 {"arguments": {**args, "tenant": "other"}})
            self.management_receive(sock, 1, "409")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            self.open_session(sock)
            self.management_pair(sock)
            self.management_send(sock, 0, "GET", "/queues/info")
            self.assertEqual(self.management_receive(sock, 0), created)
            ch = c.channel()
            ch.queue_declare("info", durable=True, arguments=dict(reversed(list(args.items()))))
            ch.queue_delete("info")
            ch.queue_declare("info", durable=True)
            self.management_send(sock, 1, "GET", "/queues/info")
            self.assertEqual(self.management_receive(sock, 1)["arguments"], {"x-queue-type": "classic"})

    def test_management_queue_arrays_and_basic_equivalence(self):
        args = {"labels": ["alpha", "beta", "gamma"], "empty": [], "mixed": [True, None, b"raw"]}
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, connect(port) as c:
            self.open_session(sock)
            self.management_pair(sock)
            ch = c.channel()
            ch.queue_declare("array", durable=True, arguments=args)
            ch.queue_declare("array", durable=True, arguments={"other": "ignored"})
            ch.queue_declare("array", durable=True)
            self.management_send(sock, 0, "GET", "/queues/array")
            self.assertEqual(self.management_receive(sock, 0)["arguments"], {**args, "x-queue-type": "classic"})
            self.management_send(sock, 1, "PUT", "/queues/array", {"arguments": args})
            self.management_receive(sock, 1)
            self.management_send(sock, 2, "PUT", "/queues/array", {"arguments": {"labels": ["delta"]}})
            self.management_receive(sock, 2, "409")
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                c.channel().queue_declare("array", durable=True, arguments={"x-max-length": 2})
            self.assertEqual(error.exception.reply_code, 406)
            for i, bad in enumerate([{"nested": [[True]]}, {"bad": ["a" * 250]}, {"x-unknown": [1]}], 3):
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("array", durable=True, arguments=bad)
                self.assertEqual(error.exception.reply_code, 406)
                self.management_send(sock, i, "PUT", "/queues/array", {"arguments": bad})
                self.management_receive(sock, i, "400")
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock)
            self.management_pair(sock)
            self.management_send(sock, 0, "GET", "/queues/array")
            self.assertEqual(self.management_receive(sock, 0)["arguments"], {**args, "x-queue-type": "classic"})

    def test_management_queue_extension_limits(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, connect(port) as c:
            self.open_session(sock)
            self.management_pair(sock)
            for seq, args in enumerate([{"x-queue-leader-locator": "elsewhere"},
                                        {"x-queue-leader-locator": 1}, {"k": "a"*250},
                                        {str(i): i for i in range(17)}, {"": True}]):
                self.management_send(sock, seq, "PUT", "/queues/bad", {"arguments": args})
                self.management_receive(sock, seq, "400")
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("bad", arguments=args)
                self.assertEqual(error.exception.reply_code, 406)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))
            c.channel().queue_declare("edge", arguments={"k": "a"*249})
            self.management_send(sock, 5, "GET", "/queues/edge")
            self.assertEqual(self.management_receive(sock, 5)["arguments"]["k"], "a"*249)

    def test_management_queue_roundtrip(self):
        path = "/queues/work%2Fjobs"
        args = {"x-queue-type": "quorum", "x-max-length": 4}
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, connect(port) as c:
            self.open_session(sock)
            self.management_pair(sock, 0)
            self.management_send(sock, 0, "PUT", path, {"arguments": args}, split=True)
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.management_credit(sock, 1, 16, outgoing=2)
            info = self.management_receive(sock, 0)
            self.assertEqual((info["name"], info["arguments"]), ("work/jobs", args))
            ch = c.channel()
            ch.queue_declare("work/jobs", durable=True, arguments=args)
            ch.confirm_delivery()
            ch.basic_publish("", "work/jobs", b"one")
            self.management_send(sock, 1, "GET", path)
            info = self.management_receive(sock, 1)
            self.assertEqual(info["arguments"], args)
            self.assertEqual((info["message_count"], info["type"], info["durable"]), (1, "quorum", True))
            self.management_send(sock, 2, "PUT", path, {})
            self.management_receive(sock, 2, "409")
            self.management_send(sock, 3, "DELETE", path+"/messages")
            self.assertEqual(self.management_receive(sock, 3)["message_count"], 1)
            self.assertIsNone(ch.basic_get("work/jobs")[0])
            self.management_send(sock, 4, "DELETE", path)
            self.management_receive(sock, 4)
            self.management_send(sock, 5, "GET", path)
            self.management_receive(sock, 5, "404")

    def test_management_pair_isolation_and_commit_failure(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock)
            self.management_pair(sock, 0)
            self.management_pair(sock, 8, name=b"other", handles=(2, 3))
            self.management_send(sock, 0, "PUT", "/queues/first", {})
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchall(), [("first",)])
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_put() RETURNS trigger LANGUAGE plpgsql
                AS $$ BEGIN RAISE EXCEPTION 'rollback declaration'; END $$;
                CREATE CONSTRAINT TRIGGER fail_put AFTER INSERT ON amqp.queues
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_put()
            """)
            self.management_send(sock, 1, "PUT", "/queues/rollback", {}, handle=2)
            self.management_receive(sock, 1, "409", handle=3)
            self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchall(), [("first",)])
            self.management_credit(sock, 1, 8, outgoing=2)
            self.assertEqual(self.management_receive(sock, 0)["name"], "first")

    def test_management_inspect_classic(self):
        args = {"x-single-active-consumer": True, "x-max-priority": 7, "x-message-ttl": 200,
                "x-expires": 60000, "x-max-length": 20, "x-max-length-bytes": 512,
                "x-overflow": "reject-publish-dlx", "x-delivery-limit": -1,
                "x-dead-letter-exchange": "", "x-dead-letter-routing-key": "sink",
                "x-consumer-timeout": 1000}
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, connect(port) as c:
            c.channel().queue_declare("work", arguments=args)
            self.open_session(sock)
            self.management_pair(sock)
            self.management_send(sock, 0, "GET", "/queues/work")
            info = self.management_receive(sock, 0)
            self.assertFalse(info["durable"])
            self.assertEqual(info["arguments"], {**args, "x-queue-type": "classic"})
            self.management_send(sock, 1, "PUT", "/queues/work", {"durable": False, "arguments": args})
            self.assertEqual(self.management_receive(sock, 1)["arguments"], info["arguments"])

    def test_management_drain(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock, 512)
            self.management_pair(sock, 0)

            def drained(count):
                flow = wire.receive(sock, 512)
                self.assertEqual(flow[10], 0x13)
                self.assertEqual(flow[-17:], b"p\0\0\0\x01p" + count.to_bytes(4, "big") + b"p\0\0\0\0@A")

            # Even without a session window, return idle credit and satisfy echo.
            sock.sendall(wire.frame(0x13, 10, b"CCCR\x7fR\x01CR\x03@AA"))
            drained(3)
            name = "q" * 255
            self.management_send(sock, 0, "PUT", "/queues/" + name,
                                 {"arguments": {"x-dead-letter-exchange": "e" * 170}})
            self.assertEqual(wire.receive(sock)[10], 0x13)
            # One session slot permits only the first fragment. The drain
            # must follow the continuation even though credit was spent.
            sock.sendall(wire.frame(0x13, 9, b"CR\x01R\x01R\x7fR\x01R\x03R\x04@A"))
            first = wire.receive(sock, 512)
            self.assertEqual(first[10], 0x14)
            self.assertEqual(first[32], 0x41)
            sock.sendall(wire.frame(0x13, 4, b"R\x01R\x08R\x01R\x7f"))
            last = wire.receive(sock, 512)
            self.assertEqual(last[19:24], b"@@@@B")
            msg = Message()
            msg.decode(first[33:] + last[24:])
            self.assertEqual(msg.body["name"], name)
            drained(7)
            self.assertEqual(wire.receive(sock)[10], 0x13)
            # The next delivery gets a new credit grant and a contiguous ID.
            sock.sendall(wire.frame(0x13, 7, b"R\x02R\x08R\x01R\x7fR\x01R\x07R\x01"))
            self.management_send(sock, 1, "PUT", "/queues/next", {})
            self.assertEqual(self.management_receive(sock, 1, frame_max=512)["name"], "next")

    def test_management_shared_window(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock, 512)
            self.management_pair(sock, 1)
            self.management_pair(sock, 1, name=b"other", handles=(2, 3))
            name = "q" * 255
            sock.sendall(wire.frame(0x13, 4, b"CR\x01CR\x7f"))
            self.management_send(sock, 0, "PUT", "/queues/" + name,
                                 {"arguments": {"x-dead-letter-exchange": "e" * 170}})
            first = wire.receive(sock, 512)
            self.assertEqual(first[32], 0x41)
            self.management_send(sock, 1, "PUT", "/queues/other", {}, handle=2)
            self.assertEqual(wire.receive(sock)[10], 0x13)
            sock.sendall(wire.frame(0x13, 4, b"R\x01R\x08R\x02R\x7f"))
            last = wire.receive(sock, 512)
            self.assertEqual(last[19:24], b"@@@@B")
            msg = Message()
            msg.decode(first[33:] + last[24:])
            self.assertEqual(msg.body["name"], name)
            self.assertEqual(wire.receive(sock)[10], 0x13)
            info = self.management_receive(sock, 1, handle=3, frame_max=512)
            self.assertEqual(info["name"], "other")

    def test_management_detach_mid_reply(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock, 512)
            self.management_pair(sock, 1)
            sock.sendall(wire.frame(0x13, 4, b"CR\x01CR\x7f"))
            self.management_send(sock, 0, "PUT", "/queues/" + "q" * 255,
                                 {"arguments": {"x-dead-letter-exchange": "e" * 170}})
            self.assertEqual(wire.receive(sock, 512)[32], 0x41)
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            self.assertEqual(wire.receive(sock)[10], 0x16)
            self.assertIn(b"amqp:link:detach-forced", wire.receive(sock))
            sock.sendall(wire.frame(0x16, 2, b"R\x01A"))
            self.management_pair(sock, 0)
            self.management_credit(sock, 1, 1, outgoing=1)
            self.management_send(sock, 1, "PUT", "/queues/clean", {})
            self.assertEqual(self.management_receive(sock, 1, frame_max=512)["name"], "clean")

    def test_management_fragmented_reply(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock, 512)
            self.management_pair(sock, 0)
            name = "a" * 255
            args = {"x-dead-letter-exchange": "b" * 180}
            sock.sendall(wire.frame(0x13, 7, b"CR\x01CR\x7fR\x01CR\x01"))
            self.management_send(sock, 0, "PUT", "/queues/" + name, {"arguments": args}, split=True)
            first = wire.receive(sock, 512)
            self.assertEqual(len(first), 512)
            self.assertEqual(first[10], 0x14)
            self.assertEqual(first[31:33], b"AA")
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (1,))
            # Reopen only the session window. The delivery spent its sole link credit.
            sock.sendall(wire.frame(0x13, 4, b"R\x01R\x01R\x02R\x7f"))
            last = wire.receive(sock, 512)
            self.assertEqual(last[10], 0x14)
            self.assertEqual(last[14:24], b"p\0\0\0\x01@@@@B")
            msg = Message()
            msg.decode(first[33:] + last[24:])
            self.assertEqual((msg.correlation_id, msg.subject), (0, "200"))
            self.assertEqual(msg.body["name"], name)
            self.assertEqual(msg.body["arguments"]["x-dead-letter-exchange"], "b" * 180)
            self.assertEqual(wire.receive(sock)[10], 0x13)
            # A second response can use a larger session window in one write.
            sock.sendall(wire.frame(0x13, 7, b"R\x02R\x08R\x02R\x7fR\x01R\x01R\x01"))
            self.management_send(sock, 1, "GET", "/queues/" + name)
            first, last = wire.receive(sock, 512), wire.receive(sock, 512)
            self.assertEqual(first[19:24], b"p\0\0\0\x01")
            self.assertEqual(last[19:24], b"@@@@B")
            msg.decode(first[33:] + last[24:])
            self.assertEqual((msg.correlation_id, msg.subject, msg.body["name"]), (1, "200", name))
            self.assertEqual(wire.receive(sock)[10], 0x13)

    def test_management_frame_budget_and_invalid_requests(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock, 512)
            self.management_pair(sock, maximum=479)
            self.management_send(sock, 0, "PUT", "/queues/"+"a"*255,
                                 {"arguments": {"x-dead-letter-exchange": "b"*180}}, split=True)
            self.management_receive(sock, 0, "413")
            self.management_send(sock, 1, "PUT", "/queues/bad%00name", {})
            self.management_receive(sock, 1, "400")
            self.management_send(sock, 2, "PUT", "/queues/bad", {"arguments": {"x-unknown": 2}})
            self.management_receive(sock, 2, "400")
            self.management_send(sock, 3, "PUT", "/queues/bad", {"durable": False,
                                 "arguments": {"x-queue-type": "quorum"}})
            self.management_receive(sock, 3, "400")
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))
            self.management_send(sock, 4, "PUT", "/queues/ok", {})
            self.assertEqual(self.management_receive(sock, 4)["name"], "ok")

    def test_management_detach_pending_and_reuse(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock)
            self.management_pair(sock, 0)
            self.management_send(sock, 0, "PUT", "/queues/work", {})
            self.assertEqual(wire.receive(sock)[10], 0x13)
            sock.sendall(wire.frame(0x16, 2, b"\x52\x01\x41"))
            self.assertEqual(wire.receive(sock)[10], 0x16)
            self.assertIn(b"amqp:link:detach-forced", wire.receive(sock))
            sock.sendall(wire.frame(0x16, 2, b"\x43\x41"))
            self.management_pair(sock, 0)
            self.management_credit(sock, 1, 2, outgoing=1)
            self.management_send(sock, 1, "GET", "/queues/work")
            self.assertEqual(self.management_receive(sock, 1)["name"], "work")

    def test_direct_presettled_pipeline(self):
        with broker(binary, "--test-mode", "--allow-direct-amqp10", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            with wire.connect(port) as sock:
                target = b"\0S\x29\xc0\x0f\x01\xa1\x0c/queues/work"
                attach = wire.frame(0x12, 10, b"\xa1\x01SCB@@@" + target + b"@@C")
                start = wire.AMQP + wire.frame(0x10, 1, b"\xa1\x01x") + wire.frame(0x11, 4, b"@CR\x7fR\x7f")
                transfers = [wire.frame(0x14, 5, bytes([0x43, 0x52, i, 0xa0, 1, i, 0x43, 0x41]),
                                        payload=b"\0Su\xa0\x01" + bytes([i])) for i in range(9)]
                sock.sendall(start + attach + b"".join(transfers[:8]))
                self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.AMQP)
                for code in (0x10, 0x11, 0x12, 0x13, 0x13, 0x13):
                    self.assertEqual(wire.receive(sock)[10], code)
                sock.sendall(transfers[8] + wire.frame(0x18, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x18)
            for i in range(9):
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], bytes([i]))

    def test_anonymous_accounts_rejected(self):
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port, wire.connect(port) as sock:
            with wire.connect(port) as direct:
                direct.sendall(wire.AMQP)
                self.assertEqual(direct.recv(8, socket.MSG_WAITALL), wire.SASL)
                self.assertEqual(direct.recv(1), b"")
            sock.sendall(wire.SASL)
            self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.SASL)
            self.assertEqual(wire.receive(sock), wire.frame(0x40, 1, wire.PLAIN))
            sock.sendall(wire.frame(0x41, 2, b"\xa3\x09ANONYMOUS\xa0\x05guest"))
            self.assertEqual(wire.receive(sock), wire.frame(0x44, 1, b"\x50\x01"))

    def test_management_permissions(self):
        self.account("set-password", "alice", b"secret")
        self.permissions("^allowed$", "^$", "^$")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port, wire.connect(port) as sock:
            self.open_session(sock, credentials=b"\0alice\0secret")
            self.management_pair(sock)
            for seq, (verb, path, body, status) in enumerate([
                    ("PUT", "denied", {}, "403"),
                    ("PUT", "allowed", {"arguments": {"x-dead-letter-exchange": "secret"}}, "403"),
                    ("PUT", "allowed", {}, "200"),
                    ("DELETE", "allowed/messages", None, "403"),
                    ("DELETE", "allowed", None, "200")]):
                self.management_send(sock, seq, verb, "/queues/"+path, body)
                self.management_receive(sock, seq, status)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

            for seq, (verb, path, body) in enumerate([
                    ("PUT", "/exchanges/denied", {}),
                    ("PUT", "/exchanges/allowed", {"arguments": {"alternate-exchange": "secret"}}),
                    ("POST", "/bindings", {"source": "allowed", "destination_queue": "q", "binding_key": ""}),
                    ("GET", "/bindings?src=allowed&dstq=q&key=", None),
                    ("DELETE", "/bindings/src=allowed;dstq=q;key=;args=", None)], 5):
                self.management_send(sock, seq, verb, path, body)
                self.management_receive(sock, seq, "403")

    def test_single_active_handoff(self):
        with broker(binary, "--test-mode", "--postgres") as a, broker(
                binary, "--test-mode", "--postgres") as b:
            with connect(a) as c, connect(b) as other:
                first, second = c.channel(), other.channel()
                first.queue_declare("work", arguments={"x-single-active-consumer": True})
                first.basic_qos(prefetch_count=1)
                first.confirm_delivery()
                seen = []
                def record(_, method, properties, body):
                    seen.append((method.consumer_tag, body, method.delivery_tag))
                first.basic_consume("work", record, consumer_tag="active")
                second.basic_consume("work", record, consumer_tag="standby", auto_ack=True,
                                     arguments={"x-priority": 100})
                for n in range(3):
                    first.basic_publish("", "work", bytes([n]))
                self.wait_deliveries(c, seen, 1)
                self.assertEqual(seen[0][:2], ("active", bytes([0])))
                other.process_data_events(time_limit=0.25)
                state = second.queue_declare("work", passive=True).method
                self.assertEqual((state.consumer_count, state.message_count), (2, 2))
                first.basic_ack(seen[0][2])
                self.wait_deliveries(c, seen, 2)
                self.assertEqual(seen[1][:2], ("active", bytes([1])))
                first.basic_ack(seen[1][2])
                first.basic_cancel("active")
                self.wait_deliveries(other, seen, 3)
                self.assertEqual(seen[2][:2], ("standby", bytes([2])))

    def test_single_active_proton_credit(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-single-active-consumer": True})
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                # Disable automatic credit replenishment so each receive grants exactly one.
                receiver = client.create_receiver("/queues/work", credit=0)
                receiver.link.flow(1)
                seen = []
                ch.basic_consume("work", lambda _, m, p, body: seen.append(body), auto_ack=True)
                ch.basic_publish("", "work", b"first")
                msg = receiver.receive()
                self.assertEqual(bytes(msg.body), b"first")
                ch.basic_publish("", "work", b"second")
                c.process_data_events(time_limit=0.35)
                self.assertEqual(seen, [])
                self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 1)
                receiver.accept()
                receiver.close()
                self.wait_deliveries(c, seen, 1)
                self.assertEqual(seen, [b"second"])
            finally:
                client.close()

    def activity_flow(self, sock, active, credit):
        response = wire.receive(sock)
        self.assertEqual(response[10], 0x13)
        self.assertEqual(response[13], 11)
        self.assertTrue(response.endswith(b"\x70" + credit.to_bytes(4, "big")
                        + b"@B@\xc1\x13\x02\xa3\x0frabbitmq:active" + (b"A" if active else b"B")), response)

    def test_quorum_activity_handoff(self):
        with broker(binary, "--test-mode", "--postgres") as a, broker(
                binary, "--test-mode", "--postgres") as b, connect(a) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={
                "x-queue-type": "quorum", "x-single-active-consumer": True})
            ch.confirm_delivery()
            with wire.connect(a) as first, wire.connect(b) as second:
                self.open_session(first)
                self.source(first, 0)
                self.activity_flow(first, True, 1)
                self.open_session(second)
                self.source(second, 0, credit=2)
                self.activity_flow(second, False, 2)
                # Withdraw credit. A standby still needs promotion notifications.
                second.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCC"))
                c.sleep(.25)
                first.sendall(wire.frame(0x16, 2, b"CA"))
                self.assertEqual(wire.receive(first)[10], 0x16)
                self.activity_flow(second, True, 0)
                ch.basic_publish("", "work", b"promoted")
                second.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                delivery = wire.receive(second)
                self.assertEqual(delivery[10], 0x14)
                self.assertTrue(delivery.endswith(b"promoted"))

    def test_quorum_activity_lease_expiry(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={
                "x-queue-type": "quorum", "x-single-active-consumer": True})
            ch.basic_consume("work", lambda *_: self.fail("unexpected Basic delivery"), auto_ack=True)
            self.open_session(sock)
            self.source(sock, 0)
            self.activity_flow(sock, False, 1)
            expire = """UPDATE amqp.subscriptions SET expires='-infinity'
                        WHERE last_turn=(SELECT min(last_turn) FROM amqp.subscriptions)"""
            with self.sql.transaction(force_rollback=True):
                self.assertEqual(self.sql.execute(expire).rowcount, 1)
                c.sleep(.25)
            # Echo orders the previous probes before the committed expiry.
            sock.sendall(wire.frame(0x13, 10, b"CR\x7fCR\x7fCCR\x01@@A"))
            echo = wire.receive(sock)
            self.assertEqual((echo[10], echo[13]), (0x13, 9))
            self.assertEqual(self.sql.execute(expire).rowcount, 1)
            self.activity_flow(sock, True, 1)

    def test_quorum_activity_before_transfer(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "quorum"})
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"queued")
            self.open_session(sock)
            self.source(sock, 0, credit=0)
            c.sleep(.25)
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x02"))
            self.activity_flow(sock, True, 2)
            self.assertTrue(wire.receive(sock).endswith(b"queued"))
            ch.basic_publish("", "work", b"another")
            self.assertTrue(wire.receive(sock).endswith(b"another"))

    def test_single_active_declaration(self):
        args = {"x-single-active-consumer": True}
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments=args)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                c.channel().basic_consume("work", lambda *args: None, exclusive=True)
            self.assertEqual(error.exception.reply_code, 403)
            for value in (None, False, 1, "true"):
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("work", durable=True, arguments=(
                        {} if value is None else {"x-single-active-consumer": value}))
                self.assertEqual(error.exception.reply_code, 406)
            ch.queue_declare("ordinary", arguments={"x-single-active-consumer": False})
            ch.queue_declare("ordinary")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            c.channel().queue_declare("work", durable=True, arguments=args)

    def test_quorum_declare_recovery_and_limits(self):
        quorum = {"x-queue-type": "quorum"}
        classic = {"x-queue-type": "classic"}
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments=quorum)
            ch.queue_declare("work", durable=True, arguments=dict(quorum, **{"x-max-priority": 2}))
            ch.queue_declare("classic", durable=True, arguments=classic)
            ch.queue_declare("classic", durable=True)
            ch.queue_declare("work", passive=True)
            for name, args, flags in [
                    ("work", classic, {}), ("work", {}, {}), ("classic", quorum, {}),
                    ("", quorum, {}), ("bad", quorum, {"auto_delete": True}),
                    ("bad", quorum, {"exclusive": True}), ("bad", quorum, {"durable": False}),
                    ("bad", {"x-queue-type": "other"}, {}), ("bad", {"x-queue-type": 3}, {}),
                    ("bad", {"x-queue-type": "quorum", "x-overflow": "reject-publish-dlx",
                             "x-dead-letter-exchange": ""}, {})]:
                with self.subTest(name=name, args=args, flags=flags), \
                        self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare(name, arguments=args, **{"durable": True, **flags})
                self.assertEqual(error.exception.reply_code, 406)
            limited = c.channel()
            limited.basic_qos(prefetch_count=1, global_qos=True)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                limited.basic_consume("work", lambda *_: None)
            self.assertEqual(error.exception.reply_code, 406)
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"persistent")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            self.assertEqual(ch.queue_declare("work", durable=True, arguments=quorum).method.message_count, 1)
            for failures in range(21):
                method, props, body = ch.basic_get("work")
                self.assertEqual(body, b"persistent")
                self.assertEqual(props.headers["x-delivery-count"], failures)
                ch.basic_reject(method.delivery_tag, requeue=True)
            self.assertIsNone(ch.basic_get("work")[0])
            ch.queue_delete("work")
            ch.queue_declare("work", arguments=classic)

    def test_quorum_delivery_limit_overrides(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("sink")
            ch.confirm_delivery()
            for queue, limit in [("unlimited", -1), ("once", 0)]:
                ch.queue_declare(queue, durable=True, arguments={
                    "x-queue-type": "quorum", "x-delivery-limit": limit,
                    "x-dead-letter-exchange": "", "x-dead-letter-routing-key": "sink"})
                ch.basic_publish("", queue, queue.encode())
                for failures in range(22 if limit == -1 else 1):
                    method, props, body = ch.basic_get(queue)
                    self.assertEqual((props.headers["x-delivery-count"], body), (failures, queue.encode()))
                    ch.basic_reject(method.delivery_tag, requeue=True)
            self.assertEqual(ch.basic_get("unlimited", auto_ack=True)[2], b"unlimited")
            self.assertIsNone(ch.basic_get("once")[0])
            method, props, body = self.dead_get(c, ch, "sink")
            self.assertEqual((props.headers["x-first-death-reason"], body), ("delivery_limit", b"once"))
            ch.basic_ack(method.delivery_tag)

    def test_quorum_strict_priority_and_returns(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("both", "fanout")
            for name in ("classic", "quorum"):
                ch.queue_declare(name, durable=True, arguments={"x-queue-type": name})
                ch.queue_bind(name, "both")
            ch.confirm_delivery()
            for rank in [0, None, 3, 31, 255]:
                ch.basic_publish("both", "", str(rank).encode(), pika.BasicProperties(priority=rank))
            self.assertEqual([ch.basic_get("classic", auto_ack=True)[2] for _ in range(5)],
                             [b"0", b"None", b"3", b"31", b"255"])
            first = ch.basic_get("quorum")
            second = ch.basic_get("quorum")
            self.assertEqual((first[2], second[2], second[1].priority), (b"31", b"255", 255))
            ch.basic_publish("", "quorum", b"late", pika.BasicProperties(priority=12))
            ch.basic_nack(second[0].delivery_tag, requeue=True)
            ch.basic_nack(first[0].delivery_tag, requeue=True)
            self.assertEqual([ch.basic_get("quorum", auto_ack=True)[2] for _ in range(6)],
                             [b"255", b"31", b"late", b"None", b"3", b"0"])

    def test_quorum_cross_protocol_and_expiry(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "quorum",
                                                              "x-delivery-limit": -1})
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"low", pika.BasicProperties(priority=1, expiration="60"))
            ch.basic_publish("", "work", b"mid", pika.BasicProperties(priority=5))
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                sender.send(Message(body=b"top", priority=29))
                c.sleep(.12)
                self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 2)
                method, props, body = ch.basic_get("work")
                self.assertEqual((body, props.priority), (b"top", 29))
                ch.basic_reject(method.delivery_tag, requeue=True)
                receiver = client.create_receiver("/queues/work", credit=1)
                msg = receiver.receive(timeout=4)
                self.assertEqual((bytes(msg.body), msg.delivery_count), (b"top", 1))
                receiver.accept()
            finally:
                client.close()
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"mid")

    def test_retry_limit_headers_and_restart(self):
        args = {"x-delivery-limit": 1, "x-max-priority": 4}
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments=args)
            ch.confirm_delivery()
            props = pika.BasicProperties(content_type="text/plain", content_encoding="utf-8",
                priority=3, expiration="600000", correlation_id="job",
                headers={"x-delivery-count": 98, "x-acquired-count": "bad", "original": {"k": 3}})
            ch.basic_publish("", "work", b"poison", props)
            for prior in range(3):
                method, props, body = ch.basic_get("work")
                self.assertEqual((method.redelivered, body), (prior>0, b"poison"))
                self.assertEqual(props.headers, {"x-delivery-count": 0, "x-acquired-count": prior,
                                                "original": {"k": 3}})
                self.assertEqual((props.priority,props.correlation_id,props.expiration), (3,"job","600000"))
                if prior<2:
                    ch.basic_nack(method.delivery_tag, requeue=True)
                else:
                    ch.basic_reject(method.delivery_tag, requeue=True)
            self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 1)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments=args)
            method, props, body = ch.basic_get("work")
            self.assertEqual((body,props.headers["x-delivery-count"],props.headers["x-acquired-count"]),
                             (b"poison",1,3))
            ch.basic_reject(method.delivery_tag, requeue=True)
            self.assertIsNone(ch.basic_get("work",auto_ack=True)[0])
            self.assertEqual(self.sql.execute("SELECT ready,leased,live_bytes FROM amqp.dispatch").fetchone(),
                             (0,0,0))

    def test_retry_limit_declaration_and_close(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            args = {"x-delivery-limit": 0}
            ch.queue_declare("work", arguments=args)
            ch.queue_declare("unlimited", arguments={"x-delivery-limit": -1})
            for bad in (True, "1", -2, 2147483648, None):
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("bad", arguments={"x-delivery-limit": bad})
                self.assertEqual(error.exception.reply_code, 406)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                c.channel().queue_declare("work")
            self.assertEqual(error.exception.reply_code, 406)
            ch.basic_publish("", "work", b"discard")
            ch.basic_publish("", "unlimited", b"again")
            for name in ("work","unlimited"):
                self.assertIsNotNone(ch.basic_get(name)[0])
            ch.close()
            ch = c.channel()
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            method, props, body = ch.basic_get("unlimited", auto_ack=True)
            self.assertEqual((method.redelivered, body, props.headers["x-delivery-count"]), (True,b"again",1))

    def test_retry_limit_proton_release(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-delivery-limit": 1})
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"retry")
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver("/queues/work", credit=1)
                for prior in range(4):
                    msg = receiver.receive()
                    self.assertEqual((msg.delivery_count, bytes(msg.body)), (prior,b"retry"))
                    if prior<3:
                        receiver.release(delivered=False)
                receiver.close()
            finally:
                client.close()
            method, props, body = ch.basic_get("work")
            self.assertEqual((props.headers,body), ({"x-delivery-count": 1, "x-acquired-count": 4},b"retry"))
            ch.basic_reject(method.delivery_tag,requeue=True)
            self.assertIsNone(ch.basic_get("work",auto_ack=True)[0])

    @staticmethod
    def modified_annotations(failed=False, exclude=False):
        fields = b"\xa3\x07x-route\xa1\x04west\xa3\x06x-note\xa0\x03a\0b"
        updates = bytes([0xc1, 1+len(fields), 4]) + fields
        return b"\0S\x27\xc0" + bytes([3+len(updates), 3, 0x42-failed, 0x42-exclude]) + updates

    def test_modified_annotation_restart(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, second=True)
            ch.basic_publish("", "work", b"body", pika.BasicProperties(
                delivery_mode=2, headers={"x-route": "east", "traceparent": "trace"}))
            self.assertTrue(wire.receive(sock).endswith(b"body"))
            sock.sendall(wire.frame(0x15, 5, b"AC@B" + self.modified_annotations()))
            self.assertEqual(wire.receive(sock)[10], 0x15)
        with broker(binary, "--test-mode", "--postgres") as port:
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver("/queues/work", credit=1)
                msg = receiver.receive(timeout=5)
                self.assertEqual((bytes(msg.body), msg.delivery_count), (b"body", 1))
                self.assertEqual(msg.annotations[symbol("x-route")], "west")
                self.assertEqual(bytes(msg.annotations[symbol("x-note")]), b"a\0b")
                self.assertEqual(msg.properties["traceparent"], "trace")
                receiver.accept()
            finally:
                client.close()

    def test_modified_annotation_overflow(self):
        self.check_annotation_overflow(False)

    def test_modified_annotation_wire_limit(self):
        self.check_annotation_overflow(True)

    def check_annotation_overflow(self, oversized_patch):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, second=True)
            headers = {"pad": "a"*(1 if oversized_patch else 4040)}
            ch.basic_publish("", "work", b"original", pika.BasicProperties(headers=headers))
            self.assertTrue(wire.receive(sock, 8192).endswith(b"original"))
            if oversized_patch:
                def wide(code, count, data):
                    return bytes([code]) + (4+len(data)).to_bytes(4, "big") + count.to_bytes(4, "big") + data
                entry = b"\xa3\x03x-k\xb0\0\0\x10\0" + bytes(4096)
                outcome = b"\0S\x27" + wide(0xd0, 3, b"@@" + wide(0xd1, 2, entry))
                body = b"\0S\x15" + wide(0xd0, 5, b"AC@B" + outcome)
                sock.sendall((8+len(body)).to_bytes(4, "big") + b"\x02\0\0\0" + body)
            else:
                sock.sendall(wire.frame(0x15, 5, b"AC@B" + self.modified_annotations()))
            detach = wire.receive(sock)
            self.assertEqual(detach[10], 0x16)
            self.assertIn(b"amqp:resource-limit-exceeded", detach)
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            _, props, body = ch.basic_get("work", auto_ack=True)
            self.assertEqual((body, props.headers), (b"original", headers))

    def test_modified_annotation_range(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.exchange_declare("events", "fanout")
            for queue in ["work", "other"]:
                ch.queue_declare(queue)
                ch.queue_bind(queue, "events")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=2, second=True)
            props = pika.BasicProperties(content_type="text/plain", content_encoding="utf-8",
                                         headers={"x-route": "east", "app": 42, "x-keep": True},
                                         message_id="id", correlation_id="correlation")
            for body in [b"one", b"two"]:
                ch.basic_publish("events", "", body, props)
                self.assertTrue(wire.receive(sock).endswith(body))
            sock.sendall(wire.frame(0x15, 5, b"ACR\x01B" + self.modified_annotations(exclude=True)))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            for queue in ["work", "other"]:
                for expected in [b"one", b"two"]:
                    method, headers, body = ch.basic_get(queue, auto_ack=True)
                    self.assertEqual((method.redelivered, body), (queue == "work", expected))
                    self.assertEqual((headers.content_type, headers.content_encoding, headers.message_id,
                                      headers.correlation_id), ("text/plain", "utf-8", "id", "correlation"))
                    wanted = dict(props.headers)
                    if queue == "work":
                        wanted.update({"x-route": "west", "x-note": b"a\0b"})
                    self.assertEqual(headers.headers, wanted)
            self.assertEqual(self.sql.execute("SELECT sum(live_bytes) FROM amqp.dispatch").fetchone(), (0,))

    def test_modified_annotations_dead_letter(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("sink")
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "",
                                                "x-dead-letter-routing-key": "sink",
                                                "x-delivery-limit": 0})
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, second=True)
            ch.basic_publish("", "work", b"failed")
            self.assertTrue(wire.receive(sock).endswith(b"failed"))
            sock.sendall(wire.frame(0x15, 5, b"AC@B" + self.modified_annotations(failed=True)))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            method, props, body = self.dead_get(c, ch, "sink")
            self.assertEqual(body, b"failed")
            self.assertEqual(props.headers["x-first-death-reason"], "delivery_limit")
            self.assertEqual(props.headers["x-route"], "west")
            self.assertEqual(props.headers["x-note"], b"a\0b")
            ch.basic_ack(method.delivery_tag)

    def test_modified_undeliverable_here(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "quorum"})
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=2, second=True)
            self.activity_flow(sock, True, 2)
            ch.basic_publish("", "work", b"first")
            self.assertTrue(wire.receive(sock).endswith(b"first"))
            sock.sendall(wire.frame(0x15, 5, b"AC@B\0S\x27\xc0\x03\x02BA"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.link_exclusions").fetchone(), (1,))
            ch.basic_publish("", "work", b"next")
            self.assertTrue(wire.receive(sock).endswith(b"next"))
            self.source(sock, 1, second=True)
            self.activity_flow(sock, True, 1)
            self.assertTrue(wire.receive(sock).endswith(b"first"))
            sock.sendall(wire.frame(0x15, 5, b"AR\x01R\x02B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.link_exclusions").fetchone(), (0,))

    def test_transactional_undeliverable_here(self):
        self.check_transactional_exclusion(False)

    def test_abort_undeliverable_here(self):
        self.check_transactional_exclusion(True)

    def check_transactional_exclusion(self, abort):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            txn = self.coordinator(sock)
            ch.basic_publish("", "work", b"first")
            self.assertTrue(wire.receive(sock).endswith(b"first"))
            outcome = self.modified_annotations(failed=True, exclude=True)
            state = b"\0S4\xc0" + bytes([11+len(outcome), 2, 0xa0, 8]) + txn + outcome
            sock.sendall(wire.frame(0x15, 5, b"AC@A" + state))
            discharge = b"\0Sw\0S2\xc0\x0c\x02\xa0\x08" + txn + (b"A" if abort else b"B")
            sock.sendall(wire.frame(0x14, 4, b"\x52\x02\x52\x01\xa0\x01b\x43", payload=discharge))
            self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.link_exclusions").fetchone(),
                             (int(not abort),))
            # The same subscription resumes on a different wire handle.
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, [])
            ch.basic_publish("", "work", b"next")
            sock.sendall(wire.frame(0x13, 7, b"R\x01R\x7fR\x02R\x7fR\x01R\x01R\x01"))
            transfer = wire.receive(sock)
            self.assertTrue(transfer.endswith(b"first" if abort else b"next"), transfer)
            self.assertNotIn(b"x-route", transfer)
            method, props, body = ch.basic_get("work", auto_ack=True)
            self.assertEqual((method.redelivered, body), (not abort, b"next" if abort else b"first"))
            if not abort:
                self.assertEqual(props.headers["x-route"], "west")
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.link_exclusions").fetchone(), (0,))

    def test_source_default_outcome(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-delivery-limit": 1})
            ch.confirm_delivery()
            self.open_session(sock)
            # Request Accepted as the default. The sender supplies the actual
            # default, which must also be used after a progress report.
            source = b"\xa1\x0c/queues/work@@@@@@@\0S$E"
            fields = b"\xa1\x01RCA@@" + b"\0S\x28\xc0" + bytes([len(source)+1, 9]) + source
            sock.sendall(wire.frame(0x12, 6, fields))
            reply = wire.receive(sock)
            self.assertEqual(reply[10], 0x12)
            self.assertIn(b"\xa1\x0c/queues/work@@@@@@@\0S\x27\xc0\x02\x01A", reply)
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x03"))
            ch.basic_publish("", "work", b"retry")
            ch.basic_publish("", "work", b"next")
            deliveries = [wire.receive(sock) for _ in range(2)]
            self.assertTrue(deliveries[0].endswith(b"retry"))
            self.assertTrue(deliveries[1].endswith(b"next"))
            sock.sendall(wire.frame(0x15, 2, b"AC") +
                         wire.frame(0x15, 5, b"AC@B\0S#\xc0\x03\x02CD") +
                         wire.frame(0x15, 4, b"AC@A"))
            retry = wire.receive(sock)
            self.assertEqual(retry[10], 0x14)
            self.assertTrue(retry.endswith(b"retry"))
            # Settle the retry with null state and repeat the stale range.
            # An echoed disposition on the second claim is the commit barrier.
            sock.sendall(wire.frame(0x15, 6, b"AR\x02@A@A") * 2 +
                         wire.frame(0x15, 5, b"AR\x01@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased,live_bytes FROM amqp.dispatch").fetchone(),
                             (0, 0, 0))

    def test_retry_limit_modified(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-delivery-limit": 1})
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=3, second=True)
            ch.basic_publish("", "work", b"retry")
            for tag, failed in enumerate([False, True, True]):
                transfer = wire.receive(sock)
                self.assertEqual(transfer[10], 0x14)
                self.assertTrue(transfer.endswith(b"retry"))
                modified = b"\0\x53\x27\xc0\x02\x01" + (b"\x41" if failed else b"\x42")
                sock.sendall(wire.frame(0x15, 5, bytes([0x41,0x52,tag,0x40,0x42]) + modified))
                self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased,live_bytes FROM amqp.dispatch").fetchone(),
                             (0,0,0))

    def test_retry_limit_push(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-delivery-limit": 2})
            ch.basic_qos(prefetch_count=1)
            seen = []
            def reject(channel, method, props, body):
                seen.append((body,props.headers["x-delivery-count"]))
                if body == b"bad":
                    channel.basic_reject(method.delivery_tag, requeue=True)
                else:
                    channel.basic_ack(method.delivery_tag)
            ch.basic_publish("", "work", b"bad")
            ch.basic_publish("", "work", b"next")
            ch.basic_consume("work",reject)
            self.wait_deliveries(c,seen,4)
            self.assertEqual(seen, [(b"bad",0),(b"bad",1),(b"bad",2),(b"next",0)])

    def test_ranked_fanout_restart(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("events", exchange_type="fanout", durable=True)
            for name, options in [("fifo", {}), ("low", {"x-max-priority": 2}),
                                  ("full", {"x-max-priority": 255})]:
                ch.queue_declare(name, arguments=options, durable=True)
                ch.queue_bind(name, "events", "")
            ch.confirm_delivery()
            for i, level in enumerate([None, 2, 1, 200, 3, 0, 255]):
                ch.basic_publish("events", "key", bytes([i]), mandatory=True,
                                 properties=pika.BasicProperties(priority=level, delivery_mode=2,
                                   headers={"k": True}, content_type="application/octet-stream",
                                   expiration="600000"))
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            for queue, order in [("fifo", range(7)), ("low", [1,3,4,6,2,0,5]),
                                 ("full", [6,3,4,1,2,0,5])]:
                for left, index in enumerate(order):
                    method, props, body = ch.basic_get(queue, auto_ack=True)
                    self.assertEqual(body, bytes([index]))
                    self.assertEqual(method.message_count, 6-left)
                    self.assertEqual(props.priority, [None, 2, 1, 200, 3, 0, 255][index])
                    self.assertEqual(props.expiration, "600000")
                self.assertIsNone(ch.basic_get(queue, auto_ack=True)[0])

    def test_ranked_declare_purge_and_return(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            args = {"x-single-active-consumer": True, "x-max-priority": 10, "x-expires": 60000,
                    "x-message-ttl": 60000, "x-max-length": 20, "x-max-length-bytes": 500,
                    "x-overflow": "reject-publish"}
            ch.queue_declare("work", arguments=args)
            ch.queue_declare("work", arguments=dict(reversed(list(args.items()))))
            for bad in (0, 256, -1, True, "high", None):
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("bad", arguments={"x-max-priority": bad})
                self.assertEqual(error.exception.reply_code, 406)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                c.channel().queue_declare("work", arguments={**args, "x-max-priority": 9})
            self.assertEqual(error.exception.reply_code, 406)
            ch.confirm_delivery()
            for level in (1, 5, 6):
                ch.basic_publish("", "work", bytes([level]), properties=pika.BasicProperties(priority=level))
            method, _, body = ch.basic_get("work")
            self.assertEqual(body, bytes([6]))
            self.assertEqual(ch.queue_purge("work").method.message_count, 2)
            ch.basic_nack(method.delivery_tag, requeue=True)
            ch.basic_publish("", "work", b"new", properties=pika.BasicProperties(priority=7))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"new")
            method, _, body = ch.basic_get("work", auto_ack=True)
            self.assertTrue(method.redelivered)
            self.assertEqual(body, bytes([6]))
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_ranked_proton_and_push(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-max-priority": 9})
            ch.queue_bind("work", "amq.direct", "job")
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"low", properties=pika.BasicProperties(priority=2))
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                sender.send(Message(body=b"high", priority=8))
                named = client.create_sender("/exchanges/amq.direct/job")
                named.send(Message(body=b"middle", priority=5))
                receiver = client.create_receiver("/queues/work", credit=1)
                msg = receiver.receive()
                self.assertEqual((msg.priority, bytes(msg.body)), (8, b"high"))
                receiver.accept()
                receiver.close()
            finally:
                client.close()
            ch.basic_publish("", "work", b"late", properties=pika.BasicProperties(priority=9))
            seen = []
            ch.basic_consume("work", lambda _, m, p, body: seen.append((p.priority, body)), auto_ack=True)
            self.wait_deliveries(c, seen, 3)
            self.assertEqual(seen, [(5, b"middle"), (2, b"low"), (9, b"late")])

    def test_priority_proton_credit(self):
        class Priority(LinkOption):
            def __init__(self, value):
                self.value = value

            def apply(self, link):
                link.properties = {symbol("rabbitmq:priority"): self.value}

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            seen = []
            ch.basic_consume("work", lambda _, m, p, body: seen.append(body), auto_ack=True)
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                with self.assertRaises(LinkDetached):
                    client.create_receiver("/queues/work", name="invalid", options=Priority("high"))
                # Disable automatic credit replenishment so each receive grants exactly one.
                receiver = client.create_receiver("/queues/work", name="fast", credit=0,
                                                  options=Priority(int32(1000)))
                receiver.link.flow(1)
                self.assertEqual(self.sql.execute(
                    "SELECT priority FROM amqp.subscriptions ORDER BY priority").fetchall(), [(0,), (1000,)])
                # Flush Flow and wait for the credit probe to register readiness.
                client.create_sender("/queues/work").close()
                for _ in range(40):
                    ready = self.sql.execute("""SELECT ready_until>clock_timestamp()
                                              FROM amqp.subscriptions WHERE priority=1000""").fetchone()[0]
                    if ready:
                        break
                    c.sleep(0.025)
                self.assertTrue(ready)
                ch.basic_publish("", "work", b"first")
                msg = receiver.receive()
                self.assertEqual(bytes(msg.body), b"first")
                ch.basic_publish("", "work", b"second")
                self.wait_deliveries(c, seen, 1)
                self.assertEqual(seen, [b"second"])
                receiver.accept()
            finally:
                client.close()

    def test_priority_equal_across_brokers(self):
        with broker(binary, "--test-mode", "--postgres") as a, broker(
                binary, "--test-mode", "--postgres") as b:
            with connect(a) as c, connect(b) as other:
                first, second = c.channel(), other.channel()
                first.queue_declare("work")
                seen = []
                def record(_, method, properties, body):
                    seen.append((body, method.consumer_tag))
                for channel, tag in [(first, "a"), (second, "b")]:
                    channel.basic_consume("work", record, auto_ack=True, consumer_tag=tag,
                                          arguments={"x-priority": 10})
                for n in range(8):
                    first.basic_publish("", "work", bytes([n]))
                for _ in range(80):
                    c.process_data_events(time_limit=0.025)
                    other.process_data_events(time_limit=0.025)
                    if len(seen) == 8:
                        break
                self.assertEqual(len(seen), 8)
                self.assertEqual([tag for _, tag in sorted(seen)], ["a", "b"] * 4)

    def test_priority_prefetch_and_negative(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            self.assertTrue(c._impl.server_capabilities["consumer_priorities"])
            ch.queue_declare("work")
            ch.basic_qos(prefetch_count=1)
            seen = []
            def record(_, method, properties, body):
                seen.append((method.consumer_tag, method.delivery_tag, body))
            for tag, args in (("low", {"x-priority": -2}), ("normal", {}), ("high", {"x-priority": 5})):
                ch.basic_consume("work", record, consumer_tag=tag, arguments=args)
            for body in (b"one", b"two", b"three"):
                ch.basic_publish("", "work", body)
            self.wait_deliveries(c, seen, 3)
            self.assertEqual(seen, [("high", 1, b"one"), ("normal", 2, b"two"), ("low", 3, b"three")])
            # Force every prefetch probe to report exhaustion before releasing
            # credit. The next claim must see all priorities together.
            for _ in range(40):
                blocked = self.sql.execute("""SELECT count(*) FROM amqp.subscriptions
                                            WHERE ready_until='-infinity'""").fetchone()[0]
                if blocked == 3:
                    break
                c.sleep(0.025)
            self.assertEqual(blocked, 3)
            ch.basic_ack(0, multiple=True)
            ch.basic_publish("", "work", b"again")
            self.wait_deliveries(c, seen, 4)
            self.assertEqual(seen[-1], ("high", 4, b"again"))
            ch.basic_ack(4)
            ch.basic_cancel("high")
            ch.basic_publish("", "work", b"after")
            self.wait_deliveries(c, seen, 5)
            self.assertEqual(seen[-1], ("normal", 5, b"after"))
            ch.basic_ack(5)

    def test_priority_peers_and_global_credit(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            fast, slow = c.channel(), c.channel()
            fast.queue_declare("work")
            fast.basic_qos(prefetch_count=2, global_qos=True)
            seen = []
            def record(_, method, properties, body):
                seen.append((method.consumer_tag, body))
            slow.basic_consume("work", record, consumer_tag="slow", auto_ack=True)
            for tag in ("a", "b"):
                fast.basic_consume("work", record, consumer_tag=tag, arguments={"x-priority": 1})
            for body in (b"first", b"second", b"third"):
                slow.basic_publish("", "work", body)
            self.wait_deliveries(c, seen, 3)
            self.assertEqual({tag for tag, _ in seen[:2]}, {"a", "b"})
            self.assertEqual(seen[-1], ("slow", b"third"))
            fast.basic_ack(0, multiple=True)

    def test_priority_across_brokers(self):
        with broker(binary, "--test-mode", "--postgres") as a, broker(
                binary, "--test-mode", "--postgres") as b:
            with connect(a) as c, connect(b) as other:
                first, second = c.channel(), other.channel()
                first.queue_declare("work", durable=True)
                seen = []
                def record(_, method, properties, body):
                    seen.append((method.consumer_tag, body))
                first.basic_consume("work", record, auto_ack=True, consumer_tag="standby")
                second.basic_consume("work", record, auto_ack=True, consumer_tag="active",
                                     arguments={"x-priority": 12})
                for n in range(8):
                    first.basic_publish("", "work", bytes([n]))
                self.wait_deliveries(other, seen, 8)
                c.process_data_events(time_limit=0.1)
                self.assertEqual(seen, [("active", bytes([n])) for n in range(8)])
                second.basic_cancel("active")
                first.basic_publish("", "work", b"fallback")
                self.wait_deliveries(c, seen, 9)
                self.assertEqual(seen[-1], ("standby", b"fallback"))

    def test_priority_reject_malformed(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            for args in ({"x-priority": True}, {"x-priority": "1"}, {"x-priority": []},
                         {"x-priority": 1, "other": 1}, {"x-priority": None}):
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().basic_consume("work", lambda *args: None, arguments=args)
                self.assertEqual(error.exception.reply_code, 406)
            self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 0)

    def test_distribution_default_and_return(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            for name in ("left", "right", "private"):
                ch.queue_declare(name, durable=True)
            ch.confirm_delivery()
            body = b"sample" * 40000
            for reverse in (False, True):
                fields = {"CC": ["right", "left", "right"], "tag": "public", "BCC": ["private", "left"]}
                if reverse:
                    fields = dict(reversed(list(fields.items())))
                props = pika.BasicProperties(content_type="text/plain", headers=fields, correlation_id="id", expiration="60000")
                ch.basic_publish("", "missing", body, props, mandatory=True)
                for name in ("left", "right", "private"):
                    method, received, payload = ch.basic_get(name, auto_ack=True)
                    self.assertEqual((method.routing_key, payload), ("missing", body))
                    self.assertEqual(received.headers, {"CC": fields["CC"], "tag": "public"})
                    self.assertEqual((received.content_type, received.correlation_id, received.expiration),
                                     ("text/plain", "id", "60000"))
                    self.assertIsNone(ch.basic_get(name, auto_ack=True)[0])
            rows = self.sql.execute("SELECT properties FROM amqp.messages").fetchall()
            self.assertEqual(len(rows), 6)
            for props, in rows:
                self.assertNotIn(b"private", props)
                self.assertNotIn(b"BCC", props)
            with self.assertRaises(pika.exceptions.UnroutableError) as error:
                ch.basic_publish("", "missing", body, pika.BasicProperties(headers={"BCC": ["absent"]}), mandatory=True)
            returned, = error.exception.messages
            self.assertEqual(returned.properties.headers, {})
            self.assertEqual(returned.body, body)

    def test_distribution_graph_and_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("root", "direct")
            ch.exchange_declare("topic", "topic")
            ch.exchange_bind("topic", "root", "private")
            ch.exchange_bind("root", "topic", "#")
            for name in ("left", "right"):
                ch.queue_declare(name)
                ch.queue_bind(name, "topic", "news.*")
            ch.queue_bind("left", "root", "news.one")
            ch.confirm_delivery()
            props = pika.BasicProperties(headers={"CC": ["news.one", "news.two"], "BCC": ["private"]})
            self.sql.execute("""
                CREATE FUNCTION amqp.fail_cc() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'rollback at commit'; END $$;
                CREATE CONSTRAINT TRIGGER fail_cc AFTER INSERT ON amqp.messages_1
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.fail_cc()
            """)
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("root", "missing", b"no", props)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.messages").fetchone(), (0,))
            self.sql.execute("DROP TRIGGER fail_cc ON amqp.messages_1")
            ch.basic_publish("root", "missing", b"yes", props, mandatory=True)
            for name in ("left", "right"):
                method, received, body = ch.basic_get(name, auto_ack=True)
                self.assertEqual((method.exchange, method.routing_key, body), ("root", "missing", b"yes"))
                self.assertEqual(received.headers, {"CC": ["news.one", "news.two"]})
                self.assertIsNone(ch.basic_get(name, auto_ack=True)[0])

    def test_distribution_invalid(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            for fields in ({"CC": "bad"}, {"BCC": [42]}, {"CC": ["a" * 256]},
                           {"CC": ["a"] * 8, "BCC": ["b"] * 9}, {"BCC": [None]}):
                invalid = c.channel()
                invalid.confirm_delivery()
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    invalid.basic_publish("", "work", b"bad", pika.BasicProperties(headers=fields))
                self.assertEqual(error.exception.reply_code, 406)
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            ch.basic_publish("", "work", b"good", pika.BasicProperties(headers={"cc": "normal", "BCC": []}))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[1].headers, {"cc": "normal"})

    def test_distribution_proton(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            ch.queue_declare("copy")
            ch.exchange_declare("root", "direct")
            ch.queue_bind("copy", "root", "extra")
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                sender.send(Message(body=b"one", annotations={symbol("x-cc"): ["copy", "copy"]}))
                for name in ("work", "copy"):
                    _, props, body = ch.basic_get(name, auto_ack=True)
                    self.assertEqual((props.headers, body), ({"CC": ["copy", "copy"],
                                                          "x-amqp-binary-value": True}, b"one"))
                    self.assertIsNone(ch.basic_get(name, auto_ack=True)[0])
                named = client.create_sender("/exchanges/root/missing")
                named.send(Message(body=b"two", annotations={symbol("x-cc"): ["extra"]}))
                self.assertEqual(ch.basic_get("copy", auto_ack=True)[2], b"two")
                ch.basic_publish("", "absent", b"three", pika.BasicProperties(
                    headers={"CC": ["work"], "BCC": ["copy"], "traceparent": "opaque"}))
                receiver = client.create_receiver("/queues/copy")
                msg = receiver.receive()
                self.assertEqual(bytes(msg.body), b"three")
                self.assertEqual(msg.annotations, {symbol("x-cc"): ["work"]})
                self.assertEqual(msg.properties, {"traceparent": "opaque"})
                receiver.accept()
                receiver.close()
                ch.queue_delete("work")
                ch.queue_declare("work")
                with self.assertRaises((LinkDetached, SendException)):
                    sender.send(Message(body=b"stale", annotations={symbol("x-cc"): ["copy"]}))
                self.assertIsNone(ch.basic_get("copy", auto_ack=True)[0])
            finally:
                client.close()

    def test_absolute_queue_and_reuse(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            now, = self.sql.execute("SELECT floor(extract(epoch FROM clock_timestamp()))::bigint").fetchone()
            expiry = now + 60.125
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                sender.send(Message(body=b"past", expiry_time=now - 1, ttl=120))
                self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
                sender.send(Message(body=b"live", expiry_time=expiry, creation_time=now, ttl=120))
                sender.send(Message(body=b"ordinary"))
                first, props, body = ch.basic_get("work")
                self.assertEqual((props.expiration, props.timestamp, body), ("120000", now, b"live"))
                ch.basic_reject(first.delivery_tag, requeue=True)
                receiver = client.create_receiver("/queues/work")
                msg = receiver.receive()
                self.assertEqual((msg.expiry_time, msg.creation_time, bytes(msg.body)), (expiry, now, b"live"))
                self.assertTrue(0 < msg.ttl <= 60.125)
                receiver.accept()
                msg = receiver.receive()
                self.assertEqual((msg.expiry_time, msg.ttl, bytes(msg.body)), (0, 0, b"ordinary"))
                receiver.accept()
            finally:
                client.close()

    def test_absolute_graph_restart(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("source", "direct", durable=True)
            ch.exchange_declare("relay", "fanout", durable=True)
            ch.exchange_bind("relay", "source", "job")
            ch.queue_declare("short", durable=True, arguments={"x-message-ttl": 0})
            ch.queue_declare("work", durable=True)
            for queue in ("short", "work"):
                ch.queue_bind(queue, "relay")
            now, = self.sql.execute("SELECT floor(extract(epoch FROM clock_timestamp()))::bigint").fetchone()
            expiry = now + 180.25
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/exchanges/source")
                sender.send(Message(body=b"past", subject="job", expiry_time=now - 10))
                sender.send(Message(body=b"large" * 40000, address="orders", subject="job",
                                    expiry_time=expiry, creation_time=now + 0.375, ttl=90))
            finally:
                client.close()
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            self.assertIsNone(c.channel().basic_get("short", auto_ack=True)[0])
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver("/queues/work")
                msg = receiver.receive()
                self.assertEqual(msg.expiry_time, expiry)
                self.assertEqual(msg.creation_time, now + 0.375)
                self.assertEqual((msg.address, msg.subject), ("orders", "job"))
                self.assertTrue(0 < msg.ttl <= 90)
                self.assertEqual(bytes(msg.body), b"large" * 40000)
                receiver.accept()
            finally:
                client.close()

    def test_idle_renewal_and_rejection(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            args = {"x-expires": 60000, "x-message-ttl": 20000, "x-max-length": 2,
                    "x-max-length-bytes": 512, "x-overflow": "reject-publish"}
            ch.queue_declare("work", durable=True, arguments=args)
            deadline = "SELECT idle_until FROM amqp.queues WHERE name='work'"
            previous, = self.sql.execute(deadline).fetchone()
            for action in (lambda: ch.basic_get("work", auto_ack=True),
                           lambda: ch.queue_declare("work", passive=True),
                           lambda: ch.queue_declare("work", durable=True, arguments=args)):
                action()
                current, = self.sql.execute(deadline).fetchone()
                self.assertGreater(current, previous)
                previous = current
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"body")
            self.assertEqual(self.sql.execute(deadline).fetchone(), (previous,))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"body")
            current, = self.sql.execute(deadline).fetchone()
            self.assertGreater(current, previous)
            for value in (0, -1, 9007199254740992, "10", 123):
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("work", durable=True, arguments={**args, "x-expires": value})
                self.assertEqual(error.exception.reply_code, 406)
                self.assertEqual(self.sql.execute(deadline).fetchone(), (current,))

    def test_idle_proton_links(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            c.channel().queue_declare("work", arguments={"x-expires": 60000})
            deadline = "SELECT idle_until FROM amqp.queues WHERE name='work'"
            before, = self.sql.execute(deadline).fetchone()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work", name="writer")
                sender.send(Message(body=b"queued"))
                self.assertEqual(self.sql.execute(deadline).fetchone(), (before,))
                receiver = client.create_receiver("/queues/work", name="reader", credit=1)
                msg = receiver.receive()
                self.assertEqual(bytes(msg.body), b"queued")
                receiver.accept()
                self.assertEqual(self.sql.execute(deadline).fetchone(), (None,))
                receiver.close()
                after, = self.sql.execute(deadline).fetchone()
                self.assertGreater(after, before)
            finally:
                client.close()

    def test_idle_consumers_and_reuse(self):
        with broker(binary, "--test-mode", "--postgres") as a, broker(
                binary, "--test-mode", "--postgres") as b:
            with connect(a) as c, connect(b) as other:
                first, second = c.channel(), other.channel()
                first.queue_declare("work", arguments={"x-expires": 600})
                first.basic_consume("work", lambda *args: None, consumer_tag="first")
                second.basic_consume("work", lambda *args: None, consumer_tag="second")
                first.basic_cancel("first")
                c.sleep(0.8)
                deadline = "SELECT idle_until IS NULL FROM amqp.queues WHERE name='work'"
                self.assertEqual(self.sql.execute(deadline).fetchone(), (True,))
                second.basic_cancel("second")
                self.assertEqual(self.sql.execute(deadline).fetchone(), (False,))
                for _ in range(80):
                    if not self.sql.execute(deadline).fetchone():
                        break
                    c.sleep(0.05)
                self.assertIsNone(self.sql.execute(deadline).fetchone())
                first.queue_declare("work")
                c.sleep(0.75)
                self.assertEqual(first.queue_declare("work", passive=True).method.message_count, 0)

    def test_idle_restart_and_late_ack(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-expires": 60000})
            ch.exchange_declare("source", "fanout", durable=True)
            ch.queue_bind("work", "source")
            ch.confirm_delivery()
            ch.basic_publish("source", "", b"body")
        self.sql.execute("UPDATE amqp.queues SET idle_until=clock_timestamp()-interval '1 second'")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            for _ in range(80):
                if not self.sql.execute("SELECT id FROM amqp.queues").fetchone():
                    break
                c.sleep(0.05)
            self.assertIsNone(self.sql.execute("SELECT id FROM amqp.queues").fetchone())
            self.assertIsNone(self.sql.execute("SELECT source FROM amqp.bindings").fetchone())
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-expires": 60000})
            ch.basic_publish("", "work", b"old")
            tag = ch.basic_get("work")[0].delivery_tag
            self.sql.execute("UPDATE amqp.queues SET idle_until=clock_timestamp()-interval '1 second'")
            self.sql.execute("SELECT amqp.expire_queue()")
            ch.queue_declare("work")
            ch.basic_publish("", "work", b"new")
            ch.basic_ack(tag)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"new")

    def test_proton_presettled_repeated_delivery(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver("/queues/work", options=AtMostOnce(), credit=1)
                self.assertEqual(receiver.link.remote_snd_settle_mode, Link.SND_SETTLED)
                for data in [b"first", bytes(range(256))*3000, b"", b"last"]:
                    ch.basic_publish("", "work", data)
                    received = receiver.receive()
                    self.assertEqual(bytes(received.body), data)
                    self.assertEqual(self.sql.execute("SELECT ready, leased FROM amqp.dispatch").fetchone(), (0, 0))
                receiver.close()
            finally:
                client.close()
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_proton_presettled_rollback_and_conversion(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, settled=True)
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_presettle() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'rollback at commit'; END $$;
                CREATE CONSTRAINT TRIGGER fail_presettle AFTER DELETE ON amqp.outstanding
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_presettle()
            """)
            ch.basic_publish("", "work", b"rollback")
            frame = wire.receive(sock)
            self.assertEqual(frame[10], 0x16)
            self.assertIn(b"amqp:internal-error", frame)
            self.sql.execute("DROP TRIGGER fail_presettle ON amqp.outstanding")
            method, _, body = ch.basic_get("work", auto_ack=True)
            self.assertTrue(method.redelivered)
            self.assertEqual(body, b"rollback")
            sock.sendall(wire.frame(0x16, 2, b"\x43\x41"))
            self.source(sock, 1, settled=True)
            props = pika.BasicProperties(headers={"nested": {"keep": True}})
            ch.basic_publish("", "work", b"unchanged", props)
            self.assertIn(b"amqp:not-implemented", wire.receive(sock))
            method, actual, body = ch.basic_get("work", auto_ack=True)
            self.assertTrue(method.redelivered)
            self.assertEqual(actual.headers, props.headers)
            self.assertEqual(body, b"unchanged")

    def test_proton_presettled_disconnect_mid_transfer(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            with wire.connect(port) as sock:
                self.open_session(sock, frame_max=512)
                self.source(sock, 0, settled=True, window=1)
                ch.basic_publish("", "work", b"fragment"*90000)
                frame = wire.receive(sock)
                self.assertEqual(frame[10], 0x14)
                self.assertEqual(frame[31:33], b"\x41\x41")
                self.assertEqual(self.sql.execute("SELECT ready, leased FROM amqp.dispatch").fetchone(), (0, 0))
            for _ in range(40):
                if ch.queue_declare("work", passive=True).method.consumer_count == 0:
                    break
                c.sleep(0.05)
            self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 0)
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_proton_selector(self):
        from proton.reactor import Selector

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "quorum"})
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                ch.basic_publish("", "work", b"keep")
                sender.send(Message(body=b"quoted", subject="O'Brien"))
                sender.send(Message(body=b"utf8", subject="é"))
                ch.basic_publish("", "work", b"other", pika.BasicProperties(headers={"x-amqp-subject": "other"}))
                for expression, expected in [
                    ("JMSType IN ('é','O''Brien')", [b"quoted", b"utf8"]),
                    ("JMSType NOT IN ('work','é')", [b"other"]),
                ]:
                    receiver = client.create_receiver("/queues/work", credit=1, options=Selector(expression))
                    filters = receiver.link.remote_source.filter
                    filters.rewind()
                    self.assertTrue(filters.next())
                    value, = filters.get_object().values()
                    self.assertEqual((value.descriptor, value.value), (0x468C00000004, expression))
                    for body in expected:
                        msg = receiver.receive(timeout=5)
                        self.assertEqual((bytes(msg.body), msg.delivery_count), (body, 0))
                        receiver.accept()
                    receiver.close()
                with self.assertRaises(LinkDetached):
                    client.create_receiver("/queues/work", credit=1, options=Selector("JMSType = 'work' OR bad"))
                method, _, body = ch.basic_get("work", auto_ack=True)
                self.assertEqual((method.redelivered, body), (False, b"keep"))
            finally:
                client.close()

    def test_creation_time_forwarding(self):
        from proton.reactor import Selector

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                for ms in [1700000000125, -125, 1700000000000]:
                    sender.send(Message(body=b"forward", creation_time=ms / 1000))
                    _, props, body = ch.basic_get("work", auto_ack=True)
                    self.assertEqual(props.timestamp, ms // 1000 if ms >= 0 else None)
                    header = "x-amqp-creation-time"
                    self.assertEqual((props.headers or {}).get(header), ms if ms < 0 or ms % 1000 else None)
                    ch.basic_publish("", "work", body, props)
                    receiver = client.create_receiver("/queues/work", credit=1,
                        options=Selector(f"JMSTimestamp = {ms}"))
                    message = receiver.receive(timeout=4)
                    self.assertEqual(message.creation_time, ms / 1000)
                    self.assertNotIn(symbol(header), message.annotations or {})
                    receiver.accept()
                    receiver.close()
                props = pika.BasicProperties(timestamp=3, headers={header: 1125})
                ch.basic_publish("", "work", b"changed", props)
                receiver = client.create_receiver("/queues/work", credit=1, options=Selector("JMSTimestamp = 3000"))
                self.assertEqual(receiver.receive(timeout=4).creation_time, 3)
                receiver.accept()
                receiver.close()
            finally:
                client.close()

    def test_proton_jms_headers(self):
        from proton.reactor import Selector

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "quorum"})
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                ch.basic_publish("", "work", b"default", pika.BasicProperties(headers={
                    "JMSMessageID": "wrong", "JMSPriority": 9, "JMSDeliveryMode": "PERSISTENT",
                    "JMSTimestamp": 1234, "JMSCorrelationID": "wrong"}))
                ch.basic_publish("", "work", b"basic", pika.BasicProperties(
                    content_type="text/plain", content_encoding="utf-8", headers={"color": "blue"},
                    delivery_mode=2, priority=8, correlation_id="ask", reply_to="work",
                    expiration="600000", message_id="order.23", timestamp=1700000000))
                uid = uuid.UUID("abcd0000-1111-2222-3333-444455556666")
                sender.send(Message(body=b"native", id=uid, correlation_id=ulong(42), priority=6,
                                    creation_time=1700000001.25, durable=True))
                sender.send(Message(body=b"escaped", id="AMQP_ULONG:42", correlation_id=b"hi\0"))
                for expression, expected in [
                    ("JMSPriority + 2 = 10 AND JMSDeliveryMode = 'PERSISTENT' AND color = 'blue' "
                     "AND JMSMessageID LIKE 'order.%' AND 'ask' = JMSCorrelationID AND JMSTimestamp = 1700000000000",
                     b"basic"),
                    (f"JMSMessageID = '{uid}' AND JMSCorrelationID = '42' AND JMSPriority BETWEEN 5 AND 7 "
                     "AND JMSTimestamp = 1700000001250", b"native"),
                    (r"JMSMessageID = 'AMQP_ULONG:42' AND JMSCorrelationID = 'hi\x00'", b"escaped"),
                    ("JMSMessageID IS NULL AND JMSCorrelationID IS NULL AND JMSPriority = 4 "
                     "AND JMSTimestamp = 0 AND JMSDeliveryMode = 'NON_PERSISTENT'", b"default"),
                ]:
                    receiver = client.create_receiver("/queues/work", credit=1, options=Selector(expression))
                    msg = receiver.receive(timeout=5)
                    self.assertEqual((bytes(msg.body), msg.delivery_count), (expected, 0), expression)
                    receiver.accept()
                    receiver.close()
            finally:
                client.close()

    def test_proton_floating_selector(self):
        import math
        import struct
        from proton import float32
        from proton.reactor import Selector

        class DoubleHeaders(pika.BasicProperties):
            # Pika's table encoder has no double branch. Supply the actual
            # 0-9-1 header block and let Pika frame and confirm the publish.
            def encode(self):
                table = b"\x05priced" + struct.pack(">d", 1.25) + b"\x03qtyI" + struct.pack(">i", 3)
                return [b"\x20\0", struct.pack(">I", len(table)), table]

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "quorum"})
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                sender.send(Message(body=b"nan", properties={"price": float("nan")}))
                sender.send(Message(body=b"text", properties={"price": "1.25"}))
                ch.basic_publish("", "work", b"basic", DoubleHeaders())
                sender.send(Message(body=b"single", properties={"price": float32(0.1)}))
                sender.send(Message(body=b"double", properties={"price": 0.1}))
                for expression, expected in [
                    ("price * qty BETWEEN 3.75 AND 4e0", b"basic"),
                    ("price = .1", b"double"),
                    ("NOT (price <= .1) AND price < 1", b"single"),
                ]:
                    receiver = client.create_receiver("/queues/work", credit=1, options=Selector(expression))
                    msg = receiver.receive(timeout=5)
                    self.assertEqual((bytes(msg.body), msg.delivery_count), (expected, 0), expression)
                    receiver.accept()
                    receiver.close()
                for bad in ["price > 1e999", "price = 1.2e+", "price = .e-1"]:
                    with self.assertRaises(LinkDetached):
                        client.create_receiver("/queues/work", credit=1, options=Selector(bad))
                receiver = client.create_receiver("/queues/work", credit=1)
                for expected in [b"nan", b"text"]:
                    msg = receiver.receive(timeout=5)
                    self.assertEqual((bytes(msg.body), msg.delivery_count), (expected, 0))
                    if expected == b"nan":
                        self.assertTrue(math.isnan(msg.properties["price"]))
                    receiver.accept()
                receiver.close()
            finally:
                client.close()

    def test_proton_arithmetic_selector(self):
        from proton.reactor import Selector

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "quorum"})
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                for body, headers in [(b"missing", {}), (b"zero", {"qty": 0, "total": 12}),
                                      (b"string", {"qty": "3", "total": 12}),
                                      (b"basic", {"qty": 3, "total": 13, "fee": 2})]:
                    ch.basic_publish("", "work", body, pika.BasicProperties(headers=headers))
                sender.send(Message(body=b"native", subject="order.new",
                                    properties={"qty": 2, "total": 20, "fee": 4, "zone": "east", "region": "east"}))
                for expression, expected in [
                    ("NOT (total / qty <= 4) AND JMSType LIKE 'order.%' AND zone = region", b"native"),
                    ("(total - fee) * qty BETWEEN 10 * qty AND total * 3 - 6", b"basic"),
                ]:
                    receiver = client.create_receiver("/queues/work", credit=1, options=Selector(expression))
                    msg = receiver.receive(timeout=5)
                    self.assertEqual((bytes(msg.body), msg.delivery_count), (expected, 0), expression)
                    receiver.accept()
                    receiver.close()
                with self.assertRaises(LinkDetached):
                    client.create_receiver("/queues/work", credit=1, options=Selector("total * (qty + ) = 1"))
                for expected in [b"missing", b"zero", b"string"]:
                    method, _, body = ch.basic_get("work", auto_ack=True)
                    self.assertEqual((method.redelivered, body), (False, expected))
            finally:
                client.close()

    def test_proton_selector_patterns(self):
        from proton.reactor import Selector

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "quorum"})
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                ch.basic_publish("", "work", b"missing")
                ch.basic_publish("", "work", b"wrong", pika.BasicProperties(headers={
                    "color": 5, "qty": "3"}))
                ch.basic_publish("", "work", b"outside", pika.BasicProperties(headers={
                    "color": "Azure", "qty": 9}))
                ch.basic_publish("", "work", b"basic", pika.BasicProperties(headers={
                    "color": "A_🦀%", "qty": -3}))
                sender.send(Message(body=b"native", subject="order.new",
                                    properties={"color": "A_é%", "qty": 3}))
                for expression, expected in [
                    ("JMSType LIKE 'order.%' AND qty BETWEEN -3 AND 3", b"native"),
                    ("color LIKE 'A!__!%' ESCAPE '!' AND qty BETWEEN -3 AND 3", b"basic"),
                    ("color NOT LIKE 'A!_%' ESCAPE '!' AND qty NOT BETWEEN -3 AND 3", b"outside"),
                ]:
                    receiver = client.create_receiver("/queues/work", credit=1, options=Selector(expression))
                    msg = receiver.receive(timeout=5)
                    self.assertEqual((bytes(msg.body), msg.delivery_count), (expected, 0), expression)
                    receiver.accept()
                    receiver.close()
                with self.assertRaises(LinkDetached):
                    client.create_receiver("/queues/work", credit=1, options=Selector("color LIKE 'a!' ESCAPE '!'"))
                for expected in [b"missing", b"wrong"]:
                    method, _, body = ch.basic_get("work", auto_ack=True)
                    self.assertEqual((method.redelivered, body), (False, expected))
            finally:
                client.close()

    def test_expression_filter_resume(self):
        position = b"\xa3\x02at\0\xa3\x1brabbitmq:stream-offset-spec\xa1\x05first"
        properties = (b"\xa3\x01p\0\x80\0\0\0\0\0\0\x01\x73"
                      b"\xc1\x10\x02\xa3\x07subject\xa1\x04blue")
        application = (b"\xa3\x01a\0\x80\0\0\0\0\0\0\x01\x74"
                       b"\xc1\x0d\x02\xa1\x05price\x72\x40\xe0\0\0")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            for price in (6, 7):
                ch.basic_publish("", "work", b"match", pika.BasicProperties(
                    headers={"x-amqp-subject": "blue", "price": price}))
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                sender.send(Message(subject="blue", properties={"price": 7.0}, body=b"double"))
            finally:
                client.close()
            with wire.connect(port) as sock:
                self.stream_window_attach(sock, filters=(position, application, properties))
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                self.assertEqual(wire.receive(sock)[26:34], (1).to_bytes(8, "big"))
                self.stream_accept(sock, 0)
                sock.sendall(wire.frame(0x17, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x17)
        with broker(binary, "--test-mode", "--postgres") as port:
            with wire.connect(port) as sock:
                self.stream_window_attach(sock, filters=(position, properties), error=b"amqp:precondition-failed")
            with wire.connect(port) as sock:
                self.stream_window_attach(sock, filters=(properties, position, application))
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                self.assertEqual(wire.receive(sock)[26:34], (2).to_bytes(8, "big"))
                self.stream_accept(sock, 0)

    def test_expression_filters(self):
        from proton import Described

        class Select(LinkOption):
            def __init__(self, stream):
                self.filters = {
                    symbol("properties"): Described(symbol("amqp:properties-filter"),
                        {symbol("subject"): "&p:Order_%"}),
                    symbol("headers"): Described(symbol("amqp:application-properties-filter"),
                        {"region": "&s:北", "in-stock": True, "price": 7, "name": "&&one"}),
                }
                if stream:
                    self.filters[symbol("at")] = Described(symbol("rabbitmq:stream-offset-spec"), "first")

            def apply(self, link):
                link.source.filter.put_object(self.filters)

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                for kind in ("classic", "quorum", "stream"):
                    ch.queue_declare(kind, durable=True, arguments={"x-queue-type": kind})
                    address = "/queues/" + kind
                    sender = client.create_sender(address)
                    base = {"region": "台北", "in-stock": True, "price": 7, "name": "&one"}
                    for i, (subject, changes) in enumerate([
                        ("OrderXXX", {}), ("Order_%", {"region": "北美"}),
                        ("Order_%", {"in-stock": False}), ("Order_%", {"price": "7"}),
                        ("Order_%", {"name": "one"}), ("Order_%42", {})]):
                        sender.send(Message(subject=subject, properties={**base, **changes}, body=bytes([i])))
                    option = Select(kind == "stream")
                    receiver = client.create_receiver(address, credit=1, options=option)
                    echo = receiver.link.remote_source.filter
                    echo.rewind()
                    self.assertTrue(echo.next())
                    self.assertEqual(echo.get_object(), option.filters)
                    msg = receiver.receive(timeout=4)
                    self.assertEqual(bytes(msg.body), b"\x05")
                    receiver.accept()
                    receiver.close()
                    sender.close()
                    if kind == "stream":
                        self.assertEqual(msg.annotations[symbol("x-stream-offset")], 5)
                    else:
                        for i in range(5):
                            self.assertEqual(ch.basic_get(kind, auto_ack=True)[2], bytes([i]))
            finally:
                client.close()

    def test_proton_property_selector(self):
        from proton.reactor import Selector

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "quorum"})
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                ch.basic_publish("", "work", b"missing")
                ch.basic_publish("", "work", b"wrong-type", pika.BasicProperties(headers={
                    "color": "blue", "price": "12", "paid": True}))
                ch.basic_publish("", "work", b"basic", pika.BasicProperties(headers={
                    "color": "blue", "price": 12, "paid": True}))
                sender.send(Message(body=b"native", subject="order",
                                    properties={"color": "O'Brien", "price": -7, "paid": False}))
                sender.send(Message(body=b"null", properties={"color": None, "price": 0}))
                for expression, expected in [
                    ("color IN ('red','blue') AND price >= 10 AND paid = TRUE", [b"basic"]),
                    ("JMSType = 'order' AND color = 'O''Brien' AND price < -6 AND paid = false", [b"native"]),
                    ("NOT (color = 'red') AND price IS NOT NULL", [b"wrong-type"]),
                    ("color IS NULL AND (price = 0 OR price IS NULL)", [b"missing", b"null"]),
                ]:
                    receiver = client.create_receiver("/queues/work", credit=1, options=Selector(expression))
                    for body in expected:
                        msg = receiver.receive(timeout=5)
                        self.assertEqual((bytes(msg.body), msg.delivery_count), (body, 0), expression)
                        receiver.accept()
                    receiver.close()
                self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 0)
            finally:
                client.close()

    def test_property_selector_metadata_limit(self):
        from proton.reactor import Selector

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"large", pika.BasicProperties(headers={"field": "x"*8192}))
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                with self.assertRaises(LinkDetached) as rejected:
                    link = client.create_receiver("/queues/work", credit=1,
                                                  options=Selector("field IS NOT NULL"))
                    link.receive(timeout=5)
                self.assertIn("amqp:resource-limit-exceeded", str(rejected.exception))
                method, _, body = ch.basic_get("work", auto_ack=True)
                self.assertEqual((method.redelivered, body), (False, b"large"))
            finally:
                client.close()

    def test_competing_property_selectors(self):
        from proton.reactor import Selector

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-max-priority": 5})
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                left = client.create_receiver("/queues/work", name="left", credit=1,
                    options=Selector("10 <= qty AND 'red' = color"))
                right = client.create_receiver("/queues/work", name="right", credit=1,
                    options=Selector("color NOT IN ('green','red') AND (qty < 10 OR qty IS NULL)"))
                for color, qty, link in [("blue", 1, right), ("red", 10, left), ("orange", None, right)]:
                    headers = {"color": color}
                    if qty is not None:
                        headers["qty"] = qty
                    ch.basic_publish("", "work", color.encode(), pika.BasicProperties(headers=headers))
                    msg = link.receive(timeout=5)
                    self.assertEqual(bytes(msg.body), color.encode())
                    link.accept()
                left.close()
                right.close()
            finally:
                client.close()

    def test_proton_boolean_selector(self):
        from proton.reactor import Selector

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-max-priority": 4})
            ch.confirm_delivery()
            for name, priority in [("keep", 4), ("blue", 1), ("red", 3), ("green", 2)]:
                ch.basic_publish("", "work", name.encode(),
                                 pika.BasicProperties(priority=priority, headers={"x-amqp-subject": name}))
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                # A contradictory subscription must never take a queued entry.
                waiting = client.create_receiver("/queues/work", name="contradiction", credit=4,
                    options=Selector("JMSType='red' AND JMSType<>'red'"))
                for expression, expected in [
                    ("JMSType='red' OR JMSType IN ('green','blue') AND NOT (JMSType='green')",
                     [b"red", b"blue"]),
                    ("NOT (JMSType='keep' OR 'blue'=JMSType) AND TRUE", [b"green"]),
                    ("JMSType='keep' OR JMSType<>'keep'", [b"keep"]),
                ]:
                    receiver = client.create_receiver("/queues/work", credit=1, options=Selector(expression))
                    for body in expected:
                        msg = receiver.receive(timeout=5)
                        self.assertEqual((bytes(msg.body), msg.delivery_count), (body, 0))
                        receiver.accept()
                    receiver.close()
                self.assertEqual(waiting.link.queued, 0)
                waiting.close()
                self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 0)
            finally:
                client.close()

    def test_proton_topic_filter(self):
        from proton import Described

        class Topic(LinkOption):
            def apply(self, link):
                link.source.filter.put_object({symbol("route"): Described(
                    symbol("apache.org:legacy-amqp-topic-binding:string"), "orders.*.#.ready")})

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.queue_bind("work", "amq.topic", "#")
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/exchanges/amq.topic/orders.us.ready")
                sender.send(Message(body=b"wrong-subject", subject="orders.ready"))
                ch.basic_publish("amq.topic", "orders..ready", b"empty-word")
                ch.basic_publish("amq.topic", "orders.eu.shipped", b"wrong-suffix")
                receiver = client.create_receiver("/queues/work", credit=1, options=Topic())
                filters = receiver.link.remote_source.filter
                filters.rewind()
                self.assertTrue(filters.next())
                route = filters.get_object()[symbol("route")]
                self.assertEqual((route.descriptor, route.value), (0x468C00000001, "orders.*.#.ready"))
                for payload, count in [(b"empty-word", 0), (b"empty-word", 1), (b"nested", 0)]:
                    if payload == b"nested":
                        sender.send(Message(body=payload, subject="orders.é." + "a."*300 + "ready"))
                    msg = receiver.receive(timeout=5)
                    self.assertEqual((bytes(msg.body), msg.delivery_count), (payload, count))
                    if payload == b"empty-word" and count == 0:
                        receiver.release(delivered=False)
                    else:
                        receiver.accept()
                receiver.close()
                for expected in [b"wrong-subject", b"wrong-suffix"]:
                    method, _, body = ch.basic_get("work", auto_ack=True)
                    self.assertEqual((method.redelivered, body), (False, expected))
            finally:
                client.close()

    def test_proton_topic_filter_competing(self):
        from proton import Described

        class Topic(LinkOption):
            def __init__(self, value):
                self.value = value

            def apply(self, link):
                link.source.filter.put_object({symbol("route"): Described(
                    ulong(0x468C00000001), self.value)})

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                left = client.create_receiver("/queues/work", name="left", credit=1, options=Topic("a.#"))
                right = client.create_receiver("/queues/work", name="right", credit=1, options=Topic("b.*"))
                for subject, receiver in [("b.é", right), ("a", left), ("a.x.y", left), ("b.x", right)]:
                    ch.basic_publish("", "work", b"task", pika.BasicProperties(headers={"x-amqp-subject": subject}))
                    msg = receiver.receive(timeout=5)
                    self.assertEqual(msg.subject, subject)
                    receiver.accept()
                left.close()
                right.close()
                oversized = "a." + "x" * 8192
                ch.basic_publish("", "work", b"large", pika.BasicProperties(headers={"x-amqp-subject": oversized}))
                with self.assertRaises(LinkDetached) as rejected:
                    link = client.create_receiver("/queues/work", name="large", credit=1, options=Topic("#"))
                    link.receive(timeout=5)
                self.assertIn("amqp:resource-limit-exceeded", str(rejected.exception))
                method, props, body = ch.basic_get("work", auto_ack=True)
                self.assertEqual((method.redelivered, props.headers["x-amqp-subject"], body),
                                 (False, oversized, b"large"))
            finally:
                client.close()

    def test_proton_subject_filter_restart(self):
        from proton import Described

        class Exact(LinkOption):
            def apply(self, link):
                link.source.filter.put_object({
                    symbol("route"): Described(symbol("apache.org:legacy-amqp-direct-binding:string"), "blue")})

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            ch.queue_bind("work", "amq.direct", "blue")
            ch.basic_publish("", "work", b"first")
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                sender.send(Message(body=b"second", subject="red"))
                sender.send(Message(body=b"match", subject="blue"))
                ch.basic_publish("amq.direct", "blue", b"by-key")
                # Disable automatic credit replenishment so each receive grants exactly one.
                receiver = client.create_receiver("/queues/work", credit=0, options=Exact())
                filters = receiver.link.remote_source.filter
                filters.rewind()
                self.assertTrue(filters.next())
                self.assertEqual(filters.get_object()[symbol("route")].value, "blue")
                for payload, count in [(b"match", 0), (b"match", 1), (b"by-key", 0)]:
                    msg = receiver.receive(timeout=5)
                    self.assertEqual((bytes(msg.body), msg.delivery_count), (payload, count))
                    if payload == b"match" and count == 0:
                        receiver.release(delivered=False)
                    else:
                        receiver.accept()
                receiver.close()
                self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 2)
            finally:
                client.close()
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            for payload in [b"first", b"second"]:
                method, _, body = ch.basic_get("work", auto_ack=True)
                self.assertEqual((method.redelivered, body), (False, payload))
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_proton_subject_filter_limit(self):
        from proton import Described

        class Exact(LinkOption):
            def apply(self, link):
                link.source.filter.put_object({symbol("match"): Described(ulong(0x468C00000000), "blue")})

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            for i in range(257):
                ch.basic_publish("", "work", str(i).encode())
            self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 257)
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                with self.assertRaises(LinkDetached) as rejected:
                    receiver = client.create_receiver("/queues/work", credit=1, options=Exact())
                    receiver.receive(timeout=5)
                self.assertIn("amqp:resource-limit-exceeded", str(rejected.exception))
                self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 257)
                method, _, body = ch.basic_get("work", auto_ack=True)
                self.assertEqual((method.redelivered, body), (False, b"0"))
            finally:
                client.close()

    def test_proton_ranked_filters_restart(self):
        from proton import Described

        class Route(LinkOption):
            def apply(self, link):
                link.source.filter.put_object({
                    symbol("route"): Described(ulong(0x468C00000001), "blue.#")})

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("ranked", durable=True, arguments={"x-max-priority": 7})
            ch.queue_declare("quorum", durable=True, arguments={"x-queue-type": "quorum"})
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                for queue in ["ranked", "quorum"]:
                    def publish(subject, priority):
                        ch.basic_publish("", queue, subject.encode(), pika.BasicProperties(
                            priority=priority, headers={"x-amqp-subject": subject}))
                    for subject, priority in [("blue.low", 1), ("red.first", 5),
                                              ("blue.high", 5), ("red.second", 5)]:
                        publish(subject, priority)
                    # Disable automatic credit replenishment so each receive grants exactly one.
                    receiver = client.create_receiver("/queues/" + queue, credit=0, options=Route())
                    first = receiver.receive(timeout=5)
                    self.assertEqual((first.subject, first.delivery_count), ("blue.high", 0))
                    publish("blue.new", 7)
                    publish("red.new", 7)
                    receiver.release(delivered=False)
                    expected = ["blue.low", "blue.new"] if queue == "ranked" else ["blue.new", "blue.low"]
                    for subject, count in [("blue.high", 1), (expected[0], 0), (expected[1], 0)]:
                        msg = receiver.receive(timeout=5)
                        self.assertEqual((msg.subject, msg.delivery_count), (subject, count))
                        receiver.accept()
                    receiver.close()
                    self.assertEqual(ch.queue_declare(queue, passive=True).method.message_count, 3)
            finally:
                client.close()
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            for queue, order in [("ranked", ["red.first", "red.second", "red.new"]),
                                 ("quorum", ["red.new", "red.first", "red.second"])]:
                for subject in order:
                    method, _, body = ch.basic_get(queue, auto_ack=True)
                    self.assertEqual((method.redelivered, body), (False, subject.encode()))
                self.assertIsNone(ch.basic_get(queue, auto_ack=True)[0])

    def test_proton_subject_filter_competing(self):
        from proton import Described

        class Exact(LinkOption):
            def apply(self, link):
                link.source.filter.put_object({symbol("match"): Described(ulong(0x468C00000000), "blue")})

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.queue_declare("ranked", durable=True, arguments={"x-max-priority": 5})
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                ch.basic_publish("", "ranked", b"match", pika.BasicProperties(
                    priority=3, headers={"x-amqp-subject": "blue"}))
                ranked = client.create_receiver("/queues/ranked", credit=1, options=Exact())
                selected = ranked.receive(timeout=5)
                self.assertEqual((selected.subject, selected.priority), ("blue", 3))
                ranked.accept()
                ranked.close()
                filtered = client.create_receiver("/queues/work", credit=1, options=Exact())
                ch.basic_publish("", "work", b"plain")
                other = client.create_receiver("/queues/work", name="other", credit=1)
                plain = other.receive(timeout=5)
                self.assertEqual(bytes(plain.body), b"plain")
                other.accept()
                other.close()
                ch.basic_publish("", "work", b"blue", pika.BasicProperties(content_type="text/plain",
                    headers={"other": "value", "x-amqp-subject": "blue"}))
                blue = filtered.receive(timeout=5)
                self.assertEqual(bytes(blue.body), b"blue")
                filtered.accept()
                filtered.close()
            finally:
                client.close()

    def test_proton_message_addresses(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.queue_declare("other", durable=True)
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                subject = "événement." * 100
                destination = "/queues/other"
                reply = "/exchanges/answers/job"
                sender.send(Message(body=b"request", address=destination, subject=subject,
                                    reply_to=reply, group_id="jobs", group_sequence=37,
                                    reply_to_group_id="results", properties={"job": 42},
                                    instructions={symbol("x-cc"): ["other"]},
                                    annotations={symbol("x-region"): "eu"}))
                self.assertIsNone(ch.basic_get("other", auto_ack=True)[0])
                method, props, body = ch.basic_get("work", auto_ack=True)
                self.assertEqual((method.routing_key, body), ("work", b"request"))
                self.assertEqual(props.headers, {"x-amqp-to": destination,
                    "x-amqp-subject": subject, "x-amqp-reply-to": reply,
                    "x-amqp-group-sequence": 37, "x-amqp-reply-to-group-id": "results",
                    "job": 42, "x-region": "eu", "x-amqp-binary-value": True})
                self.assertIsNone(props.reply_to)
                ch.basic_publish("", "work", body, props)
                receiver = client.create_receiver("/queues/work", credit=1)
                msg = receiver.receive(timeout=5)
                self.assertEqual((msg.address, msg.subject, msg.reply_to), (destination, subject, reply))
                self.assertEqual((msg.group_id, msg.group_sequence, msg.reply_to_group_id),
                                 ("jobs", 37, "results"))
                self.assertFalse(msg.instructions)
                self.assertEqual(msg.annotations, {symbol("x-region"): "eu"})
                self.assertEqual(msg.properties, {"job": 42})
                receiver.accept()
                receiver.close()
            finally:
                client.close()

    def test_proton_identifier_types(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                unique = uuid.UUID("01234567-89ab-cdef-0123-456789abcdef")
                pairs = [(unique, "AMQP_UUID:" + str(unique).upper()),
                         (ulong(2**64-1), "AMQP_ULONG:18446744073709551615"),
                         (ulong(0), "AMQP_ULONG:0"),
                         (b"\x00\xff", "AMQP_BINARY:00FF"),
                         ("AMQP_BINARY:00FF", "AMQP_STRING:AMQP_BINARY:00FF"),
                         ("AMQP_STRING:x", "AMQP_STRING:AMQP_STRING:x")]
                for (mid, basic_mid), (cid, basic_cid) in zip(pairs, reversed(pairs)):
                    sender.send(Message(id=mid, correlation_id=cid, body="request"))
                    _, props, data = ch.basic_get("work", auto_ack=True)
                    self.assertEqual((props.message_id, props.correlation_id), (basic_mid, basic_cid))
                    ch.basic_publish("", "work", data, props)
                    receiver = client.create_receiver("/queues/work", credit=1)
                    msg = receiver.receive(timeout=5)
                    self.assertEqual((msg.id, msg.correlation_id, msg.body), (mid, cid, "request"))
                    receiver.accept()
                    receiver.close()
            finally:
                client.close()

    def test_binary_body_sections(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                for inferred in (False, True):
                    for body in (b"", b"abc" * 100000):
                        for forward in (False, True):
                            sender.send(Message(inferred=inferred, body=body))
                            if forward:
                                _, props, raw = ch.basic_get("work", auto_ack=True)
                                self.assertEqual(raw, body)
                                self.assertIsNone(props.type)
                                self.assertEqual(props.headers or {}, {} if inferred else
                                                 {"x-amqp-binary-value": True})
                                ch.basic_publish("", "work", raw, props)
                            receiver = client.create_receiver("/queues/work", credit=1)
                            msg = receiver.receive(timeout=5)
                            self.assertEqual(msg.inferred, inferred)
                            self.assertEqual(bytes(msg.body), body)
                            self.assertFalse(msg.annotations)
                            receiver.accept()
                            receiver.close()
            finally:
                client.close()

    def test_typed_body_across_protocols(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                bodies = [({"text": "é"*60000, "items": [1, True, None, b"x"]}, False),
                          (["item", 42], True), ("hello", False)]
                for body, inferred in bodies:
                    sender.send(Message(body=body, inferred=inferred, properties={"key": "value"}))
                    _, props, data = ch.basic_get("work", auto_ack=True)
                    self.assertEqual(props.type, "amqp-1.0")
                    self.assertEqual(props.headers["key"], "value")
                    self.assertTrue(data.startswith(b"\0Sv" if inferred else b"\0Sw"))
                    ch.basic_publish("", "work", data, props)
                    receiver = client.create_receiver("/queues/work", credit=1)
                    received = receiver.receive(timeout=5)
                    self.assertEqual(received.body, body)
                    self.assertEqual(received.properties["key"], "value")
                    receiver.accept()
                    receiver.close()
            finally:
                client.close()

    def test_typed_body_absent_and_empty(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            client = BlockingConnection(f"amqp://127.0.0.1:{port}", timeout=5)
            try:
                sender = client.create_sender("/queues/work")
                for i, value in enumerate((None, b"")):
                    sender.send(Message(body=value, id=i, first_acquirer=True))
                    _, props, body = ch.basic_get("work", auto_ack=True)
                    self.assertEqual(body, b"")
                    self.assertIs(props.headers["x-amqp-first-acquirer"], True)
                    self.assertEqual(props.type, "amqp-1.0" if value is None else None)
                    ch.basic_publish("", "work", body, props)
                    receiver = client.create_receiver("/queues/work", credit=1, name=f"r{i}")
                    received = receiver.receive(timeout=4)
                    self.assertEqual(received.id, i)
                    self.assertTrue(received.first_acquirer)
                    if value is None:
                        self.assertIsNone(received.body)
                    else:
                        self.assertEqual(bytes(received.body), b"")
                    receiver.accept()
                    receiver.close()
            finally:
                client.close()

    def test_typed_body_footer_and_invalid_marker(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            props = pika.BasicProperties(type="amqp-1.0")
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker):
                ch.basic_publish("", "work", b"\0Su\xa0\x01a\0Sv\x45", props)
            ch = c.channel()
            ch.confirm_delivery()
            self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 0)
            data = b"\0Su\xa0\x01a\0Su\xa0\x01b\0Sx\xc1\x05\x02\xa3\x01f\x41"
            ch.basic_publish("", "work", data, props)
            self.open_session(sock)
            self.source(sock, 0)
            self.assertTrue(wire.receive(sock).endswith(data))

    def test_proton_receiver_unsupported_metadata_requeues(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            props = pika.BasicProperties(headers={"nested": {"k": "v"}})
            ch.basic_publish("", "work", b"preserve", props)
            self.assertIn(b"amqp:not-implemented", wire.receive(sock))
            method, restored, body = ch.basic_get("work", auto_ack=True)
            self.assertTrue(method.redelivered)
            self.assertEqual(restored.headers, props.headers)
            self.assertEqual(body, b"preserve")

    def test_proton_receiver_on_same_session(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver("/queues/work", name="reader")
                with self.assertRaises(LinkDetached):
                    client.create_receiver("/queues/absent", name="missing")
                sender = client.create_sender("/queues/work", name="writer")
                for payload in [b"first", b"second", b"third"]:
                    sender.send(Message(body=payload))
                    received = receiver.receive()
                    self.assertEqual(bytes(received.body), payload)
                    receiver.accept()
                sender.close()
            finally:
                client.close()
            self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 0)
            self.assertEqual(self.sql.execute("SELECT ready, leased FROM amqp.dispatch").fetchone(), (0, 0))

    def dynamic_attach(self, sock, receiver, handle=0, count=0, accepted=True, lifetime=43, session=0,
                       properties=None, expiry=b"", second=False, unsettled=b"@"):
        fields = b"\xa1\x01D\x52" + bytes([handle]) + (b"A" if receiver else b"B") + (b"@P\x01" if second else b"@@")
        policy = b"\xa3\x0flifetime-policy\0S" + bytes([lifetime, 0x45])
        if properties is None:
            properties = [policy]
        pairs = b"".join(properties)
        props = bytes([0xc1, len(pairs) + 1, len(properties) * 2]) + pairs
        policy_field = b"\xa3" + bytes([len(expiry)]) + expiry if expiry else b"@"
        node = b"@@" + policy_field + b"@A" + props
        node = bytes([0xc0, 1 + len(node), 6]) + node
        fields += b"\0S(" + node if receiver else b"@\0S)" + node + unsettled + b"@\x52" + bytes([count])
        sock.sendall(wire.frame(0x12, 6 if receiver else 10, fields, channel=session))
        reply = wire.receive(sock)
        self.assertEqual(reply[10], 0x12)
        self.assertEqual(reply[6:8], session.to_bytes(2, "big"))
        if not accepted:
            self.assertNotIn(b"/queues/", reply)
            return wire.receive(sock)
        self.assertIn(b"\xc1\x35\x04" + policy + b"\xa3\x14supported-dist-modes\xe0\x07\x01\xa3\x04move", reply)
        if expiry:
            self.assertIn(policy_field + b"@A", reply)
        if unsettled != b"@":
            self.assertIn(b"\xa0\x01t\0S$E", reply)
        start = reply.index(b"/queues/") + 8
        queue = reply[start:start+40].decode()
        self.assertRegex(queue, "^amq[.]dyn-[0-9a-f]{32}$")
        if not receiver:
            flow = wire.receive(sock)
            self.assertEqual(flow[10], 0x13)
            self.assertEqual(flow[6:8], reply[6:8])
            self.assertEqual(flow[-7:], b"p" + count.to_bytes(4, "big") + b"R\x08")
        return queue

    def test_scalar_symbol_capabilities(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            wire.Transport().init(sock, b"\0guest\0guest")
            self.assertEqual(wire.receive(sock)[10], 0x44)
            cap = b"\xa3\x05queue"
            locale = b"\xa3\x05en-US"
            sock.sendall(wire.AMQP + wire.frame(0x10, 9, b"\xa1\x01x@@@@" + locale * 2 + cap * 2)
                         + wire.frame(0x11, 7, b"@CR\x7fR\x7f@" + cap * 2))
            self.assertEqual(sock.recv(8, socket.MSG_WAITALL), wire.AMQP)
            self.assertEqual(wire.receive(sock)[10], 0x10)
            self.assertEqual(wire.receive(sock)[10], 0x11)
            source = b"\0S(\xc0\x25\x0b@@@@A@@@@\xa3\x12amqp:accepted:list" + cap
            fields = b"\xa1\x01DCA@@" + source + b"@@@@@" + cap * 2
            sock.sendall(wire.frame(0x12, 13, fields))
            reply = wire.receive(sock)
            self.assertEqual(reply[10], 0x12)
            self.assertIn(b"/queues/amq.dyn-", reply)
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            self.assertEqual(wire.receive(sock)[10], 0x16)

    def test_static_node_rejects_dynamic_properties(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock)
            for receiver in (True, False):
                # A plain address would implicitly create work if registration ran.
                node = b"\xc0\x0e\x06\xa1\x04work@@@B\xc1\x01\x00"
                fields = b"\xa1\x01DC" + (b"A@@\0S(" + node if receiver else b"B@@@\0S)" + node + b"@@C")
                sock.sendall(wire.frame(0x12, 6 if receiver else 10, fields))
                self.assertEqual(wire.receive(sock)[10], 0x12)
                self.assertIn(b"amqp:invalid-field", wire.receive(sock))
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))
                sock.sendall(wire.frame(0x16, 2, b"CA"))

    def test_dynamic_queue_distribution_modes(self):
        modes = b"\xa3\x14supported-dist-modes"
        policy = b"\xa3\x0flifetime-policy"
        move = modes + b"\xa3\x04move"
        invalid = b"amqp:invalid-field"
        unsupported = b"amqp:not-implemented"
        with broker(binary, "--test-mode", "--postgres") as port:
            for receiver in (True, False):
                with wire.connect(port) as sock:
                    self.open_session(sock)
                    for properties, condition in [
                        ([modes + b"C"], invalid),
                        ([modes + b"\xe0\x02\x00\xa3"], invalid),
                        ([move, move], invalid),
                        ([policy + b"C"], invalid),
                        ([policy + b"\0S+E"] * 2, invalid),
                        ([modes + b"\xa3\x04copy"], unsupported),
                        ([modes + b"\xe0\x0c\x02\xa3\x04move\x04copy"], unsupported),
                    ]:
                        reply = self.dynamic_attach(sock, receiver, properties=properties, accepted=False)
                        self.assertEqual(reply[10], 0x16)
                        self.assertIn(condition, reply)
                        self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))
                        sock.sendall(wire.frame(0x16, 2, b"CA"))
                    for props, lifetime in [([move], 43), ([policy + b"\0S,E", move], 44)]:
                        self.dynamic_attach(sock, receiver, properties=props, lifetime=lifetime)
                        self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (1,))
                        sock.sendall(wire.frame(0x16, 2, b"CA"))
                        self.assertEqual(wire.receive(sock)[10], 0x16)
                        self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def dynamic_peer(self, sock, name, receiver):
        fields = b"\xa1\x01PC" + (b"A" if receiver else b"B") + b"@@"
        node = b"\xc0\x33\x01\xa1\x30/queues/" + name.encode()
        fields += b"\0S(" + node if receiver else b"@\0S)" + node + b"@@C"
        sock.sendall(wire.frame(0x12, 6 if receiver else 10, fields))
        self.assertIn(name.encode(), wire.receive(sock))
        if not receiver:
            self.assertEqual(wire.receive(sock)[10], 0x13)

    def close_dynamic(self, sock):
        sock.sendall(wire.frame(0x16, 2, b"CA"))
        self.assertEqual(wire.receive(sock)[-1], 0x41)

    def test_dynamic_queue_publisher_recovery(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            for expiry in (b"", b"connection-close"):
                with self.subTest(expiry=expiry), wire.connect(port) as sock:
                    self.open_session(sock)
                    name = self.dynamic_attach(sock, False, second=True, expiry=expiry)
                    identity = self.sql.execute("SELECT queue_id FROM amqp.dynamic_nodes").fetchone()
                    self.assertIsNotNone(identity)
                    sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03one"))
                    self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
                    if expiry:
                        sock.sendall(wire.frame(0x17, 0, b""))
                        self.assertEqual(wire.receive(sock)[10], 0x17)
                        channel = 0
                    else:
                        sock.sendall(wire.frame(0x16, 2, b"CB"))
                        self.assertEqual(wire.receive(sock)[-1], 0x42)
                        channel = 1
                    sock.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f", channel=channel))
                    self.assertEqual(wire.receive(sock)[10], 0x11)
                    self.assertEqual(self.dynamic_attach(sock, False, 1, 6, session=channel, second=True,
                                                         expiry=expiry, unsettled=b"\xc1\x05\x02\xa0\x01t@"), name)
                    self.assertEqual(self.sql.execute("SELECT queue_id FROM amqp.dynamic_nodes").fetchall(), [identity])
                    if not expiry:
                        sock.sendall(wire.frame(0x17, 0, b""))
                        self.assertEqual(wire.receive(sock)[10], 0x17)
                    sock.sendall(wire.frame(0x14, 9, b"R\x01R\x07\xa0\x01tC@@@@A",
                                            payload=b"\0Su\xa0\x03one", channel=channel))
                    self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
                    sock.sendall(wire.frame(0x15, 4, b"BR\x07@A", channel=channel))
                    self.assertEqual(wire.receive(sock)[-2:], b"R\x08")
                    self.assertEqual(ch.basic_get(name, auto_ack=True)[2], b"one")
                    self.assertIsNone(ch.basic_get(name, auto_ack=True)[0])
                    sock.sendall(wire.frame(0x16, 2, b"R\x01A", channel=channel))
                    self.assertEqual(wire.receive(sock)[-1], 0x41)
                    self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def test_dynamic_queue_secondary_end(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as owner, wire.connect(port) as peer:
            self.open_session(owner)
            self.open_session(peer)
            name = self.dynamic_attach(owner, False, lifetime=44)
            address = b"/queues/" + name.encode()
            self.fixed_sender(peer, address, expiry=b"connection-close")
            peer.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(peer)[10], 0x17)
            self.close_dynamic(owner)
            self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchone(), (name,))
            peer.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f"))
            self.assertEqual(wire.receive(peer)[10], 0x11)
            self.fixed_sender(peer, address, count=9, expiry=b"connection-close", resume=True)
            self.close_dynamic(peer)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def test_dynamic_queue_publisher_expiry(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            for expiry in (b"link-detach", b"connection-close"):
                with self.subTest(expiry=expiry), wire.connect(port) as sock:
                    self.open_session(sock)
                    self.dynamic_attach(sock, False, expiry=expiry)
                    sock.sendall(wire.frame(0x16, 2, b"CB"))
                    if expiry == b"link-detach":
                        self.assertEqual(wire.receive(sock)[-1], 0x41)
                    else:
                        self.assertEqual(wire.receive(sock)[-1], 0x42)
                        error = self.dynamic_attach(sock, False, 1, accepted=False)
                        self.assertIn(b"amqp:precondition-failed", error)
                    self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def test_dynamic_queue_session_move(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            for receiver in (True, False):
                with wire.connect(port) as sock:
                    self.open_session(sock)
                    name = self.dynamic_attach(sock, receiver)
                    sock.sendall(wire.frame(0x16, 2, b"CB"))
                    self.assertEqual(wire.receive(sock)[-1], 0x42)
                    sock.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f", channel=1))
                    self.assertEqual(wire.receive(sock)[10], 0x11)
                    self.assertEqual(self.dynamic_attach(sock, receiver, session=1), name)
                    sock.sendall(wire.frame(0x17, 0, b""))
                    self.assertEqual(wire.receive(sock)[10], 0x17)
                    self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchall(), [(name,)])
                    sock.sendall(wire.frame(0x16, 2, b"CA", channel=1))
                    self.assertEqual(wire.receive(sock)[-1], 0x41)
                    self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def test_dynamic_queue_conflicting_resume(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            for receiver in (True, False):
                with wire.connect(port) as sock:
                    self.open_session(sock)
                    self.dynamic_attach(sock, receiver, lifetime=44)
                    sock.sendall(wire.frame(0x16, 2, b"CB"))
                    self.assertEqual(wire.receive(sock)[-1], 0x42)
                    error = self.dynamic_attach(sock, receiver, 1, accepted=False, lifetime=46)
                    self.assertIn(b"amqp:precondition-failed", error)
                    self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def test_dynamic_queue_last_link(self):
        flags = ("--test-mode", "--postgres")
        with broker(binary, *flags) as first, broker(binary, *flags) as second:
            for receiver in (True, False):
                with wire.connect(first) as owner, wire.connect(second) as peer:
                    self.open_session(owner)
                    self.open_session(peer)
                    name = self.dynamic_attach(owner, not receiver, lifetime=44)
                    self.dynamic_peer(peer, name, receiver)
                    peer.sendall(wire.frame(0x16, 2, b"CB"))
                    self.assertEqual(wire.receive(peer)[-1], 0x42)
                    self.close_dynamic(owner)
                    self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchone(), (name,))
                    self.dynamic_peer(peer, name, receiver)
                    self.close_dynamic(peer)
                    self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def test_dynamic_queue_drain(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.confirm_delivery()
            for lifetime in (45, 46):
                with wire.connect(port) as owner, wire.connect(port) as peer:
                    self.open_session(owner)
                    self.open_session(peer)
                    name = self.dynamic_attach(owner, False, lifetime=lifetime)
                    ch.basic_publish("", name, b"last", mandatory=True)
                    self.close_dynamic(owner)
                    self.dynamic_peer(peer, name, False)
                    method, _, body = ch.basic_get(name, auto_ack=False)
                    self.assertEqual(body, b"last")
                    self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 1))
                    ch.basic_ack(method.delivery_tag)
                    ch.basic_qos(prefetch_count=1)
                    self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (int(lifetime == 46),))
                    self.close_dynamic(peer)
                    self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def test_dynamic_queue_source(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.confirm_delivery()
            self.open_session(sock)
            name = self.dynamic_attach(sock, True)
            self.assertEqual(ch.queue_declare(name, passive=True).method.consumer_count, 1)
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            ch.basic_publish("", name, b"through-source", mandatory=True)
            self.assertEqual(self.dynamic_attach(sock, True, 1), name)
            sock.sendall(wire.frame(0x13, 7, b"C\x52\x7fC\x52\x7f\x52\x01C\x52\x01"))
            self.assertTrue(wire.receive(sock).endswith(b"through-source"))
            sock.sendall(wire.frame(0x16, 2, b"\x52\x01A"))
            self.assertEqual(wire.receive(sock)[-1], 0x41)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.dynamic_nodes").fetchone(), (0,))

    def test_dynamic_queue_target(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            self.open_session(sock)
            name = self.dynamic_attach(sock, False)
            self.assertEqual(ch.queue_declare(name, passive=True).method.consumer_count, 0)
            sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01aC", payload=b"\0Su\xa0\x04sent"))
            self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
            self.assertEqual(ch.basic_get(name, auto_ack=True)[2], b"sent")
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.assertEqual(self.dynamic_attach(sock, False, 1, 1), name)
            sock.sendall(wire.frame(0x16, 2, b"\x52\x01A"))
            self.assertEqual(wire.receive(sock)[-1], 0x41)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def test_dynamic_queue_permissions(self):
        self.account("set-password", "alice", b"secret")
        for permissions, receiver in [(("", ".*", ".*"), True), ((".*", ".*", ""), True),
                                      (("", ".*", ".*"), False), ((".*", "", ".*"), False)]:
            self.permissions(*permissions)
            with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port, wire.connect(port) as sock:
                self.open_session(sock, credentials=b"\0alice\0secret")
                self.assertIn(b"amqp:unauthorized-access", self.dynamic_attach(sock, receiver, accepted=False))
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def test_dynamic_queue_limit_and_reuse(self):
        self.vhost_cmd("set-vhost-max-queues", "/", "1")
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock)
            name = self.dynamic_attach(sock, True)
            self.assertIn(b"amqp:resource-limit-exceeded", self.dynamic_attach(sock, False, 1, accepted=False))
            sock.sendall(wire.frame(0x16, 2, b"\x52\x01A") + wire.frame(0x16, 2, b"CA"))
            self.assertEqual(wire.receive(sock)[10], 0x16)
            self.assertNotEqual(self.dynamic_attach(sock, False, 1), name)
            sock.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def test_dynamic_queue_failed_commit(self):
        self.sql.execute("""
            CREATE FUNCTION amqp.abort_dynamic() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN RAISE EXCEPTION 'rollback dynamic'; END $$;
            CREATE CONSTRAINT TRIGGER fail_dynamic AFTER INSERT ON amqp.dynamic_nodes
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_dynamic()
        """)
        with broker(binary, "--test-mode", "--postgres") as port:
            for receiver in (True, False):
                with wire.connect(port) as sock:
                    self.open_session(sock)
                    self.assertIn(b"amqp:internal-error", self.dynamic_attach(sock, receiver, accepted=False))
                    self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))
                    self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.subscriptions").fetchone(), (0,))

    def test_dynamic_queue_renewal(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, wire.connect(port) as peer:
            self.open_session(sock)
            self.open_session(peer)
            name = self.dynamic_attach(sock, False, lifetime=44)
            self.dynamic_peer(peer, name, False)
            query = "SELECT d.expires,l.expires FROM amqp.dynamic_nodes d JOIN amqp.dynamic_links l USING(queue_id)"
            creator, member = self.sql.execute(query).fetchone()
            for _ in range(26):
                time.sleep(1)
                for link in (sock, peer):
                    link.sendall(wire.frame(0x13, 10, b"C\x52\x7fC\x52\x7f@@@@@A"))
                    self.assertEqual(wire.receive(link)[10], 0x13)
                first, second = self.sql.execute(query).fetchone()
                if first > creator and second > member:
                    break
            self.assertGreater(first, creator)
            self.assertGreater(second, member)
            self.close_dynamic(sock)
            self.close_dynamic(peer)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.dynamic_nodes").fetchone(), (0,))

    def test_dynamic_queue_delete_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.open_session(sock)
            name = self.dynamic_attach(sock, False)
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_delete() RETURNS trigger LANGUAGE plpgsql
                AS $$ BEGIN RAISE EXCEPTION 'rollback delete'; END $$;
                CREATE CONSTRAINT TRIGGER fail_delete AFTER DELETE ON amqp.dynamic_nodes
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_delete()
            """)
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            self.assertEqual(sock.recv(8), b"")
            self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchone(), (name,))
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.dynamic_nodes").fetchone(), (1,))

    def test_dynamic_queue_loss(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with wire.connect(port) as sock:
                self.open_session(sock)
                one = self.dynamic_attach(sock, True)
                two = self.dynamic_attach(sock, False, 1)
                self.assertNotEqual(one, two)
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.dynamic_nodes").fetchone(), (2,))
            for _ in range(60):
                if self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone() == (0,):
                    break
                time.sleep(0.05)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone(), (0,))

    def resume_credit(self, sock, incoming, count, credit, window=127):
        fields = bytes([0x52, incoming, 0x52, window, 0x43, 0x52, 127, 0x52, 1, 0x52, count, 0x52, credit])
        sock.sendall(wire.frame(0x13, 7, fields))

    def resume_source(self, sock, handle, tags, session=0, outcomes=None, second=False):
        fields = bytes([0xa1, 1, 65, 0x52, handle, 0x41, 0x40, 0x40])
        if second:
            fields = fields[:-1] + b"\x50\x01"
        fields += b"\0\x53\x28\xc0\x0f\x01\xa1\x0c/queues/work\x40"
        entries = b"".join(b"\xa0\x04" + tag.to_bytes(4, "big") + (outcomes or {}).get(tag, b"@") for tag in tags)
        fields += bytes([0xc1, 1 + len(entries), 2 * len(tags)]) + entries
        sock.sendall(wire.frame(0x12, 8, fields, channel=session))
        reply = wire.receive(sock)
        self.assertEqual(reply[10], 0x12)
        return reply

    def durable_sender(self, sock, queue=b"work", handle=0, second=False, error=None, name=b"P", address=None,
                       level=1, unsettled=b"\xc1\x01\0"):
        target = address or b"/queues/" + queue
        policy = b"R" + bytes([level]) + b"\xa3\x05never"
        node = b"\xa1" + bytes([len(target)]) + target + policy
        fields = b"\xa1" + bytes([len(name)]) + name + b"R" + bytes([handle]) + b"B@P" + bytes([int(second)])
        fields += b"@\0S)\xc0" + bytes([1 + len(node), 3]) + node + unsettled + b"@C"
        sock.sendall(wire.frame(0x12, 10, fields))
        reply = wire.receive(sock)
        self.assertEqual(reply[10], 0x12)
        if error:
            self.assertNotIn(policy, reply)
            self.assertIn(error, wire.receive(sock))
            sock.sendall(wire.frame(0x16, 2, b"R" + bytes([handle]) + b"A"))
        else:
            self.assertIn(node, reply)
            self.assertEqual(wire.receive(sock)[-2:], b"R\x08")

            return reply

    def test_durable_outcome_session_range(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            self.open_session(sock)
            self.durable_sender(sock, level=2, error=b"amqp:not-implemented")
            for handle, name in enumerate((b"A", b"B")):
                self.durable_sender(sock, handle=handle, name=name, level=2, second=True)
            for i in range(3):
                fields = bytes([0x52, i % 2, 0x52, i, 0xa0, 1, i // 2, 0x43])
                sock.sendall(wire.frame(0x14, 4, fields, payload=b"\0Su\xa0\x01x"))
                self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
            sock.sendall(wire.frame(0x15, 4, b"BCR\x01A"))
            self.assertEqual(wire.receive(sock)[-2:], b"R\x07")
            self.assertEqual(wire.receive(sock)[-2:], b"R\x08")
            saved = "SELECT link_name,outcomes FROM amqp.durable_targets ORDER BY link_name"
            self.assertEqual(self.sql.execute(saved).fetchall(), [(b"A", b"\x01\x01$"), (b"B", b"")])
            # A pre-settled publication on the other link consumes no durable slot.
            sock.sendall(wire.frame(0x14, 5, b"R\x01R\x03\xa0\x01tCA", payload=b"\0Su\xa0\x01y"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual(self.sql.execute(saved).fetchall(), [(b"A", b"\x01\x01$"), (b"B", b"")])
            for body in (b"x", b"x", b"x", b"y"):
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], body)

    def stage_outcome(self, sock, txn, delivery=1, tag=b"x", handle=0):
        state = b"\0S4\xc0\x0b\x01\xa0\x08" + txn
        fields = bytes([0x52, handle, 0x52, delivery, 0xa0, len(tag)]) + tag + b"CBB@" + state
        sock.sendall(wire.frame(0x14, 8, fields, payload=b"\0Su\xa0\x01" + bytes([delivery])))
        reply = wire.receive(sock)
        self.assertIn(txn, reply)
        self.assertTrue(reply.endswith(b"\0S$E"), reply)

    def send_discharge(self, sock, txn, delivery=2, abort=False):
        discharge = b"\0Sw\0S2\xc0\x0c\x02\xa0\x08" + txn + (b"A" if abort else b"B")
        sock.sendall(wire.frame(0x14, 4, bytes([0x52, 2, 0x52, delivery]) + b"\xa0\x01bC", payload=discharge))

    def test_durable_outcome_transaction(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            saved = "SELECT outcomes FROM amqp.durable_targets"
            for change in ("commit", "abort", "expired", "deferred"):
                with self.subTest(change=change), wire.connect(port) as sock:
                    self.open_session(sock)
                    self.durable_sender(sock, level=2, second=True)
                    txn = self.coordinator(sock)
                    self.stage_outcome(sock, txn)
                    self.assertEqual(self.sql.execute(saved).fetchone(), (b"\x01x&",))
                    self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
                    if change == "expired":
                        self.sql.execute("UPDATE amqp.durable_targets SET expires=clock_timestamp()-interval '1 second'")
                    elif change == "deferred":
                        self.sql.execute("""
                            CREATE FUNCTION amqp.abort_outcome() RETURNS trigger LANGUAGE plpgsql
                            AS $$ BEGIN RAISE EXCEPTION 'rollback at commit'; END $$;
                            CREATE CONSTRAINT TRIGGER fail_outcome AFTER UPDATE ON amqp.durable_targets
                            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.outcomes=decode('017824','hex'))
                            EXECUTE FUNCTION amqp.abort_outcome()
                        """)
                    self.send_discharge(sock, txn, abort=change == "abort")
                    response = wire.receive(sock)
                    if change in ("expired", "deferred"):
                        self.assertIn(b"amqp:transaction:rollback", response)
                    else:
                        self.assertTrue(response.endswith(b"\0S$E"), response)
                    if change == "commit":
                        self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"\x01")
                    self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
                    self.assertEqual(self.sql.execute(saved).fetchone(), (b"\x01x$" if change == "commit" else b"\x01x&",))
                    sock.sendall(wire.frame(0x18, 0, b""))
                    self.assertEqual(wire.receive(sock)[10], 0x13)
                    self.assertEqual(wire.receive(sock)[10], 0x18)

    def test_durable_outcome_transaction_full_window(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            self.open_session(sock)
            self.durable_sender(sock, level=2, second=True)
            txn = self.coordinator(sock)
            tags = [bytes([i]) * 32 for i in range(1, 9)]
            for i, tag in enumerate(tags, 1):
                self.stage_outcome(sock, txn, i, tag)
                if i in (3, 4, 7, 8):
                    self.assertEqual(wire.receive(sock)[10], 0x13)
            saved = "SELECT outcomes FROM amqp.durable_targets"
            self.assertEqual(self.sql.execute(saved).fetchone(), (b"".join(b"\x20" + t + b"&" for t in tags),))
            self.send_discharge(sock, txn, 9)
            reply = wire.receive(sock)
            self.assertTrue(reply.endswith(b"\0S$E"), reply)
            self.assertEqual(self.sql.execute(saved).fetchone(), (b"".join(b"\x20" + t + b"$" for t in tags),))
            for i in range(1, 9):
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], bytes([i]))
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_durable_outcome_transaction_replaced(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            self.open_session(sock)
            self.durable_sender(sock, level=2, second=True)
            txn = self.coordinator(sock)
            self.stage_outcome(sock, txn)
            self.close_dynamic(sock)
            self.durable_sender(sock, level=2, second=True)
            self.send_discharge(sock, txn)
            self.assertIn(b"amqp:transaction:rollback", wire.receive(sock))
            self.assertEqual(self.sql.execute("SELECT outcomes FROM amqp.durable_targets").fetchall(), [(b"",)])
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_durable_outcome_transaction_tag_reuse(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.exchange_declare("events", durable=True)
            ch.queue_bind("work", "events", "")
            self.open_session(sock)
            self.durable_sender(sock, name=b"A", address=b"/exchanges/events", level=2, second=True)
            self.durable_sender(sock, name=b"B", handle=1, level=2, second=True)
            txn = self.coordinator(sock)
            self.stage_outcome(sock, txn)
            sock.sendall(wire.frame(0x15, 4, b"BR\x01@A"))
            self.assertEqual(wire.receive(sock)[-2:], b"R\x08")
            # The transaction still publishes delivery 1. Its retired tag now
            # belongs to an unrelated, unroutable nontransactional message.
            properties = b"\0Ss\xc0\x0a\x04@@@\xa1\x04miss"
            sock.sendall(wire.frame(0x14, 4, b"CR\x02\xa0\x01xC", payload=properties + b"\0Su\xa0\x01y"))
            self.assertTrue(wire.receive(sock).endswith(b"@B\0S&E"))
            self.stage_outcome(sock, txn, 3, handle=1)
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.stage_outcome(sock, txn, 4, tag=b"z")
            self.stage_outcome(sock, txn, 5, tag=b"", handle=1)
            saved = "SELECT link_name,outcomes FROM amqp.durable_targets ORDER BY link_name"
            self.assertEqual(self.sql.execute(saved).fetchall(), [(b"A", b"\x01x&\x01z&"), (b"B", b"\x01x&\0&")])
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            self.send_discharge(sock, txn, 6)
            reply = wire.receive(sock)
            self.assertTrue(reply.endswith(b"\0S$E"), reply)
            self.assertEqual(self.sql.execute(saved).fetchall(), [(b"A", b"\x01x&\x01z$"), (b"B", b"\x01x$\0$")])
            for i in (1, 3, 4, 5):
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], bytes([i]))
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_durable_outcome_transaction_unroutable(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.exchange_declare("events", durable=True)
            self.open_session(sock)
            self.durable_sender(sock, name=b"A", level=2, second=True)
            self.durable_sender(sock, name=b"B", handle=1, address=b"/exchanges/events", level=2, second=True)
            txn = self.coordinator(sock)
            self.stage_outcome(sock, txn)
            state = b"\0S4\xc0\x0b\x01\xa0\x08" + txn
            sock.sendall(wire.frame(0x14, 8, b"R\x01R\x02\xa0\x01yCBB@" + state, payload=b"\0Su\xa0\x01y"))
            reply = wire.receive(sock)
            self.assertIn(txn, reply)
            self.assertTrue(reply.endswith(b"\0S&E"), reply)
            self.send_discharge(sock, txn, 3)
            self.assertIn(b"amqp:transaction:rollback", wire.receive(sock))
            saved = "SELECT link_name,outcomes FROM amqp.durable_targets ORDER BY link_name"
            self.assertEqual(self.sql.execute(saved).fetchall(), [(b"A", b"\x01x&"), (b"B", b"\x01y&")])
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_durable_outcome_transaction_abandoned(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            self.open_session(sock)
            self.durable_sender(sock, level=2, second=True)
            txn = self.coordinator(sock)
            self.stage_outcome(sock, txn)
            sock.sendall(wire.frame(0x16, 2, b"R\x02A"))
            self.assertEqual(wire.receive(sock)[10], 0x16)
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            reply = self.durable_sender(sock, level=2, second=True, unsettled=b"\xc1\x05\x02\xa0\x01x@")
            self.assertIn(b"\xa0\x01x\0S&E", reply)
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_durable_outcome_transaction_crash(self):
        self.transaction_crash(False)

    def test_durable_outcome_transaction_lost_reply(self):
        self.transaction_crash(True)

    def transaction_crash(self, commit):
        flags = ("--test-mode", "--postgres")
        with broker(binary, *flags, observe=True, expected_exit=-9) as (port, _, process):
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work", durable=True)
                ch.exchange_declare("events", durable=True)
                ch.queue_bind("work", "events", "send")
            with wire.connect(port) as sock:
                self.open_session(sock)
                self.durable_sender(sock, second=True, level=2, address=b"/exchanges/events/send")
                txn = self.coordinator(sock)
                self.stage_outcome(sock, txn)
                if commit:
                    self.send_discharge(sock, txn)
                    for _ in range(100):
                        if self.sql.execute("SELECT outcomes FROM amqp.durable_targets").fetchone() == (b"\x01x$",):
                            break
                        time.sleep(.01)
                    else:
                        self.fail("commit did not become visible")
                process.kill()
                self.assertEqual(process.wait(timeout=3), -9)
        with broker(binary, *flags) as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            self.sql.execute("UPDATE amqp.durable_targets SET expires=clock_timestamp()-interval '1 second'")
            self.open_session(sock)
            provisional = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
            reply = self.durable_sender(sock, second=True, level=2, address=b"/exchanges/events/send",
                                        unsettled=b"\xc1\x18\x02\xa0\x01x" + provisional)
            outcome = b"\0S$E" if commit else b"\0S&E"
            self.assertIn(b"\xa0\x01x" + outcome, reply)
            sock.sendall(wire.frame(0x14, 9, b"CC\xa0\x01xC@@@@A"))
            self.assertTrue(wire.receive(sock).endswith(b"@B" + outcome))
            if commit:
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"\x01")
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_durable_outcome_pruning(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            with wire.connect(port) as sock:
                self.open_session(sock)
                self.durable_sender(sock, second=True, level=2, unsettled=b"@")
                for i, tag in enumerate((b"", b"\0", bytes(32))):
                    fields = bytes([0x43, 0x52, i, 0xa0, len(tag)]) + tag + b"C"
                    sock.sendall(wire.frame(0x14, 4, fields, payload=b"\0Su\xa0\x01x"))
                    self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
                sock.sendall(wire.frame(0x18, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x18)
            with wire.connect(port) as sock:
                self.open_session(sock)
                self.durable_sender(sock, second=True, error=b"amqp:precondition-failed")
                self.durable_sender(sock, second=True, level=2, unsettled=b"\xc1\x07\x02\xa0\0\0S&E",
                                    error=b"amqp:precondition-failed")
                self.durable_sender(sock, second=True, level=2, unsettled=b"\xc1\x07\x04\xa0\0@\xa0\0@",
                                    error=b"amqp:not-implemented")
                reply = self.durable_sender(sock, second=True, level=2, unsettled=b"\xc1\x08\x04\xa0\x01\0@\xa0\0@")
                self.assertIn(b"\xa0\x01\0\0S$E\xa0\0\0S$E", reply)
                saved = "SELECT outcomes FROM amqp.durable_targets"
                self.assertEqual(self.sql.execute(saved).fetchone(), (b"\x01\0$\0$",))
                # Sender settles a resumed delivery during replay.
                sock.sendall(wire.frame(0x14, 9, b"CC\xa0\0CA@@@A"))
                # This transfer does not require a Flow. A second resumed
                # delivery verifies the broker advanced past the checkpoint.
                sock.sendall(wire.frame(0x14, 9, b"CR\x01\xa0\x01\0C@@@@A"))
                self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
                self.assertEqual(self.sql.execute(saved).fetchone(), (b"\x01\0$",))
                self.close_dynamic(sock)
                self.assertIsNone(self.sql.execute(saved).fetchone())
            for _ in range(3):
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"x")
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_durable_outcome_checkpoint_failure(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            self.open_session(sock)
            self.durable_sender(sock, second=True, level=2)
            sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x01x"))
            self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_checkpoint() RETURNS trigger LANGUAGE plpgsql
                AS $$ BEGIN RAISE EXCEPTION 'rollback settlement'; END $$;
                CREATE CONSTRAINT TRIGGER fail_checkpoint AFTER UPDATE ON amqp.durable_targets
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.outcomes='' AND OLD.outcomes<>'')
                EXECUTE FUNCTION amqp.abort_checkpoint()
            """)
            sock.sendall(wire.frame(0x15, 4, b"BC@A"))
            self.assertEqual(sock.recv(1), b"")
            self.assertEqual(self.sql.execute("SELECT outcomes FROM amqp.durable_targets").fetchone(), (b"\x01t$",))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"x")
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_durable_outcome_queue(self):
        self.recover_publisher(None)

    def test_durable_outcome_exchange(self):
        self.recover_publisher(b"/exchanges/events/send")

    def recover_publisher(self, address):
        flags = ("--test-mode", "--postgres")
        with broker(binary, *flags, observe=True, expected_exit=-9) as (port, _, process):
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work", durable=True)
                if address:
                    ch.exchange_declare("events", durable=True)
            with wire.connect(port) as sock:
                self.open_session(sock)
                self.durable_sender(sock, address=address, second=True, level=2)
                sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03one"))
                code = b"&" if address else b"$"
                expected = b"@B\0S" + code + b"E"
                if address:
                    self.assertTrue(wire.receive(sock).endswith(expected))
                else:
                    # Do not read the disposition. Wait for a separate database
                    # session to observe the append and then kill the broker.
                    for _ in range(100):
                        if self.sql.execute("SELECT outcomes FROM amqp.durable_targets").fetchone() == (b"\x01t$",):
                            break
                        time.sleep(.01)
                self.assertEqual(self.sql.execute("SELECT outcomes FROM amqp.durable_targets").fetchone(),
                                 (b"\x01t" + code,))
                process.kill()
                self.assertEqual(process.wait(timeout=3), -9)
        with broker(binary, *flags) as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            if address:
                ch.queue_bind("work", "events", "send")
            self.open_session(sock)
            self.durable_sender(sock, address=address, second=True, level=2, error=b"amqp:resource-locked")
            self.sql.execute("UPDATE amqp.durable_targets SET expires=clock_timestamp()-interval '1 second'")
            self.durable_sender(sock, address=address, second=True, level=2, unsettled=b"@",
                                error=b"amqp:precondition-failed")
            reply = self.durable_sender(sock, address=address, second=True, level=2,
                                        unsettled=b"\xc1\x09\x04\xa0\x01t@\xa0\x01z@")
            self.assertIn(b"\xa0\x01t" + expected[2:], reply)
            self.assertNotIn(b"\xa0\x01z", reply)
            sock.sendall(wire.frame(0x14, 9, b"CC\xa0\x01tC@@@@A"))
            self.assertTrue(wire.receive(sock).endswith(expected))
            sock.sendall(wire.frame(0x15, 4, b"BC@A"))
            self.assertEqual(wire.receive(sock)[-2:], b"R\x08")
            self.assertEqual(self.sql.execute("SELECT outcomes FROM amqp.durable_targets").fetchone(), (b"",))
            sock.sendall(wire.frame(0x14, 4, b"CR\x01\xa0\x01tC", payload=b"\0Su\xa0\x03two"))
            self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
            if not address:
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"one")
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"two")
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_durable_target_account_and_crash(self):
        flags = self.vhost_setup()
        self.account("set-password", "bob", b"secret")
        self.account("grant-root", "bob")
        alice = b"\0alice\0secret"
        with broker(binary, *flags, observe=True, expected_exit=-9) as (port, _, process):
            with self.account_login(port) as c:
                c.channel().queue_declare("work", durable=True)
            with wire.connect(port) as sock:
                self.open_session(sock, credentials=alice)
                self.durable_sender(sock)
                process.kill()
                self.assertEqual(process.wait(timeout=3), -9)
        with broker(binary, *flags) as port:
            with wire.connect(port) as sock:
                self.open_session(sock, credentials=b"\0bob\0secret")
                self.durable_sender(sock, error=b"amqp:unauthorized-access")
            with wire.connect(port) as sock:
                self.open_session(sock, credentials=alice)
                self.durable_sender(sock, error=b"amqp:resource-locked")
            self.sql.execute("UPDATE amqp.durable_targets SET expires=clock_timestamp()-interval '1 second'")
            self.permissions(".*", "^other$", ".*")
            with wire.connect(port) as sock:
                self.open_session(sock, credentials=alice)
                self.durable_sender(sock, error=b"amqp:unauthorized-access")
            self.permissions(".*", "^work$", ".*")
            with wire.connect(port) as sock:
                self.open_session(sock, credentials=alice)
                self.durable_sender(sock)
                self.assertEqual(self.sql.execute("""
                    SELECT username FROM amqp.durable_targets d JOIN amqp.users u ON d.account=u.id
                """).fetchall(), [("alice",)])
                self.close_dynamic(sock)

    def test_durable_target_forget_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            c.channel().queue_declare("work", durable=True)
            self.open_session(sock)
            self.durable_sender(sock)
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_forget() RETURNS trigger LANGUAGE plpgsql
                AS $$ BEGIN RAISE EXCEPTION 'rollback forget'; END $$;
                CREATE CONSTRAINT TRIGGER fail_forget AFTER DELETE ON amqp.durable_targets
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_forget()
            """)
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            self.assertEqual(sock.recv(1), b"")
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.durable_targets").fetchone(), (1,))

    def test_durable_target_renewal(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            with connect(port) as c:
                c.channel().queue_declare("work", durable=True)
            self.open_session(sock)
            self.durable_sender(sock)
            query = "SELECT expires,generation::text FROM amqp.durable_targets"
            initial, generation = self.sql.execute(query).fetchone()
            sock.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
            # Losing a session must not disable connection-level lease renewal.
            for _ in range(26):
                time.sleep(1)
                sock.sendall(wire.EMPTY)
                renewed, current = self.sql.execute(query).fetchone()
                if renewed > initial:
                    break
            self.assertGreater(renewed, initial)
            self.assertEqual(current, generation)
            sock.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f"))
            self.assertEqual(wire.receive(sock)[10], 0x11)
            self.durable_sender(sock, handle=1)
            sock.sendall(wire.frame(0x16, 2, b"R\x01A"))
            self.assertEqual(wire.receive(sock)[10], 0x16)
            self.assertIsNone(self.sql.execute(query).fetchone())

    def test_durable_target_mixed_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            self.open_session(sock)
            self.durable_sender(sock, name=b"D")
            self.fixed_sender(sock, b"work", handle=1)
            txn = self.coordinator(sock)
            state = b"\0S4\xc0\x0b\x01\xa0\x08" + txn
            for handle, delivery in ((1, 1), (0, 2)):
                fields = bytes([0x52, handle, 0x52, delivery]) + b"\xa0\x01xCBB@" + state
                sock.sendall(wire.frame(0x14, 8, fields, payload=b"\0Su\xa0\x01x"))
                self.assertIn(txn, wire.receive(sock))
            self.sql.execute("UPDATE amqp.durable_targets SET expires=clock_timestamp()-interval '1 second'")
            discharge = b"\0Sw\0S2\xc0\x0b\x01\xa0\x08" + txn
            sock.sendall(wire.frame(0x14, 4, b"R\x02R\x03\xa0\x01bC", payload=discharge))
            self.assertIn(b"amqp:transaction:rollback", wire.receive(sock))
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_durable_target_transaction(self):
        self.target_transaction(None)

    def test_durable_target_exchange_transaction(self):
        self.target_transaction(b"/exchanges/events/send")

    def target_transaction(self, address):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            if address:
                ch.exchange_declare("events", durable=True)
                ch.exchange_declare("children", "fanout", durable=True)
                ch.exchange_bind("children", "events", "send")
                ch.queue_bind("work", "children")
            for change in ("none", "expired", "replaced"):
                with self.subTest(change=change), wire.connect(port) as sock:
                    self.open_session(sock)
                    self.durable_sender(sock, address=address)
                    txn = self.coordinator(sock)
                    state = b"\0S4\xc0\x0b\x01\xa0\x08" + txn
                    sock.sendall(wire.frame(0x14, 8, b"CR\x01\xa0\x01xCBB@" + state, payload=b"\0Su\xa0\x03one"))
                    self.assertIn(txn, wire.receive(sock))
                    self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
                    if change == "expired":
                        self.sql.execute("UPDATE amqp.durable_targets SET expires=clock_timestamp()-interval '1 second'")
                    elif change == "replaced":
                        # Reusing the same name, target, connection and slot
                        # cannot confer authority on the earlier transaction.
                        self.close_dynamic(sock)
                        self.durable_sender(sock, address=address)
                    discharge = b"\0Sw\0S2\xc0\x0b\x01\xa0\x08" + txn
                    sock.sendall(wire.frame(0x14, 4, b"R\x02R\x02\xa0\x01bC", payload=discharge))
                    response = wire.receive(sock)
                    if change == "none":
                        self.assertTrue(response.endswith(b"\0S$E"), response)
                        self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"one")
                    else:
                        self.assertIn(b"amqp:transaction:rollback", response)
                    self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
                    sock.sendall(wire.frame(0x18, 0, b""))
                    self.assertEqual(wire.receive(sock)[10], 0x13)
                    self.assertEqual(wire.receive(sock)[10], 0x18)

    def test_durable_target_exchange_subject(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("events", durable=True)
            ch.queue_declare("work", durable=True)
            for key in ("a", "b"):
                ch.queue_bind("work", "events", key)
            for key in (b"a", b"b"):
                with wire.connect(port) as sock:
                    self.open_session(sock)
                    if key == b"b":
                        self.durable_sender(sock, address=b"/exchanges/events/", error=b"amqp:precondition-failed")
                    self.durable_sender(sock, address=b"/exchanges/events")
                    properties = b"\0Ss\xc0\x07\x04@@@\xa1\x01" + key
                    sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=properties + b"\0Su\xa0\x01x"))
                    self.assertTrue(wire.receive(sock).endswith(b"@A\0S$E"))
                    result, _, body = ch.basic_get("work", auto_ack=True)
                    self.assertEqual((result.routing_key, body), (key.decode(), b"x"))
                    sock.sendall(wire.frame(0x18, 0, b""))
                    self.assertEqual(wire.receive(sock)[10], 0x18)

    def test_durable_target_exchange_restart(self):
        flags = ("--test-mode", "--postgres")
        with broker(binary, *flags) as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.exchange_declare("events", durable=True)
            ch.exchange_declare("relay", durable=True, internal=True)
            ch.exchange_declare("temp", durable=True, auto_delete=True)
            ch.exchange_declare("volatile")
            self.open_session(sock)
            for name in (b"relay", b"temp", b"volatile"):
                self.durable_sender(sock, address=b"/exchanges/" + name, error=b"amqp:precondition-failed")
            self.durable_sender(sock, address=b"/exchanges/events/a%2Fb")
            sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03one"))
            self.assertTrue(wire.receive(sock).endswith(b"@A\0S&E"))
            sock.sendall(wire.frame(0x18, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x18)
        with broker(binary, *flags) as port, connect(port) as c, wire.connect(port) as sock:
            self.open_session(sock)
            for address in (b"/queues/work", b"/exchanges/events", b"/exchanges/events/", b"/exchanges/events/b"):
                self.durable_sender(sock, address=address, error=b"amqp:precondition-failed")
            self.durable_sender(sock, address=b"/exchanges/events/a%2fb")
            ch = c.channel()
            ch.exchange_declare("children", "fanout", durable=True)
            ch.exchange_bind("children", "events", "a/b")
            ch.queue_bind("work", "children")
            sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03two"))
            self.assertTrue(wire.receive(sock).endswith(b"@A\0S$E"))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"two")
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            self.close_dynamic(sock)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.durable_targets").fetchone(), (0,))

    def test_durable_target_restart(self):
        flags = ("--test-mode", "--postgres")
        with broker(binary, *flags) as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.queue_declare("other", durable=True)
            ch.queue_declare("temporary")
            self.open_session(sock)
            self.durable_sender(sock, b"temporary", error=b"amqp:precondition-failed")
            self.durable_sender(sock, b"absent", error=b"amqp:not-found")
            self.durable_sender(sock)
            with wire.connect(port) as other:
                self.open_session(other)
                self.durable_sender(other, error=b"amqp:resource-locked")
            sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03one"))
            self.assertTrue(wire.receive(sock).endswith(b"@A\0S$E"))
            sock.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
            sock.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f"))
            self.assertEqual(wire.receive(sock)[10], 0x11)
            self.durable_sender(sock, handle=2)
            sock.sendall(wire.frame(0x18, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x18)
            self.assertEqual(self.sql.execute("SELECT owner_id FROM amqp.durable_targets").fetchall(), [(None,)])
        with broker(binary, *flags) as port, connect(port) as c, wire.connect(port) as sock:
            self.open_session(sock)
            self.durable_sender(sock, b"other", error=b"amqp:precondition-failed")
            self.durable_sender(sock, second=True, error=b"amqp:precondition-failed")
            self.durable_sender(sock, handle=3)
            sock.sendall(wire.frame(0x14, 4, b"R\x03C\xa0\x01aC", payload=b"\0Su\xa0\x03two"))
            self.assertTrue(wire.receive(sock).endswith(b"@A\0S$E"))
            sock.sendall(wire.frame(0x16, 2, b"R\x03A"))
            self.assertEqual(wire.receive(sock)[10], 0x16)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.durable_targets").fetchone(), (0,))
            ch = c.channel()
            self.assertEqual([ch.basic_get("work", auto_ack=True)[2] for _ in range(2)], [b"one", b"two"])

    def test_durable_target_takeover(self):
        self.target_takeover(None)

    def test_durable_target_exchange_takeover(self):
        self.target_takeover(b"/exchanges/events/send")

    def target_takeover(self, address):
        flags = ("--test-mode", "--postgres")
        with broker(binary, *flags) as first, broker(binary, *flags) as second, connect(first) as c, \
                wire.connect(first) as stale, wire.connect(second) as live:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            if address:
                ch.exchange_declare("events", durable=True)
                ch.queue_bind("work", "events", "send")
            self.open_session(stale)
            self.durable_sender(stale, address=address)
            self.sql.execute("UPDATE amqp.durable_targets SET expires=clock_timestamp()-interval '1 second'")
            self.open_session(live)
            self.durable_sender(live, address=address)
            stale.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03old"))
            self.assertTrue(wire.receive(stale).endswith(b"@A\0S&E"))
            self.assertIn(b"amqp:resource-deleted", wire.receive(stale))
            stale.sendall(wire.frame(0x16, 2, b"CA"))
            live.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03new"))
            self.assertTrue(wire.receive(live).endswith(b"@A\0S$E"))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"new")
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            if address:
                ch.exchange_delete("events")
            else:
                ch.queue_delete("work")
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.durable_targets").fetchone(), (0,))

    def test_durable_target_failed_commit(self):
        self.sql.execute("""
            CREATE FUNCTION amqp.abort_target() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN RAISE EXCEPTION 'rollback target'; END $$;
            CREATE CONSTRAINT TRIGGER fail_target AFTER INSERT ON amqp.durable_targets
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_target()
        """)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            c.channel().queue_declare("work", durable=True)
            self.open_session(sock)
            self.durable_sender(sock, error=b"amqp:resource-limit-exceeded")
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.durable_targets").fetchone(), (0,))
            self.sql.execute("DROP TRIGGER fail_target ON amqp.durable_targets")
            self.durable_sender(sock)
            self.close_dynamic(sock)

    def durable_attach(self, sock, queue=b"work", credentials=b"\0guest\0guest", error=None):
        self.open_session(sock, credentials=credentials)
        policy = b"R\x01\xa3\x05never"
        source = b"\x03\xa1" + bytes([8 + len(queue)]) + b"/queues/" + queue + policy
        fields = b"\xa1\x01ACA@P\x01\0S(\xc0" + bytes([len(source)]) + source
        sock.sendall(wire.frame(0x12, 8, fields + b"@\xc1\x01\0"))
        reply = wire.receive(sock)
        self.assertEqual(reply[10], 0x12)
        if error:
            self.assertNotIn(policy, reply)
            self.assertIn(error, wire.receive(sock))
            sock.sendall(wire.frame(0x16, 2, b"CA"))
        else:
            self.assertIn(policy, reply)
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x03"))

    def test_durable_source_account_and_crash(self):
        flags = self.vhost_setup()
        self.account("set-password", "bob", b"secret")
        self.account("grant-root", "bob")
        alice = b"\0alice\0secret"
        with broker(binary, *flags, observe=True, expected_exit=-9) as (port, _, process):
            with self.account_login(port) as c:
                ch = c.channel()
                ch.queue_declare("work", durable=True)
                ch.queue_declare("temporary")
            with wire.connect(port) as sock:
                self.durable_attach(sock, b"temporary", alice, b"amqp:precondition-failed")
            with wire.connect(port) as sock:
                self.durable_attach(sock, credentials=alice)
                process.kill()
                self.assertEqual(process.wait(timeout=3), -9)
        with broker(binary, *flags) as port:
            with wire.connect(port) as sock:
                self.durable_attach(sock, credentials=b"\0bob\0secret", error=b"amqp:unauthorized-access")
            self.sql.execute("UPDATE amqp.subscriptions SET expires=clock_timestamp()-interval '1 second'")
            with wire.connect(port) as sock:
                self.durable_attach(sock, credentials=alice)
                self.assertEqual(self.sql.execute("""
                    SELECT username FROM amqp.durable_sources d JOIN amqp.users u ON d.account=u.id
                    JOIN amqp.subscriptions s USING(owner_id,token)
                """).fetchall(), [("alice",)])
            with self.account_login(port) as c:
                c.channel().queue_delete("work")
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.durable_sources").fetchone(), (0,))

    def stream_window_attach(self, sock, entries=(), error=None, queue=b"work", opening=True, handle=0, filters=()):
        if opening:
            self.open_session(sock)
        policy = b"R\x02\xa3\x05never"
        source = bytes([8 if filters else 3, 0xa1, 8 + len(queue)]) + b"/queues/" + queue + policy
        if filters:
            data = b"".join(filters)
            source += b"@@@@\xc1" + bytes([1+len(data), 2*len(filters)]) + data
        fields = bytes([0xa1, 1, 65+handle, 0x52, handle]) + b"A@P\x01\0S(\xc0" + bytes([len(source)]) + source
        items = b"".join(b"\xa0\x08" + tag.to_bytes(8, "big") + outcome for tag, outcome in entries)
        sock.sendall(wire.frame(0x12, 8, fields + bytes([0x40, 0xc1, 1+len(items), len(entries)*2]) + items))
        reply = wire.receive(sock)
        self.assertEqual(reply[10], 0x12, reply)
        if error:
            self.assertNotIn(policy, reply)
            self.assertIn(error, wire.receive(sock))
            sock.sendall(wire.frame(0x16, 2, bytes([0x52, handle, 0x41])))
        else:
            self.assertIn(policy, reply)
        return reply

    def stream_window(self):
        return self.sql.execute("SELECT checkpoint,pending FROM amqp.durable_sources").fetchall()

    def stream_accept(self, sock, delivery):
        sock.sendall(wire.frame(0x15, 5, b"AR" + bytes([delivery]) + b"@B\0S$E"))
        self.assertEqual(wire.receive(sock)[10], 0x15)

    def test_receiver_admin_pages(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            c.channel().queue_declare("work", durable=True)
        self.vhost_cmd("list-receivers", "missing", expected=1)
        for args in [("00",), ("00", "1"), ("00", "xx"), ("00"*256, "00"), ("00", "00", "00")]:
            self.vhost_cmd("list-receivers", "/", *args, expected=2)
        self.vhost_cmd("forget-receiver", "/", "1", "9223372036854775808", expected=2)
        self.sql.execute("""
            INSERT INTO amqp.durable_sources(vhost,container,link_name,queue_id,config,owner_id,token)
            SELECT q.vhost,int8send(i/20),int8send(i),q.id,decode('01','hex'),50000,-i
            FROM amqp.queues q CROSS JOIN generate_series(1::bigint,65) i
        """)
        cursor = []
        for start, size in [(1, 32), (33, 32), (65, 1)]:
            page = json.loads(self.vhost_cmd("list-receivers", "/", *cursor))
            self.assertEqual([r["token"] for r in page["receivers"]],
                             [str(-i) for i in range(start, start+size)])
            last = page["receivers"][-1]
            cursor = page["next"]
            if size == 32:
                self.assertEqual(cursor, [last["container_hex"], last["link_hex"]])
                self.vhost_cmd("forget-receiver", "/", last["owner"], last["token"])
            else:
                self.assertIsNone(cursor)

    def test_receiver_admin_work(self):
        def current():
            row, = json.loads(self.vhost_cmd("list-receivers", "/"))["receivers"]
            return row, (row["owner"], row["token"])

        self.vhost_cmd("add-vhost", "blue")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            with wire.connect(port) as sock:
                self.stream_window_attach(sock)
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                ch.basic_publish("", "work", b"pending")
                transfer = wire.receive(sock)
                self.assertTrue(transfer.endswith(b"pending"))
                tag = int.from_bytes(transfer[26:34], "big")
                row, old = current()
                self.assertEqual((row["state"], row["parked"]), ("registered", 0))
                self.vhost_cmd("forget-receiver", "/", *old, expected=1)
                sock.sendall(wire.frame(0x17, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x17)
            with wire.connect(port) as sock:
                self.stream_window_attach(sock, [(tag, b"@")])
                sock.sendall(wire.frame(0x17, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x17)
            row, new = current()
            self.assertNotEqual(old, new)
            self.assertEqual((row["state"], row["parked"], row["parked_bytes"]), ("offline", 1, 7))
            self.assertEqual(json.loads(self.vhost_cmd("list-receivers", "blue"))["receivers"], [])
            self.vhost_cmd("forget-receiver", "blue", *new, expected=1)
            self.sql.execute("UPDATE amqp.outstanding SET provisional=true WHERE epoch=0")
            self.assertEqual(current()[0]["state"], "inconsistent")
            self.vhost_cmd("forget-receiver", "/", *new, expected=1)
            self.sql.execute("UPDATE amqp.outstanding SET provisional=false WHERE epoch=0")
            self.vhost_cmd("forget-receiver", "/", *old, expected=1)
            with self.sql.transaction():
                self.sql.execute("SELECT FROM amqp.durable_sources FOR UPDATE")
                self.vhost_cmd("forget-receiver", "/", *new, expected=1)
            self.sql.execute("""
                CREATE FUNCTION fail_forget() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'rollback'; END $$;
                CREATE CONSTRAINT TRIGGER fail_forget AFTER DELETE ON amqp.durable_sources
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_forget()
            """)
            self.vhost_cmd("forget-receiver", "/", *new, expected=1)
            self.assertEqual(current(), (row, new))
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            self.sql.execute("DROP TRIGGER fail_forget ON amqp.durable_sources")
            self.vhost_cmd("forget-receiver", "/", *new)
            self.vhost_cmd("forget-receiver", "/", *new, expected=1)
            self.assertEqual(self.sql.execute("SELECT ready,ready_bytes,leased FROM amqp.dispatch").fetchone(), (1, 7, 0))
            method, _, body = ch.basic_get("work", auto_ack=True)
            self.assertTrue(method.redelivered)
            self.assertEqual(body, b"pending")
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_receiver_admin_stream(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            with wire.connect(port) as sock:
                self.stream_window_attach(sock)
                ch.basic_publish("", "work", b"sample")
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                self.assertTrue(wire.receive(sock).endswith(b"sample"))
                sock.sendall(wire.frame(0x17, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x17)
            row, = json.loads(self.vhost_cmd("list-receivers", "/"))["receivers"]
            self.assertEqual((row["checkpoint"], row["pending"], row["parked"]), ("1", 1, 0))
            self.vhost_cmd("forget-receiver", "/", row["owner"], row["token"])
            self.assertEqual(self.stream_window(), [])
            self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 1)

    def test_stream_window_disconnect(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            with wire.connect(port) as sock:
                self.stream_window_attach(sock)
                ch.basic_publish("", "work", b"sample")
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                self.assertTrue(wire.receive(sock).endswith(b"sample"))
                sock.sendall(wire.frame(0x16, 1, b"C"))
                self.assertEqual(wire.receive(sock)[10], 0x16)
                self.stream_window_attach(sock, [(0, b"@")], opening=False)
                sock.sendall(wire.frame(0x13, 7, b"R\x01R\x7fCR\x7fCR\x01R\x01"))
                replay = wire.receive(sock)
                self.assertTrue(replay.endswith(b"sample"), replay)
                self.assertEqual(replay[39], 0x41)
            for _ in range(100):
                if not self.sql.execute("SELECT 1 FROM amqp.subscriptions LIMIT 1").fetchone():
                    break
                time.sleep(.02)
            else:
                self.fail("socket loss left a live subscription")
            self.assertEqual(self.stream_window(), [(1, [0])])
            with wire.connect(port) as sock:
                self.stream_window_attach(sock, [(0, b"@"), (0, b"@")], error=b"amqp:not-implemented")
            self.assertEqual(self.stream_window(), [(1, [0])])
            with wire.connect(port) as sock:
                self.stream_window_attach(sock, [(0, b"\0S#\xc0\x04\x02CS\x01")])
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                replay = wire.receive(sock)
                self.assertTrue(replay.endswith(b"sample"), replay)
                self.assertEqual(replay[39], 0x41)
                self.stream_accept(sock, 0)
                self.assertEqual(self.stream_window(), [(1, [])])

    def test_stream_window_crash(self):
        flags = ("--test-mode", "--postgres")
        with broker(binary, *flags, observe=True, expected_exit=-9) as (port, _, process), wire.connect(port) as sock:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
                ch.confirm_delivery()
                self.stream_window_attach(sock)
                for i in range(8):
                    ch.basic_publish("", "work", bytes([i]))
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x08"))
            for _ in range(200):
                if self.stream_window() == [(8, list(range(8)))]:
                    break
                time.sleep(0.01)
            self.assertEqual(self.stream_window(), [(8, list(range(8)))])
            old = self.sql.execute("SELECT owner_id,token FROM amqp.durable_sources").fetchone()
            # No Transfer has been read. The new connection has an empty map.
            process.kill()
            self.assertEqual(process.wait(timeout=3), -9)
        with broker(binary, *flags) as port, wire.connect(port) as sock:
            self.sql.execute("UPDATE amqp.subscriptions SET expires=clock_timestamp()-interval '1 second'")
            self.stream_window_attach(sock)
            self.sql.execute("DELETE FROM amqp.retired WHERE owner_id=%s AND source_token=%s", old)
            self.assertEqual(self.stream_window(), [(8, list(range(8)))])
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x08"))
            for i in range(8):
                delivery = wire.receive(sock)
                self.assertEqual(delivery[26:34], i.to_bytes(8, "big"))
                self.assertEqual(delivery[39], 0x42)
                self.assertEqual(delivery[-1], i)
            sock.sendall(wire.frame(0x15, 5, b"ACR\x07B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.stream_window(), [(8, [])])

    def test_stream_window_retention(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream", "x-max-length-bytes": 2})
            ch.confirm_delivery()
            with wire.connect(port) as sock:
                self.stream_window_attach(sock)
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x02"))
                for payload in (b"a", b"b"):
                    ch.basic_publish("", "work", payload)
                    self.assertTrue(wire.receive(sock).endswith(payload))
                sock.sendall(wire.frame(0x17, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x17)
            ch.basic_publish("", "work", b"c")
            with wire.connect(port) as sock:
                self.stream_window_attach(sock, [(0, b"@"), (1, b"@")])
                self.assertEqual(self.stream_window(), [(2, [1])])
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x02"))
                for pos, payload in ((1, b"b"), (2, b"c")):
                    transfer = wire.receive(sock)
                    self.assertEqual(transfer[26:34], pos.to_bytes(8, "big"))
                    self.assertTrue(transfer.endswith(payload))
                self.assertEqual(self.stream_window(), [(3, [1, 2])])

    def test_stream_window_commit_error(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            with wire.connect(port) as sock:
                self.stream_window_attach(sock)
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                ch.basic_publish("", "work", b"pending")
                self.assertTrue(wire.receive(sock).endswith(b"pending"))
                self.sql.execute("""
                    CREATE FUNCTION amqp.abort_window() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'rollback at commit'; END $$;
                    CREATE CONSTRAINT TRIGGER fail_window AFTER UPDATE ON amqp.durable_sources
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.pending<>NEW.pending)
                    EXECUTE FUNCTION amqp.abort_window()
                """)
                sock.sendall(wire.frame(0x15, 5, b"AC@B\0S$E"))
                reply = wire.receive(sock)
                self.assertEqual(reply[10], 0x16, reply)
                self.assertIn(b"amqp:internal-error", reply)
                self.assertEqual(self.stream_window(), [(1, [0])])
                self.sql.execute("DROP TRIGGER fail_window ON amqp.durable_sources")
            with wire.connect(port) as sock:
                self.stream_window_attach(sock, [(0, b"@")])
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                self.assertTrue(wire.receive(sock).endswith(b"pending"))
                self.stream_accept(sock, 0)
                self.assertEqual(self.stream_window(), [(1, [])])

    def test_work_window_failed_settlement(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-max-priority": 4})
            ch.confirm_delivery()
            with wire.connect(port) as sock:
                self.stream_window_attach(sock)
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                ch.basic_publish("", "work", b"pending", pika.BasicProperties(priority=3))
                original = wire.receive(sock)
                self.assertTrue(original.endswith(b"pending"))
                tag = int.from_bytes(original[26:34],"big")
                self.sql.execute("""
                    CREATE FUNCTION amqp.abort_window() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'rollback at commit'; END $$;
                    CREATE CONSTRAINT TRIGGER fail_window AFTER DELETE ON amqp.outstanding
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.source_owner IS NOT NULL)
                    EXECUTE FUNCTION amqp.abort_window()
                """)
                sock.sendall(wire.frame(0x15, 5, b"AC@B\0S$E"))
                reply = wire.receive(sock)
                self.assertEqual(reply[10], 0x16, reply)
                self.assertIn(b"amqp:internal-error", reply)
                self.assertEqual(self.sql.execute("SELECT delivery,receiver FROM amqp.outstanding").fetchone(), (tag,None))
                self.sql.execute("DROP TRIGGER fail_window ON amqp.outstanding")
            with wire.connect(port) as sock:
                self.stream_window_attach(sock, [(tag, b"\0S#\xc0\x04\x02CS\x01")])
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                replay = wire.receive(sock)
                self.assertEqual(replay[39], 0x41)
                self.assertEqual(replay[40:], original[40:])
                self.stream_accept(sock, 0)
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.outstanding").fetchone(), (0,))

    def test_work_window_recovered_timeout(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-consumer-timeout": 1200})
            with wire.connect(port) as sock:
                self.stream_window_attach(sock)
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                ch.basic_publish("", "work", b"timed")
                original = wire.receive(sock)
                self.assertTrue(original.endswith(b"timed"))
                sock.sendall(wire.frame(0x17, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x17)
            with wire.connect(port) as sock:
                self.stream_window_attach(sock)
                self.assertEqual(self.sql.execute("SELECT deadline_ns-issued_ns FROM amqp.outstanding").fetchone(),
                                 (1200000000,))
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                self.assertTrue(wire.receive(sock).endswith(b"timed"))
                sock.settimeout(4)
                release = wire.receive(sock)
                self.assertEqual(release[10], 0x15)
                self.assertTrue(release.endswith(b"\0S&E"))
                self.assertEqual(self.sql.execute("SELECT source_owner,returns FROM amqp.outstanding").fetchone(), (None,1))
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"timed")

    def test_work_window_crash(self):
        flags = ("--test-mode", "--postgres")
        with broker(binary, *flags, observe=True, expected_exit=-9) as (port, _, process), wire.connect(port) as sock:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work", durable=True, arguments={"x-queue-type": "quorum"})
                ch.confirm_delivery()
                self.stream_window_attach(sock)
                for i in range(8):
                    ch.basic_publish("", "work", bytes([i]))
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x08"))
            for _ in range(200):
                rows = self.sql.execute("""SELECT source_owner,receiver,delivery FROM amqp.outstanding
                                           WHERE source_owner IS NOT NULL ORDER BY delivery""").fetchall()
                if len(rows) == 8:
                    break
                time.sleep(.01)
            self.assertEqual(len(rows), 8)
            process.kill()
            self.assertEqual(process.wait(timeout=3), -9)
        with broker(binary, *flags) as port, wire.connect(port) as sock, connect(port) as c:
            self.sql.execute("UPDATE amqp.dispatch SET lease_until='-infinity'")
            self.assertIsNone(c.channel().basic_get("work", auto_ack=True)[0])
            self.sql.execute("UPDATE amqp.subscriptions SET expires=clock_timestamp()-interval '1 second'")
            self.stream_window_attach(sock)
            self.assertEqual(self.sql.execute("""
                SELECT settled FROM amqp.finish_deliveries(%s,%s,0,true,true,8)
            """, rows[0][:2]).fetchone(), (0,))
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x08"))
            for i, (_, _, tag) in enumerate(rows):
                delivery = wire.receive(sock)
                self.assertEqual(delivery[26:34], tag.to_bytes(8, "big"))
                self.assertEqual(delivery[39], 0x42)
                self.assertEqual(delivery[-1], i)
            sock.sendall(wire.frame(0x15, 5, b"ACR\x07B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased,live_bytes FROM amqp.dispatch").fetchone(), (0,0,0))

    def test_work_window_transactional_settlement(self):
        for settled in (1, 2):
            with self.subTest(settled=settled), broker(binary, "--test-mode", "--postgres") as port, \
                    connect(port) as c, wire.connect(port) as sock:
                ch = c.channel()
                ch.queue_declare("work", durable=True)
                ch.confirm_delivery()
                self.stream_window_attach(sock)
                txn = self.coordinator(sock)
                self.acquire_credit(sock, txn, credit=2)
                for body in (b"one", b"two"):
                    ch.basic_publish("", "work", body)
                    self.assertTrue(wire.receive(sock).endswith(body))
                state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
                sock.sendall(wire.frame(0x15, 5, b"ACR" + bytes([settled-1]) + b"B" + state))
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.outstanding WHERE provisional").fetchone(),(2,))
                self.discharge_acquisition(sock, txn, False)
                for _ in range(settled):
                    self.assertEqual(wire.receive(sock)[10], 0x15)
                self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                self.assertEqual(self.sql.execute("SELECT count(*),count(*) FILTER(WHERE provisional) FROM amqp.outstanding").fetchone(),
                                 (2-settled,0))
                if settled == 1:
                    self.stream_accept(sock, 1)
                self.close_dynamic(sock)
                ch.queue_delete("work")

    def test_work_window_transaction(self):
        for abort in (True, False):
            with self.subTest(abort=abort), broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work", durable=True)
                ch.confirm_delivery()
                with wire.connect(port) as sock:
                    self.stream_window_attach(sock)
                    txn = self.coordinator(sock)
                    self.acquire_credit(sock, txn, credit=1)
                    ch.basic_publish("", "work", b"event")
                    transfer = wire.receive(sock)
                    self.assertIn(b"\0S4\xc0\x0b\x01\xa0\x08"+txn, transfer)
                    tag = int.from_bytes(transfer[26:34], "big")
                    self.assertEqual(self.sql.execute("SELECT provisional FROM amqp.outstanding").fetchone(), (True,))
                    self.discharge_acquisition(sock, txn, abort)
                    if abort:
                        self.assertTrue(wire.receive(sock).endswith(b"\0S&E"))
                    self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                    self.assertEqual(wire.receive(sock)[10], 0x13)
                    self.assertEqual(self.sql.execute("SELECT provisional FROM amqp.outstanding").fetchone(), (False,))
                    sock.sendall(wire.frame(0x17, 0, b""))
                    self.assertEqual(wire.receive(sock)[10], 0x17)
                # End can retain an idle terminus until transport cleanup.
                for _ in range(100):
                    if not self.sql.execute("SELECT FROM amqp.subscriptions LIMIT 1").fetchall():
                        break
                    time.sleep(.02)
                else:
                    self.fail("source lease not released")
                with wire.connect(port) as sock:
                    self.stream_window_attach(sock, [(tag, b"@")])
                    sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                    replay = wire.receive(sock)
                    self.assertTrue(replay.endswith(b"event"), replay)
                    self.assertEqual(replay[39], 0x42 if abort else 0x41)
                    self.assertEqual(replay[26:34] == transfer[26:34], not abort)
                    self.stream_accept(sock, 0)
                    self.close_dynamic(sock)
                ch.queue_delete("work")

    def test_work_window_restart(self):
        counts = "SELECT ready,leased FROM amqp.dispatch"
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            tags = []
            with wire.connect(port) as sock:
                self.stream_window_attach(sock)
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x03"))
                for body in (b"zero", b"one", b"two"):
                    ch.basic_publish("", "work", body)
                    transfer = wire.receive(sock)
                    self.assertEqual(transfer[10], 0x14, transfer)
                    self.assertEqual(transfer[24:26], b"\xa0\x08")
                    self.assertNotIn(b"x-stream-offset", transfer)
                    self.assertTrue(transfer.endswith(body), transfer)
                    tags.append(int.from_bytes(transfer[26:34], "big"))
                self.assertEqual(len(set(tags)), 3)
                self.stream_accept(sock, 1)
                with wire.connect(port) as other:
                    self.stream_window_attach(other, error=b"amqp:resource-locked")
                sock.sendall(wire.frame(0x17, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x17)
            self.assertEqual(self.sql.execute(counts).fetchone(), (0, 0))
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            ch.basic_publish("", "work", b"other")
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"other")
            ch.basic_publish("", "work", b"next")
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, connect(port) as c:
            reply = self.stream_window_attach(sock, [(tags[2], b"@"), (tags[0], b"\0S$E")])
            self.assertIn(b"\xc1\x17\x04", reply)
            self.assertEqual(self.sql.execute(counts).fetchone(), (1, 2))
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x03"))
            terminal = wire.receive(sock)
            self.assertTrue(terminal.endswith(b"\xa0\x08"+tags[0].to_bytes(8,"big")+b"CAB@\0S$EA"), terminal)
            replay = wire.receive(sock)
            self.assertEqual(replay[39], 0x41)
            self.assertEqual(replay[26:34], tags[2].to_bytes(8,"big"))
            self.assertTrue(replay.endswith(b"two"), replay)
            self.assertNotIn(b"x-stream-offset", replay)
            fresh = wire.receive(sock)
            self.assertEqual(fresh[39], 0x42)
            self.assertTrue(fresh.endswith(b"next"), fresh)
            self.stream_accept(sock, 1)
            self.close_dynamic(sock)
            self.assertEqual(self.stream_window(), [])
            self.assertEqual(c.channel().basic_get("work", auto_ack=True)[2], b"next")

    def test_stream_window_restart(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.queue_declare("classic", durable=False)
            ch.confirm_delivery()
            with wire.connect(port) as other:
                self.stream_window_attach(other, error=b"amqp:precondition-failed", queue=b"classic")
            self.stream_window_attach(sock)
            self.assertEqual(self.stream_window(), [(0, [])])
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x03"))
            for i, body in enumerate((b"zero", b"one", b"two")):
                ch.basic_publish("", "work", body)
                transfer = wire.receive(sock)
                self.assertEqual(transfer[24:34], b"\xa0\x08" + i.to_bytes(8, "big"), transfer)
                self.assertTrue(transfer.endswith(body))
            self.assertEqual(self.stream_window(), [(3, [0, 1, 2])])
            self.stream_accept(sock, 2)
            self.assertEqual(self.stream_window(), [(3, [0, 1])])
            with wire.connect(port) as other:
                self.stream_window_attach(other, error=b"amqp:resource-locked")
            sock.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
            self.assertEqual(self.stream_window(), [(3, [0, 1])])
            ch.basic_publish("", "work", b"next")
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            attach = self.stream_window_attach(sock, [(2, b"@"), (1, b"@"), (0, b"\0S$E")])
            self.assertIn(b"\xc1\x17\x04", attach)
            self.assertEqual(self.stream_window(), [(3, [0, 1])])
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x03"))
            terminal = wire.receive(sock)
            self.assertTrue(terminal.endswith(b"\xa0\x08"+bytes(8)+b"CAB@\0S$EA"), terminal)
            replay = wire.receive(sock)
            self.assertEqual(replay[39], 0x41)
            self.assertTrue(replay.endswith(b"one"))
            fresh = wire.receive(sock)
            self.assertEqual(fresh[39], 0x42)
            self.assertTrue(fresh.endswith(b"next"), fresh)
            self.assertEqual(self.stream_window(), [(4, [1, 3])])
            self.stream_accept(sock, 1)
            self.stream_accept(sock, 2)
            self.assertEqual(self.stream_window(), [(4, [])])
            self.close_dynamic(sock)
            self.assertEqual(self.stream_window(), [])

    def test_durable_source_restart(self):
        def checkpoint():
            return self.sql.execute("SELECT checkpoint FROM amqp.durable_sources").fetchone()

        def accept(sock, tag):
            sock.sendall(wire.frame(0x15, 5, b"AR" + bytes([tag]) + b"@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.queue_declare("other", durable=True)
            ch.confirm_delivery()
            self.durable_attach(sock)
            self.assertEqual(checkpoint(), (0,))
            for body in (b"zero", b"one", b"two"):
                ch.basic_publish("", "work", body)
                self.assertTrue(wire.receive(sock).endswith(body))
            accept(sock, 2)
            self.assertEqual(checkpoint(), (0,))
            accept(sock, 0)
            self.assertEqual(checkpoint(), (1,))
            with wire.connect(port) as duplicate:
                self.durable_attach(duplicate, error=b"amqp:resource-locked")
            sock.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
            self.assertEqual(checkpoint(), (1,))
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            with wire.connect(port) as changed:
                self.durable_attach(changed, b"other", error=b"amqp:precondition-failed")
            self.durable_attach(sock)
            for body in (b"one", b"two"):
                self.assertTrue(wire.receive(sock).endswith(body))
            accept(sock, 0)
            accept(sock, 1)
            self.assertEqual(checkpoint(), (3,))
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            self.assertEqual(wire.receive(sock)[10], 0x16)
            self.assertIsNone(checkpoint())

    def fixed_sender(self, sock, address, handle=0, channel=0, count=0, expiry=b"", resume=False,
                     second=False, refused=False, unsettled=None):
        target = bytes([0xa1, len(address)]) + address
        if expiry:
            target += b"@\xa3" + bytes([len(expiry)]) + expiry
        fields = b"\xa1\x01PR" + bytes([handle]) + b"B@P" + bytes([int(second)]) + b"@"
        fields += b"\0S)\xc0" + bytes([len(target) + 1, 3 if expiry else 1]) + target
        if unsettled is None:
            unsettled = b"\xc1\x01\0" if resume else b"@"
        fields += unsettled + b"@p" + count.to_bytes(4, "big")
        sock.sendall(wire.frame(0x12, 10, fields, channel=channel))
        reply = wire.receive(sock)
        self.assertEqual(reply[10], 0x12)
        if refused:
            self.assertIn(b"amqp:precondition-failed", wire.receive(sock))
            return
        self.assertIn(address, reply)
        if expiry:
            self.assertIn(expiry, reply)
        if resume:
            self.assertIn(b"\xc1\x01\0@@\x80", reply)
        flow = wire.receive(sock)
        self.assertEqual(flow[10], 0x13)
        self.assertEqual(flow[-7:], b"p" + count.to_bytes(4, "big") + b"R\x08")
        return reply

    def test_unsettled_publisher(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            ch.exchange_declare("events", "direct")
            for exchange in (False, True):
                with self.subTest(exchange=exchange), wire.connect(port) as sock:
                    self.open_session(sock)
                    address = b"/exchanges/events/key" if exchange else b"/queues/work"
                    expiry = b"connection-close" if exchange else b""
                    outcome = b"@B\0S&E" if exchange else b"@B\0S$E"
                    self.fixed_sender(sock, address, expiry=expiry, second=True)
                    sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03one"))
                    self.assertTrue(wire.receive(sock).endswith(outcome))
                    if exchange:
                        sock.sendall(wire.frame(0x17, 0, b""))
                        self.assertEqual(wire.receive(sock)[10], 0x17)
                        ch.queue_bind("work", "events", "key")
                        sock.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f"))
                        self.assertEqual(wire.receive(sock)[10], 0x11)
                    else:
                        sock.sendall(wire.frame(0x16, 2, b"CB"))
                        self.assertEqual(wire.receive(sock)[-1], 0x42)
                    reply = self.fixed_sender(sock, address, 1, expiry=expiry, second=True,
                                              unsettled=b"\xc1\x09\x04\xa0\x01t@\xa0\x01z@")
                    self.assertIn(b"\xa0\x01t" + outcome[2:], reply)
                    self.assertNotIn(b"\xa0\x01z", reply)
                    if exchange:
                        sock.sendall(wire.frame(0x14, 9, b"R\x01R\x01\xa0\x01tC@A@@A", payload=b"\0Su"))
                        self.assertEqual(wire.receive(sock)[10], 0x13)
                        sock.sendall(wire.frame(0x14, 1, b"R\x01", payload=b"\xa0\x03one"))
                    else:
                        sock.sendall(wire.frame(0x14, 9, b"R\x01R\x01\xa0\x01tC@@@@A"))
                    self.assertTrue(wire.receive(sock).endswith(outcome))
                    sock.sendall(wire.frame(0x15, 4, b"BC@A") + wire.frame(0x15, 4, b"BR\x01@A"))
                    self.assertEqual(wire.receive(sock)[-2:], b"R\x08")
                    sock.sendall(wire.frame(0x14, 4, b"R\x01R\x02\xa0\x01tC", payload=b"\0Su\xa0\x03two"))
                    self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
                    if not exchange:
                        self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"one")
                    self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"two")
                    self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_unsettled_publisher_buffer_pressure(self):
        with broker(binary, "--test-mode", "--postgres", "--message-buffers", "2") as port, \
                connect(port) as c, wire.connect(port) as a, wire.connect(port) as b, wire.connect(port) as fresh:
            ch = c.channel()
            ch.queue_declare("work")
            self.open_session(fresh)
            self.fixed_sender(fresh, b"work")
            for sock in (a, b):
                self.open_session(sock)
                self.fixed_sender(sock, b"work", second=True)
                sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03one"))
                self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
                sock.sendall(wire.frame(0x16, 2, b"CB"))
                self.assertEqual(wire.receive(sock)[-1], 0x42)
                self.fixed_sender(sock, b"work", 1, second=True, unsettled=b"\xc1\x05\x02\xa0\x01t@")
                sock.sendall(wire.frame(0x14, 9, b"R\x01R\x01\xa0\x01tC@A@@A", payload=b"\0Su"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
            # Both replays are incomplete. A third publisher still has room
            # to assemble a new message and get its committed outcome.
            fresh.sendall(wire.frame(0x14, 6, b"CC\xa0\x01xC@A", payload=b"\0Su"))
            self.assertEqual(wire.receive(fresh)[10], 0x13)
            fresh.sendall(wire.frame(0x14, 1, b"C", payload=b"\xa0\x03two"))
            self.assertTrue(wire.receive(fresh).endswith(b"@A\0S$E"))
            for sock in (a, b):
                sock.sendall(wire.frame(0x14, 1, b"R\x01", payload=b"\xa0\x03one"))
                self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
            self.assertEqual([ch.basic_get("work", auto_ack=True)[2] for _ in range(3)], [b"one", b"one", b"two"])
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_unsettled_publisher_sender_only(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            with wire.connect(port) as sock:
                self.open_session(sock)
                self.fixed_sender(sock, b"work", second=True)
                sock.sendall(wire.frame(0x16, 2, b"CB"))
                self.assertEqual(wire.receive(sock)[-1], 0x42)
                reply = self.fixed_sender(sock, b"work", 1, second=True, unsettled=b"\xc1\x05\x02\xa0\x01t@")
                self.assertIn(b"\xc1\x01\0@@\x80", reply)
                sock.sendall(wire.frame(0x14, 9, b"R\x01C\xa0\x01tC@@@@A", payload=b"\0Su\xa0\x03old"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                sock.sendall(wire.frame(0x14, 4, b"R\x01R\x01\xa0\x01tC", payload=b"\0Su\xa0\x03new"))
                self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"new")
                self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_unsettled_publisher_conflicts(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            c.channel().queue_declare("work")
            for unsettled in (b"@", b"\xc1\x08\x02\xa0\x01t\0S&E", b"\xc1\x09\x04\xa0\x01t@\xa0\x01t@"):
                with self.subTest(unsettled=unsettled), wire.connect(port) as sock:
                    self.open_session(sock)
                    self.fixed_sender(sock, b"work", second=True)
                    sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03one"))
                    self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
                    sock.sendall(wire.frame(0x16, 2, b"CB"))
                    self.assertEqual(wire.receive(sock)[-1], 0x42)
                    self.fixed_sender(sock, b"work", 1, second=True, refused=True, unsettled=unsettled)

    def test_suspend_fixed_sender(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            ch.exchange_declare("events", "direct")
            ch.queue_bind("work", "events", "key")
            for address in (b"/queues/work", b"work", b"/exchanges/events/key"):
                with self.subTest(address=address), wire.connect(port) as sock:
                    self.open_session(sock)
                    self.fixed_sender(sock, address)
                    sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03one"))
                    self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                    sock.sendall(wire.frame(0x16, 1, b"C"))
                    self.assertEqual(wire.receive(sock)[-1], 0x42)
                    sock.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f", channel=3))
                    self.assertEqual(wire.receive(sock)[10], 0x11)
                    self.fixed_sender(sock, address, 7, 3, 42, resume=True)
                    sock.sendall(wire.frame(0x17, 0, b""))
                    self.assertEqual(wire.receive(sock)[10], 0x17)
                    sock.sendall(wire.frame(0x14, 4, b"R\x07C\xa0\x01tC", channel=3, payload=b"\0Su\xa0\x03two"))
                    self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                    sock.sendall(wire.frame(0x16, 2, b"R\x07A", channel=3))
                    self.assertEqual(wire.receive(sock)[-1], 0x41)
                    self.assertEqual([ch.basic_get("work", auto_ack=True)[2] for _ in range(2)], [b"one", b"two"])

    def test_suspend_fixed_sender_replaced_target(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            for exchange in (False, True):
                with self.subTest(exchange=exchange), wire.connect(port) as sock:
                    address = b"/exchanges/events/key" if exchange else b"/queues/work"
                    ch.queue_declare("work")
                    if exchange:
                        ch.exchange_declare("events", "direct")
                    self.open_session(sock)
                    self.fixed_sender(sock, address, expiry=b"connection-close")
                    sock.sendall(wire.frame(0x17, 0, b""))
                    self.assertEqual(wire.receive(sock)[10], 0x17)
                    if exchange:
                        ch.exchange_delete("events")
                        ch.exchange_declare("events", "direct")
                        ch.queue_bind("work", "events", "key")
                    else:
                        ch.queue_delete("work")
                        ch.queue_declare("work")
                    sock.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f"))
                    self.assertEqual(wire.receive(sock)[10], 0x11)
                    self.fixed_sender(sock, address, 1, expiry=b"connection-close", resume=True)
                    sock.sendall(wire.frame(0x14, 4, b"R\x01C\xa0\x01tC", payload=b"\0Su\xa0\x03old"))
                    self.assertTrue(wire.receive(sock).endswith(b"\0S&E"))
                    self.assertIn(b"amqp:resource-deleted", wire.receive(sock))
                    self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_suspend_fixed_sender_partial(self):
        with broker(binary, "--test-mode", "--postgres", "--message-buffers", "2") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            with wire.connect(port) as sock:
                self.open_session(sock)
                self.fixed_sender(sock, b"/queues/work")
                sock.sendall(wire.frame(0x14, 6, b"CC\xa0\x01tC@A", payload=b"\0Su"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                sock.sendall(wire.frame(0x16, 2, b"CB"))
                self.assertEqual(wire.receive(sock)[-1], 0x41)
                self.fixed_sender(sock, b"/queues/work")
                sock.sendall(wire.frame(0x14, 4, b"CR\x01\xa0\x01tC", payload=b"\0Su\xa0\x03new"))
                self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"new")
                self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_suspend_fixed_sender_permissions(self):
        self.account("set-password", "alice", b"secret")
        self.permissions("^(in|out)$", "^in$", "^in$")
        with broker(binary, "--accounts", "--postgres", "--max-connections", "8") as port:
            with self.account_login(port) as c, wire.connect(port) as sock:
                ch = c.channel()
                ch.queue_declare("in")
                ch.queue_declare("out")
                self.open_session(sock, credentials=b"\0alice\0secret")
                self.fixed_sender(sock, b"/queues/in")
                sock.sendall(wire.frame(0x16, 2, b"CB"))
                self.assertEqual(wire.receive(sock)[-1], 0x42)
                self.fixed_sender(sock, b"/queues/out", 1, resume=True, refused=True)
                sock.sendall(wire.frame(0x16, 2, b"R\x01A"))
                self.fixed_sender(sock, b"/queues/in")
                sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x02ok"))
                self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                self.assertEqual(ch.basic_get("in", auto_ack=True)[2], b"ok")
                self.assertEqual(self.sql.execute("SELECT sum(ready) FROM amqp.dispatch").fetchone(), (0,))

    def test_suspend_fixed_sender_conflict(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            self.open_session(sock)
            self.fixed_sender(sock, b"/queues/work")
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.fixed_sender(sock, b"other", 1, resume=True, refused=True)
            sock.sendall(wire.frame(0x16, 2, b"R\x01A"))
            self.fixed_sender(sock, b"/queues/work", expiry=b"link-detach")
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x41)
            self.fixed_sender(sock, b"/queues/work", expiry=b"link-detach", second=True)
            sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03one"))
            self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x41)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"one")
            self.assertIsNone(self.sql.execute("SELECT 1 FROM amqp.queues WHERE name='other'").fetchone())

    def test_suspend_connection_expiry(self):
        flags = self.vhost_setup()
        self.vhost_cmd("set-user-max-channels", "alice", "2")
        with broker(binary, *flags) as port, self.account_login(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock, credentials=b"\0alice\0secret")
            expiry = b"@\xa3\x10connection-close"
            fields = b"\xa1\x01ACA@@" + b"\0S(\xc0\x22\x03\xa1\x0c/queues/work" + expiry
            attach = wire.frame(0x12, 6, fields)
            sock.sendall(attach)
            self.assertIn(expiry, wire.receive(sock))
            query = "SELECT owner_id,token,channel FROM amqp.subscriptions"
            original = self.sql.execute(query).fetchall()
            self.assertEqual(len(original), 1)
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
            for _ in range(2):
                sock.sendall(wire.frame(0x17, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x17)
                self.assertEqual(self.sql.execute(query).fetchall(), original)
                self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (1,))
                sock.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f"))
                self.assertEqual(wire.receive(sock)[10], 0x11)
                self.assertEqual(self.sql.execute("SELECT channel_count FROM amqp.users").fetchone(), (2,))
            ch.basic_publish("", "work", b"resumed")
            sock.sendall(attach)
            reply = wire.receive(sock)
            self.assertIn(expiry, reply)
            self.assertTrue(reply.endswith(b"\xc1\x01\0@C"))
            self.assertEqual(self.sql.execute(query).fetchall(), original)
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
            self.assertTrue(wire.receive(sock).endswith(b"resumed"))
            # A delivery ID still belongs to this session. End requeues it.
            sock.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
            self.assertEqual(self.sql.execute(query).fetchall(), [])
            method, _, body = ch.basic_get("work", auto_ack=True)
            self.assertTrue(method.redelivered)
            self.assertEqual(body, b"resumed")

    def test_suspend_move_session(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=3)
            sock.sendall(wire.frame(0x11, 4, b"@CR\x7fR\x7f", channel=3))
            self.assertEqual(wire.receive(sock)[6:8], b"\0\x01")

            def locked(tags):
                reply = self.resume_source(sock, 0, tags, session=3)
                self.assertEqual(reply[6:8], b"\0\x01")
                self.assertIn(b"amqp:resource-locked", wire.receive(sock))
                sock.sendall(wire.frame(0x16, 2, b"CA", channel=3))
                self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 1)

            locked([])
            ch.basic_publish("", "work", b"before")
            self.assertTrue(wire.receive(sock).endswith(b"before"))
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            locked([0])
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 1))
            sock.sendall(wire.frame(0x15, 5, b"AC@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            ch.basic_publish("", "work", b"after")
            reply = self.resume_source(sock, 1, [], session=3)
            self.assertEqual(reply[6:8], b"\0\x01")
            self.assertTrue(reply.endswith(b"\xc1\x01\0@p\0\0\0\x01"))
            sock.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
            self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 1)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 0))
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fR\x01R\x01R\x01", channel=3))
            transfer = wire.receive(sock)
            self.assertEqual(transfer[6:8], b"\0\x01")
            self.assertTrue(transfer.endswith(b"after"))
            # The destination session starts its own delivery ID sequence.
            sock.sendall(wire.frame(0x15, 5, b"AC@B\0S$E", channel=3))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_directional_handles(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            self.open_session(sock)
            sock.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
            sock.sendall(wire.frame(0x11, 5, b"@CR\x7fR\x7fR\x01"))
            self.assertEqual(wire.receive(sock)[10], 0x11)

            def endpoint(code, local, offset=14):
                reply = wire.receive(sock)
                self.assertEqual(reply[10], code)
                self.assertEqual(reply[offset:offset+5], b"p" + local.to_bytes(4, "big"))
                return reply

            def attach_source(remote):
                source = b"\0S(\xc0\x0f\x01\xa1\x0c/queues/work"
                sock.sendall(wire.frame(0x12, 6, b"\xa1\x01SR" + bytes([remote]) + b"A@@" + source))
                endpoint(0x12, 0, 17)

            # The publisher's input handle 0 collides with the source's output handle 0.
            attach_source(7)
            target = b"\0S)\xc0\x0f\x01\xa1\x0c/queues/work"
            sock.sendall(wire.frame(0x12, 10, b"\xa1\x01PCB@@@" + target + b"@@C"))
            endpoint(0x12, 1, 17)
            endpoint(0x13, 1, 24)
            sock.sendall(wire.frame(0x16, 2, b"R\x07B"))
            self.assertEqual(endpoint(0x16, 0)[-1], 0x42)
            attach_source(6)
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fR\x06CR\x01"))
            sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x04work"))
            self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
            self.assertTrue(endpoint(0x14, 0).endswith(b"work"))
            sock.sendall(wire.frame(0x15, 5, b"AC@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            sock.sendall(wire.frame(0x16, 2, b"CA") + wire.frame(0x16, 2, b"R\x06A"))
            endpoint(0x16, 1)
            endpoint(0x16, 0)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_sparse_unknown_handle(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"leased")
            self.assertTrue(wire.receive(sock).endswith(b"leased"))
            sock.sendall(wire.frame(0x16, 2, b"p\xff\xff\xff\xffA"))
            end = wire.receive(sock)
            self.assertEqual(end[10], 0x17)
            self.assertTrue(end.endswith(b"amqp:session:unattached-handle"))
            sock.sendall(wire.frame(0x17, 0, b"") + wire.frame(0x11, 4, b"@CCC"))
            begin = wire.receive(sock)
            self.assertEqual(begin[10], 0x11)
            self.assertTrue(begin.endswith(b"p\xff\xff\xff\xff"))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"leased")

    def test_suspend_resume_receiver(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=3)
            for i in range(3):
                ch.basic_publish("", "work", bytes([i]))
            self.assertEqual([wire.receive(sock)[-1] for _ in range(3)], [0, 1, 2])
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            # Session dispositions remain meaningful after the handle is gone.
            sock.sendall(wire.frame(0x15, 5, b"A\x52\x01@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 2))
            reply = self.resume_source(sock, 1, [2, 0])
            self.assertTrue(reply.endswith(b"\xc1\x0f\x04\xa0\x04\0\0\0\0@\xa0\x04\0\0\0\x02@@\x70\0\0\0\x03"))
            self.resume_credit(sock, 3, 3, 2)
            for delivery, tag in ((3, 0), (4, 2)):
                replay = wire.receive(sock)
                self.assertEqual(replay[10], 0x14, replay)
                self.assertEqual(replay[20:24], delivery.to_bytes(4, "big"))
                self.assertEqual(replay[26:30], tag.to_bytes(4, "big"))
                self.assertEqual(replay[35], 0x41)
                self.assertEqual(replay[-1], tag)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 2))
            sock.sendall(wire.frame(0x15, 5, b"AR\x03R\x04B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            ch.basic_publish("", "work", b"four")
            self.resume_credit(sock, 5, 5, 1)
            self.assertTrue(wire.receive(sock).endswith(b"four"))
            sock.sendall(wire.frame(0x16, 2, b"\x52\x01A"))
            self.assertEqual(wire.receive(sock)[-1], 0x41)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 0))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"four")

    def test_suspend_replay_full_window(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=8)
            for i in range(9):
                ch.basic_publish("", "work", bytes([i]))
            original = [wire.receive(sock) for _ in range(8)]
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, range(7, -1, -1))
            self.resume_credit(sock, 8, 8, 9)
            for tag, payload in enumerate(original):
                replay = wire.receive(sock)
                self.assertEqual(replay[20:24], (tag+8).to_bytes(4, "big"))
                self.assertEqual(replay[26:30], tag.to_bytes(4, "big"))
                self.assertEqual(replay[36:], payload[33:])
            counts = "SELECT ready,leased FROM amqp.dispatch"
            self.assertEqual(self.sql.execute(counts).fetchone(), (1, 8))
            sock.sendall(wire.frame(0x15, 5, b"AR\x08R\x0fB\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            last = wire.receive(sock)
            self.assertEqual(last[20:24], (16).to_bytes(4, "big"))
            self.assertEqual(last[26:30], (16).to_bytes(4, "big"))
            self.assertEqual(last[-1], 8)
            self.assertEqual(self.sql.execute(counts).fetchone(), (0, 1))

    def test_suspend_replay_mixed_map(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=2)
            for body in (b"repeat", b"accepted"):
                ch.basic_publish("", "work", body)
                self.assertTrue(wire.receive(sock).endswith(body))
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, [0, 1], outcomes={1: b"\0S$E"})
            self.resume_credit(sock, 2, 2, 2)
            self.assertTrue(wire.receive(sock).endswith(b"CAB@\0S$EA"))
            payload = wire.receive(sock)
            self.assertTrue(payload.endswith(b"repeat"))
            self.assertEqual(payload[20:24], (3).to_bytes(4, "big"))
            sock.sendall(wire.frame(0x16, 1, b"R\x01"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, [0], outcomes={0: b"\0S$E"})
            self.resume_credit(sock, 4, 4, 1)
            final = wire.receive(sock)
            self.assertEqual(final[26:30], bytes(4))
            self.assertTrue(final.endswith(b"CAB@\0S$EA"))
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_suspend_replay_modified_copy(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=2)
            ch.basic_publish("", "work", b"body", pika.BasicProperties(headers={"traceparent": "trace"}))
            self.assertTrue(wire.receive(sock).endswith(b"body"))
            sock.sendall(wire.frame(0x15, 5, b"AC@B" + self.modified_annotations(failed=True)))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            modified = wire.receive(sock)
            self.assertIn(b"west", modified)
            self.assertIn(b"traceparent", modified)
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, [1])
            self.resume_credit(sock, 2, 2, 1)
            replay = wire.receive(sock)
            self.assertEqual(replay[36:], modified[33:])
            sock.sendall(wire.frame(0x15, 5, b"AR\x02@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_suspend_replay_expired_claim(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"stale")
            self.assertTrue(wire.receive(sock).endswith(b"stale"))
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, [0])
            self.sql.execute("UPDATE amqp.outstanding SET expires=clock_timestamp()-interval '1 second'")
            self.resume_credit(sock, 1, 1, 1)
            reply = wire.receive(sock)
            self.assertEqual(reply[10], 0x16, reply)
            self.assertIn(b"amqp:resource-deleted", reply)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"stale")

    def test_suspend_replay_twice(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"saved", pika.BasicProperties(headers={"app": "metadata"}))
            original = wire.receive(sock)
            self.assertTrue(original.endswith(b"saved"))
            query = "SELECT receiver,tag,delivery,deadline_ns FROM amqp.outstanding WHERE delivery IS NOT NULL"
            claim = self.sql.execute(query).fetchall()
            self.assertEqual(len(claim), 1)
            for i in (1, 2):
                sock.sendall(wire.frame(0x16, 1, bytes([0x52, i - 1])))
                self.assertEqual(wire.receive(sock)[-1], 0x42)
                reply = self.resume_source(sock, 1, [0])
                self.assertIn(b"\xa0\x04\0\0\0\0@", reply)
                self.resume_credit(sock, i, i, 1)
                replay = wire.receive(sock)
                self.assertEqual(replay[20:24], i.to_bytes(4, "big"))
                self.assertEqual(replay[26:30], b"\0\0\0\0")
                self.assertEqual(replay[35], 0x41)
                self.assertEqual(replay[36:], original[33:])
                self.assertEqual(self.sql.execute(query).fetchall(), claim)
            # Ignore a stale range while leaving the current ID live.
            sock.sendall(wire.frame(0x15, 5, b"ACR\x01A\0S$E") + wire.frame(0x13, 10, b"R\x03R\x7fCR\x7f@@@@@A"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual(self.sql.execute(query).fetchall(), claim)
            sock.sendall(wire.frame(0x15, 5, b"AR\x02@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute(query).fetchall(), [])

    def test_suspend_replay_fragments(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, second=True)
            body = bytes(range(200)) * 3
            ch.basic_publish("", "work", body)
            original = wire.receive(sock)[33:] + wire.receive(sock)[24:]
            self.assertTrue(original.endswith(body))
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, [0], second=True)
            self.resume_credit(sock, 2, 1, 1, window=1)
            first = wire.receive(sock)
            self.assertEqual(first[32:36], b"A@@A")
            sock.sendall(wire.frame(0x15, 5, b"AR\x01@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))
            sock.sendall(wire.frame(0x13, 4, b"R\x03R\x01CR\x7f"))
            last = wire.receive(sock)
            self.assertEqual(last[23], 0x42)
            self.assertEqual(first[36:] + last[24:], original)

    def test_suspend_replay_fragment_deadline(self):
        with broker(binary, "--test-mode", "--postgres", "--consumer-timeout-ms", "2500") as port, \
                connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, credit=3)
            for body in (b"first", b"older"):
                ch.basic_publish("", "work", body)
                self.assertTrue(wire.receive(sock).endswith(body))
            sock.sendall(wire.frame(0x15, 5, b"AC@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            # Slot zero is reused. Its new deadline is later than slot one's.
            c.sleep(0.5)
            large = b"fragment" * 80
            ch.basic_publish("", "work", large)
            self.assertTrue((wire.receive(sock)[33:] + wire.receive(sock)[24:]).endswith(large))
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, [1, 2])
            self.resume_credit(sock, 4, 3, 1, window=1)
            first = wire.receive(sock)
            self.assertEqual(first[26:30], (2).to_bytes(4, "big"))
            self.assertEqual(first[32:36], b"A@@A")
            c.sleep(1.3)  # Keep the publisher heartbeat running while the receiver stalls.
            sock.settimeout(5)
            reply = wire.receive(sock)
            self.assertEqual(reply[10], 0x16, reply)
            self.assertIn(b"amqp:resource-limit-exceeded", reply)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (2, 0))

    def test_suspend_replay_stream_retention(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream", "x-max-length-bytes": 1})
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"a")
            self.assertTrue(wire.receive(sock).endswith(b"a"))
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            ch.basic_publish("", "work", b"b")
            self.resume_source(sock, 1, [0])
            self.resume_credit(sock, 1, 1, 1)
            reply = wire.receive(sock)
            self.assertEqual(reply[10], 0x16, reply)
            self.assertIn(b"amqp:resource-deleted", reply)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.retired").fetchone(), (0,))

    def test_suspend_terminal_receiver(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=8, second=True)
            for i in range(8):
                ch.basic_publish("", "work", bytes([i]))
            self.assertEqual([wire.receive(sock)[-1] for _ in range(8)], list(range(8)))
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            states = [b"\0S$E", b"\0S%E", b"\0S&E", b"\0S\x27\xc0\x03\x02AA"] + [b"\0S$E"] * 4
            reply = self.resume_source(sock, 1, range(7, -1, -1), outcomes=dict(enumerate(states)), second=True)
            self.assertIn(b"\xc1\x39\x10", reply)
            counts = "SELECT ready,leased FROM amqp.dispatch"
            self.assertEqual(self.sql.execute(counts).fetchone(), (0, 8))
            # The old delivery IDs can no longer settle the claims.
            sock.sendall(wire.frame(0x15, 5, b"ACR\x07B\0S&E"))
            for i, state in enumerate(states):
                n = 8 + i
                flow = bytes([0x52, n, 0x52, 1, 0x43, 0x52, 127, 0x52, 1, 0x52, n, 0x52, 1])
                sock.sendall(wire.frame(0x13, 7, flow))
                reply = wire.receive(sock)
                self.assertEqual(reply[10], 0x14, reply)
                suffix = b"\x70" + n.to_bytes(4, "big") + b"\xa0\x04" + i.to_bytes(4, "big") + b"CAB@" + state + b"A"
                self.assertTrue(reply.endswith(suffix), reply)
                self.assertEqual(self.sql.execute(counts).fetchone(), (min(2, max(0, i - 1)), 7 - i))
            sock.sendall(wire.frame(0x16, 2, b"R\x01A"))
            self.assertEqual(wire.receive(sock)[-1], 0x41)
            self.assertEqual({ch.basic_get("work", auto_ack=True)[2] for _ in range(2)}, {b"\x02", b"\x03"})

    def test_suspend_terminal_pipelined_flow(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            for body in (b"held", b"next"):
                ch.basic_publish("", "work", body)
            self.assertTrue(wire.receive(sock).endswith(b"held"))
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, [0], outcomes={0: b"\0S$E"})
            grant = wire.frame(0x13, 7, b"R\x01R\x7fCR\x7fR\x01@R\x01")
            sock.sendall(grant)
            self.assertTrue(wire.receive(sock).endswith(b"CAB@\0S$EA"))
            # A duplicate grant cannot supply the next delivery.
            sock.sendall(grant + wire.frame(0x13, 10, b"R\x02R\x7fCR\x7f@@@@@A"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            sock.sendall(wire.frame(0x13, 7, b"R\x02R\x7fCR\x7fR\x01R\x02R\x01"))
            self.assertTrue(wire.receive(sock).endswith(b"next"))

    def test_suspend_terminal_timeout(self):
        with broker(binary, "--test-mode", "--postgres", "--consumer-timeout-ms", "1200") as port, \
                connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"no-credit")
            self.assertTrue(wire.receive(sock).endswith(b"no-credit"))
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, [0], outcomes={0: b"\0S$E"})
            sock.settimeout(4)
            reply = wire.receive(sock)
            self.assertEqual(reply[10], 0x16, reply)
            self.assertIn(b"amqp:resource-limit-exceeded", reply)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"no-credit")

    def test_suspend_terminal_map_atomicity(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=2)
            for body in (b"first", b"second"):
                ch.basic_publish("", "work", body)
                self.assertTrue(wire.receive(sock).endswith(body))
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            states = {0: b"\0S$E", 1: self.modified_annotations()}
            self.resume_source(sock, 1, [0, 1], outcomes=states)
            self.assertIn(b"amqp:precondition-failed", wire.receive(sock))
            for body in (b"first", b"second"):
                method, props, payload = ch.basic_get("work", auto_ack=True)
                self.assertTrue(method.redelivered)
                self.assertEqual(payload, body)
                self.assertNotIn("x-route", props.headers or {})

    def test_suspend_terminal_conflict(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"before")
            self.assertTrue(wire.receive(sock).endswith(b"before"))
            for handle, outcome in enumerate((b"\0S$E", b"\0S&E")):
                sock.sendall(wire.frame(0x16, 1, bytes([0x52, handle])))
                self.assertEqual(wire.receive(sock)[-1], 0x42)
                self.resume_source(sock, handle+1, [0], outcomes={0: outcome})
            self.assertIn(b"amqp:precondition-failed", wire.receive(sock))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"before")

    def test_suspend_terminal_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"rollback")
            self.assertTrue(wire.receive(sock).endswith(b"rollback"))
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, [0], outcomes={0: b"\0S$E"})
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_resume() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'rollback at commit'; END $$;
                CREATE CONSTRAINT TRIGGER fail_resume AFTER DELETE ON amqp.outstanding
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_resume()
            """)
            sock.sendall(wire.frame(0x13, 7, b"R\x01R\x7fCR\x7fR\x01R\x01R\x01"))
            reply = wire.receive(sock)
            self.assertEqual(reply[10], 0x16, reply)
            self.assertIn(b"amqp:internal-error", reply)
            self.sql.execute("DROP TRIGGER fail_resume ON amqp.outstanding")
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"rollback")

    def test_suspend_bad_tags_requeue(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=2)
            for i in range(2):
                ch.basic_publish("", "work", bytes([i]))
            self.assertEqual([wire.receive(sock)[-1] for _ in range(2)], [0, 1])
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.resume_source(sock, 1, [1, 1])
            self.assertIn(b"amqp:precondition-failed", wire.receive(sock))
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (2, 0))

    def test_suspend_expiry_and_handle_reuse(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"held")
            self.assertTrue(wire.receive(sock).endswith(b"held"))
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            # A different receiver owns the same handle during suspension.
            fields = b"\xa1\x01BCA@@\0S\x28\xc0\x0f\x01\xa1\x0c/queues/work"
            sock.sendall(wire.frame(0x12, 6, fields))
            self.assertEqual(wire.receive(sock)[10], 0x12)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 1))
            for _ in range(34):
                c.sleep(1)
                sock.sendall(wire.frame(0x13, 10, b"\x52\x01\x52\x7fC\x52\x7f@@@@@A"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                if self.sql.execute("SELECT count(*) FROM amqp.subscriptions").fetchone() == (1,):
                    break
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 0))
            sock.sendall(wire.frame(0x13, 7, b"\x52\x01\x52\x7fC\x52\x7fCC\x52\x01"))
            self.assertTrue(wire.receive(sock).endswith(b"held"))

    def test_suspend_session_end(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"before-end")
            self.assertTrue(wire.receive(sock).endswith(b"before-end"))
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 1))
            sock.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.subscriptions").fetchone(), (0,))
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 0))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"before-end")

    def test_suspend_partial_received(self):
        with broker(binary, "--test-mode", "--postgres", "--message-buffers", "1") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock, frame_max=512)
            body = bytes(range(200)) * 3
            ch.basic_publish("", "work", body)
            self.source(sock, 0, window=1, second=True)
            first = wire.receive(sock)
            self.assertEqual(first[31:33], b"BA")
            before = self.sql.execute("SELECT receiver,tag,issued_ns FROM amqp.outstanding").fetchall()
            self.assertEqual(len(before), 1)
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            # Publishing uses the only slot, so suspension must have freed it.
            ch.basic_publish("", "work", b"next")
            progress = b"\0S#\xc0\x05\x02R\x01S\x10"
            reply = self.resume_source(sock, 1, [0], outcomes={0: progress}, second=True)
            self.assertIn(b"\xa0\x04\0\0\0\0@", reply)
            self.resume_credit(sock, 1, 1, 1)
            replay = wire.receive(sock)
            self.assertEqual(replay[20:24], (1).to_bytes(4, "big"))
            self.assertEqual(replay[26:30], bytes(4))
            self.assertEqual(replay[32:36], b"A@@A")
            last = wire.receive(sock)
            self.assertEqual(last[10], 0x14)
            whole = replay[36:] + last[24:]
            self.assertTrue(whole.startswith(first[33:]))
            self.assertTrue(whole.endswith(body))
            self.assertEqual(self.sql.execute("SELECT receiver,tag,issued_ns FROM amqp.outstanding").fetchall(), before)
            self.stream_accept(sock, 1)
            self.resume_credit(sock, 3, 2, 1)
            self.assertTrue(wire.receive(sock).endswith(b"next"))
            self.stream_accept(sock, 2)

    def test_suspend_partial_settled_closes(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, window=1, settled=True)
            ch.basic_publish("", "work", b"partial" * 150)
            self.assertEqual(wire.receive(sock)[31:33], b"AA")
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x41)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_suspend_partial_bad_progress(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, window=1)
            body = b"partial" * 150
            ch.basic_publish("", "work", body)
            self.assertEqual(wire.receive(sock)[31:33], b"BA")
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            # An unsigned int is not an unsigned long section offset.
            self.resume_source(sock, 1, [0], outcomes={0: b"\0S#\xc0\x03\x02CC"})
            self.assertIn(b"amqp:precondition-failed", wire.receive(sock))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], body)

    def test_suspend_partial_disposition(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, window=1, second=True)
            ch.basic_publish("", "work", b"partial" * 150)
            self.assertEqual(wire.receive(sock)[31:33], b"BA")
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            self.stream_accept(sock, 0)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))
            self.resume_source(sock, 1, [], second=True)
            self.resume_credit(sock, 1, 1, 1)
            ch.basic_publish("", "work", b"fresh")
            fresh = wire.receive(sock)
            self.assertEqual(fresh[20:24], (1).to_bytes(4, "big"))
            self.assertTrue(fresh.endswith(b"fresh"))
            self.stream_accept(sock, 1)

    def test_suspend_partial_timeout(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-consumer-timeout": 1000})
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, window=1)
            body = b"partial" * 150
            ch.basic_publish("", "work", body)
            self.assertEqual(wire.receive(sock)[31:33], b"BA")
            sock.sendall(wire.frame(0x16, 1, b"C"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            sock.settimeout(4)
            release = wire.receive(sock)
            self.assertEqual(release[10], 0x15)
            self.assertTrue(release.endswith(b"Bp\0\0\0\0@A\0S&E"))
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 0))
            self.resume_source(sock, 1, [])
            self.resume_credit(sock, 1, 1, 1)
            fresh = wire.receive(sock)
            self.assertEqual(fresh[20:24], (1).to_bytes(4, "big"))
            self.assertEqual(fresh[26:30], (1).to_bytes(4, "big"))
            self.assertTrue((fresh[33:] + wire.receive(sock)[24:] + wire.receive(sock)[24:]).endswith(body))
            self.stream_accept(sock, 1)

    def test_suspend_partial_closes(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, window=1)
            body = b"partial" * 150
            ch.basic_publish("", "work", body)
            first = wire.receive(sock)
            self.assertEqual(first[10], 0x14)
            self.assertEqual(first[31:33], b"BA")
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            reply = wire.receive(sock)
            self.assertEqual(reply[10], 0x16)
            self.assertEqual(reply[-1], 0x41)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 0))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], body)

    def test_suspend_transaction(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            txn = self.coordinator(sock)
            ch.basic_publish("", "work", b"transaction")
            self.assertTrue(wire.receive(sock).endswith(b"transaction"))
            sock.sendall(wire.frame(0x16, 2, b"CB"))
            self.assertEqual(wire.receive(sock)[-1], 0x42)
            state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
            sock.sendall(wire.frame(0x15, 5, b"AC@A" + state))
            discharge = b"\0Sw\0S2\xc0\x0c\x02\xa0\x08" + txn + b"B"
            sock.sendall(wire.frame(0x14, 4, b"\x52\x02\x52\x01\xa0\x01b\x43", payload=discharge))
            self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))
            self.assertTrue(self.resume_source(sock, 1, []).endswith(b"\xc1\x01\0@\x70\0\0\0\x01"))

    def test_multi_unsettled_range_and_refill(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            for i in range(10):
                ch.basic_publish("", "work", bytes([i]))
            self.open_session(sock)
            self.source(sock, 0, credit=10, second=True)
            self.assertEqual([wire.receive(sock)[-1] for _ in range(8)], list(range(8)))
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (2, 8))
            # Settle a middle range, reuse the slots, then cross the holes.
            for first, last in [(3, 4), (0, 9)]:
                fields = bytes([0x41, 0x52, first, 0x52, last, 0x42])
                sock.sendall(wire.frame(0x15, 5, fields + b"\0S$E"))
                expected = b"\x42\x70" + first.to_bytes(4, "big") + b"\x70" + last.to_bytes(4, "big") + b"A"
                self.assertEqual(wire.receive(sock), wire.frame(0x15, 4, expected))
                if first == 3:
                    self.assertEqual([wire.receive(sock)[-1] for _ in range(2)], [8, 9])
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def acquire_credit(self, sock, txn, credit=1, window=127, echo=True, handle=0):
        fields = bytes([0x43, 0x52, window, 0x52, 1, 0x52, 127, 0x52, handle, 0x43, 0x52, credit])
        prop = b"\xa3\x06txn-id\xa0" + bytes([len(txn)]) + txn
        fields += b"@B" + (b"A" if echo else b"B") + b"\xc1" + bytes([len(prop) + 1, 2]) + prop
        sock.sendall(wire.frame(0x13, 11, fields))
        if echo:
            response = wire.receive(sock)
            self.assertEqual(response[10], 0x13)
            self.assertTrue(response.endswith(prop))

    def discharge_acquisition(self, sock, txn, abort):
        discharge = b"\0Sw\0S2\xc0\x0c\x02\xa0\x08" + txn + (b"A" if abort else b"B")
        sock.sendall(wire.frame(0x14, 4, b"R\x02R\x01\xa0\x01bC", payload=discharge))

    def test_acquisition_stream_atomic_receivers(self):
        for fail in (True, False):
            with self.subTest(fail=fail), broker(binary, "--test-mode", "--postgres") as port, \
                    connect(port) as c, wire.connect(port) as sock:
                ch = c.channel()
                ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
                ch.confirm_delivery()
                self.stream_window_attach(sock)
                self.stream_window_attach(sock, opening=False, handle=1)
                txn = self.coordinator(sock)
                self.acquire_credit(sock, txn)
                self.acquire_credit(sock, txn, handle=1)
                ch.basic_publish("", "work", b"shared")
                for _ in range(2):
                    self.assertTrue(wire.receive(sock).endswith(b"shared"))
                self.assertEqual(self.stream_window(), [(1, [0]), (1, [0])])
                if fail:
                    self.sql.execute("""
                        CREATE FUNCTION amqp.fail_second() RETURNS trigger LANGUAGE plpgsql AS $$
                        BEGIN RAISE EXCEPTION 'second receiver failed'; END $$;
                        CREATE CONSTRAINT TRIGGER fail_second AFTER UPDATE ON amqp.durable_sources
                        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.link_name='B'::bytea
                            AND OLD.provisional IS NOT NULL AND NEW.provisional IS NULL AND OLD.checkpoint=NEW.checkpoint)
                        EXECUTE FUNCTION amqp.fail_second()
                    """)
                self.discharge_acquisition(sock, txn, False)
                if fail:
                    for _ in range(2):
                        self.assertTrue(wire.receive(sock).endswith(b"\0S&E"))
                    self.assertIn(b"amqp:transaction:rollback", wire.receive(sock))
                    self.sql.execute("DROP TRIGGER fail_second ON amqp.durable_sources")
                else:
                    self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                self.assertEqual(self.sql.execute("SELECT count(provisional) FROM amqp.durable_sources").fetchone(), (0,))
                self.assertEqual(self.stream_window(), [(0, []) if fail else (1, [0])] * 2)
                if not fail:
                    self.stream_accept(sock, 0)
                    self.stream_accept(sock, 1)
                ch.queue_delete("work")

    def test_acquisition_stream_crash_boundary(self):
        flags = ("--test-mode", "--postgres")
        for committed in (False, True):
            with self.subTest(committed=committed):
                with broker(binary, *flags, observe=True, expected_exit=-9) as (port, _, process), wire.connect(port) as sock:
                    with connect(port) as c:
                        ch = c.channel()
                        ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
                        ch.confirm_delivery()
                        self.stream_window_attach(sock)
                        sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
                        ch.basic_publish("", "work", b"earlier")
                        self.assertTrue(wire.receive(sock).endswith(b"earlier"))
                        txn = self.coordinator(sock)
                        self.acquire_credit(sock, txn, credit=3)
                        for body in (b"enlisted", b"outstanding"):
                            ch.basic_publish("", "work", body)
                            self.assertTrue(wire.receive(sock).endswith(body))
                        state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
                        sock.sendall(wire.frame(0x15, 5, b"AR\x01@B" + state))
                        if committed:
                            self.discharge_acquisition(sock, txn, False)
                            self.assertEqual(wire.receive(sock)[10], 0x15)
                            self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                        self.assertEqual(self.sql.execute("SELECT provisional FROM amqp.durable_sources").fetchone(),
                                         (None if committed else 1,))
                    process.kill()
                    self.assertEqual(process.wait(timeout=3), -9)
                with broker(binary, *flags) as port, wire.connect(port) as sock, connect(port) as c:
                    self.sql.execute("UPDATE amqp.subscriptions SET expires=clock_timestamp()-interval '1 second'")
                    # A terminal outcome from an interrupted transaction cannot skip offset 1.
                    self.stream_window_attach(sock, [(0, b"@"), (1, b"\0S$E"), (2, b"@")])
                    self.assertEqual(self.stream_window(), [(3, [0, 2])] if committed else [(1, [0])])
                    sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x03"))
                    expected = [(0,b"earlier"), (2,b"outstanding")]
                    if not committed:
                        expected.insert(1, (1,b"enlisted"))
                    for offset, body in expected:
                        frame = wire.receive(sock)
                        self.assertTrue(frame.endswith(body), frame)
                        self.assertEqual(frame[39], 0x41 if offset == 0 or committed else 0x42)
                    last = len(expected)-1
                    sock.sendall(wire.frame(0x15, 5, b"ACR" + bytes([last]) + b"B\0S$E"))
                    self.assertEqual(wire.receive(sock)[10], 0x15)
                    self.assertEqual(self.stream_window(), [(3, [])])
                    c.channel().queue_delete("work")

    def test_acquisition_stream_discharge_error(self):
        for size, reason in (("1140", b"amqp:resource-limit-exceeded"), ("4096", b"amqp:transaction:rollback")):
            with self.subTest(size=size), broker(binary, "--test-mode", "--postgres", "--max-message-size", size) as port, \
                    connect(port) as c, wire.connect(port) as sock:
                ch = c.channel()
                ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
                ch.confirm_delivery()
                self.stream_window_attach(sock)
                txn = self.coordinator(sock)
                self.acquire_credit(sock, txn)
                ch.basic_publish("", "work", b"provisional")
                self.assertTrue(wire.receive(sock).endswith(b"provisional"))
                if size == "4096":
                    self.sql.execute("""
                        CREATE OR REPLACE FUNCTION amqp.fail_discharge() RETURNS trigger LANGUAGE plpgsql AS $$
                        BEGIN RAISE EXCEPTION 'discharge failed at commit'; END $$;
                        CREATE CONSTRAINT TRIGGER fail_discharge AFTER UPDATE ON amqp.durable_sources
                        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.provisional IS NOT NULL
                            AND NEW.provisional IS NULL AND OLD.checkpoint=NEW.checkpoint)
                        EXECUTE FUNCTION amqp.fail_discharge()
                    """)
                state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
                sock.sendall(wire.frame(0x15, 5, b"AC@B" + state))
                self.discharge_acquisition(sock, txn, False)
                released = wire.receive(sock)
                self.assertTrue(released.endswith(b"\0S&E"), released)
                self.assertIn(reason, wire.receive(sock))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                self.assertEqual(self.stream_window(), [(0, [])])
                self.assertEqual(self.sql.execute("SELECT provisional FROM amqp.durable_sources").fetchone(), (None,))
                sock.sendall(wire.frame(0x13, 7, b"R\x01R\x7fR\x02R\x7fCR\x01R\x01"))
                self.assertTrue(wire.receive(sock).endswith(b"provisional"))
                self.stream_accept(sock, 1)
                ch.queue_delete("work")

    def test_acquisition_stream_failed_rewind(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            with wire.connect(port) as sock:
                self.stream_window_attach(sock)
                txn = self.coordinator(sock)
                self.acquire_credit(sock, txn)
                ch.basic_publish("", "work", b"uncommitted")
                self.assertTrue(wire.receive(sock).endswith(b"uncommitted"))
                self.sql.execute("""
                    CREATE FUNCTION amqp.fail_rewind() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'rewind failed at commit'; END $$;
                    CREATE CONSTRAINT TRIGGER fail_rewind AFTER UPDATE ON amqp.durable_sources
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.checkpoint>NEW.checkpoint)
                    EXECUTE FUNCTION amqp.fail_rewind()
                """)
                self.discharge_acquisition(sock, txn, True)
                # Neither Released nor a successful discharge can precede commit.
                self.assertEqual(sock.recv(8), b"")
                self.assertEqual(self.stream_window(), [(1, [0])])
                self.sql.execute("DROP TRIGGER fail_rewind ON amqp.durable_sources")
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.stream_window_attach(sock, [(0, b"@")])
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
            replay = wire.receive(sock)
            self.assertTrue(replay.endswith(b"uncommitted"), replay)
            # The old transaction is gone. This is a new acquisition.
            self.assertEqual(replay[39], 0x42)
            self.stream_accept(sock, 0)
            self.assertEqual(self.stream_window(), [(1, [])])

    def test_acquisition_stream_controller_loss(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            self.stream_window_attach(sock)
            txn = self.coordinator(sock)
            self.acquire_credit(sock, txn)
            ch.basic_publish("", "work", b"provisional")
            self.assertTrue(wire.receive(sock).endswith(b"provisional"))
            self.assertEqual(self.stream_window(), [(1, [0])])
            sock.sendall(wire.frame(0x16, 2, b"R\x02A"))
            self.assertEqual(wire.receive(sock)[10], 0x16)
            self.assertTrue(wire.receive(sock).endswith(b"\0S&E"))
            self.assertEqual(self.stream_window(), [(0, [])])
            sock.sendall(wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock:
            self.stream_window_attach(sock)
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
            transfer = wire.receive(sock)
            self.assertTrue(transfer.endswith(b"provisional"), transfer)
            self.assertEqual(transfer[39], 0x42)
            self.stream_accept(sock, 0)
            self.assertEqual(self.stream_window(), [(1, [])])

    def test_acquisition_stream_discharge(self):
        for level in range(3):
            for abort in (True, False):
                with self.subTest(level=level, abort=abort), broker(binary, "--test-mode", "--postgres") as port, \
                        connect(port) as c, wire.connect(port) as sock:
                    ch = c.channel()
                    ch.queue_declare("work", durable=True, arguments={"x-queue-type": "stream"})
                    ch.confirm_delivery()
                    if level == 2:
                        self.stream_window_attach(sock)
                    elif level:
                        self.durable_attach(sock)
                    else:
                        self.open_session(sock)
                        self.source(sock, 0, credit=0)
                    txn = self.coordinator(sock)
                    self.acquire_credit(sock, txn, credit=4)
                    for i in range(2):
                        ch.basic_publish("", "work", b"event" + bytes([i]))
                        transfer = wire.receive(sock)
                        self.assertIn(b"\0S4\xc0\x0b\x01\xa0\x08" + txn, transfer)
                        self.assertTrue(transfer.endswith(b"event" + bytes([i])))
                        if level == 2:
                            self.assertEqual(transfer[24:34], b"\xa0\x08" + i.to_bytes(8, "big"))
                    state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
                    sock.sendall(wire.frame(0x15, 5, b"AC@B" + state))
                    self.discharge_acquisition(sock, txn, abort)
                    result = wire.receive(sock)
                    self.assertEqual(result[10], 0x15, result)
                    if abort:
                        self.assertTrue(result.endswith(b"\0S&E"), result)
                        self.assertTrue(wire.receive(sock).endswith(b"\0S&E"))
                    self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                    self.assertEqual(wire.receive(sock)[10], 0x13)
                    if not abort:
                        self.stream_accept(sock, 1)
                        for i in (2, 3):
                            ch.basic_publish("", "work", b"event" + bytes([i]))
                    for i in (2, 3):
                        transfer = wire.receive(sock)
                        self.assertNotIn(b"\0S4\xc0\x0b\x01\xa0\x08" + txn, transfer)
                        self.assertTrue(transfer.endswith(b"event" + bytes([i-2 if abort else i])), transfer)
                        self.stream_accept(sock, i)
                    if level:
                        self.assertEqual(self.stream_window(), [(2 if abort else 4, [])])
                    self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.retired").fetchone(), (0,))
                    ch.queue_delete("work")

    def test_acquisition_settled_outcome(self):
        for abort in (True, False):
            with self.subTest(abort=abort), broker(binary, "--test-mode", "--postgres") as port, \
                    connect(port) as c, wire.connect(port) as sock:
                ch = c.channel()
                ch.queue_declare("work")
                ch.confirm_delivery()
                self.open_session(sock)
                self.source(sock, 0, credit=0)
                txn = self.coordinator(sock)
                self.acquire_credit(sock, txn, credit=2)
                ch.basic_publish("", "work", b"first")
                transfer = wire.receive(sock)
                self.assertIn(b"\0S4\xc0\x0b\x01\xa0\x08" + txn, transfer)
                self.assertTrue(transfer.endswith(b"first"))
                state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
                sock.sendall(wire.frame(0x15, 5, b"AC@A" + state))
                self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 1))
                self.discharge_acquisition(sock, txn, abort)
                self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                if not abort:
                    ch.basic_publish("", "work", b"second")
                # Credit survives discharge, but the transaction association does not.
                ordinary = wire.receive(sock)
                self.assertNotIn(b"\0S4\xc0\x0b\x01\xa0\x08" + txn, ordinary)
                self.assertTrue(ordinary.endswith(b"first" if abort else b"second"))
                sock.sendall(wire.frame(0x15, 5, b"AR\x01@B\0S$E"))
                self.assertEqual(wire.receive(sock)[10], 0x15)
                self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))
                ch.queue_delete("work")

    def test_acquisition_without_outcome(self):
        for abort in (True, False):
            with self.subTest(abort=abort), broker(binary, "--test-mode", "--postgres") as port, \
                    connect(port) as c, wire.connect(port) as sock:
                ch = c.channel()
                ch.queue_declare("work")
                ch.confirm_delivery()
                self.open_session(sock)
                self.source(sock, 0, credit=0)
                txn = self.coordinator(sock)
                self.acquire_credit(sock, txn)
                ch.basic_publish("", "work", b"held")
                self.assertTrue(wire.receive(sock).endswith(b"held"))
                self.discharge_acquisition(sock, txn, abort)
                if abort:
                    self.assertTrue(wire.receive(sock).endswith(b"\0S&E"))
                self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                if abort:
                    self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"held")
                else:
                    self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 1))
                    sock.sendall(wire.frame(0x15, 5, b"AC@B\0S$E"))
                    self.assertEqual(wire.receive(sock)[10], 0x15)
                ch.queue_delete("work")

    def test_acquisition_unknown_id(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"untouched")
            self.open_session(sock)
            self.source(sock, 0, credit=0)
            txn = self.coordinator(sock)
            self.acquire_credit(sock, txn[:-1], echo=False)
            self.assertIn(b"amqp:transaction:unknown-id", wire.receive(sock))
            method, _, body = ch.basic_get("work", auto_ack=True)
            self.assertFalse(method.redelivered)
            self.assertEqual(body, b"untouched")

    def test_acquisition_abort_fragment(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, credit=0)
            txn = self.coordinator(sock)
            self.acquire_credit(sock, txn, window=1)
            body = b"large" * 200
            ch.basic_publish("", "work", body)
            first = wire.receive(sock)
            self.assertEqual((len(first), first[32]), (512, 0x41))
            self.assertIn(b"\0S4\xc0\x0b\x01\xa0\x08" + txn, first)
            self.discharge_acquisition(sock, txn, True)
            self.assertIn(b"amqp:transaction:rollback", wire.receive(sock))
            self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], body)

    def test_acquisition_requires_matching_outcome(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=0)
            txn = self.coordinator(sock)
            self.acquire_credit(sock, txn)
            ch.basic_publish("", "work", b"held")
            self.assertTrue(wire.receive(sock).endswith(b"held"))
            sock.sendall(wire.frame(0x15, 5, b"AC@A\0S$E"))
            self.assertIn(b"amqp:illegal-state", wire.receive(sock))
            self.discharge_acquisition(sock, txn, False)
            self.assertIn(b"amqp:transaction:rollback", wire.receive(sock))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"held")

    def test_acquisition_coordinator_detach(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=0)
            txn = self.coordinator(sock)
            self.acquire_credit(sock, txn)
            ch.basic_publish("", "work", b"held")
            self.assertTrue(wire.receive(sock).endswith(b"held"))
            sock.sendall(wire.frame(0x16, 2, b"R\x02A"))
            self.assertEqual(wire.receive(sock)[10], 0x16)
            self.assertTrue(wire.receive(sock).endswith(b"\0S&E"))
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"held")

    def test_acquisition_batch_backpressure(self):
        with broker(binary, "--test-mode", "--postgres", "--max-message-size", "4096") as port, \
                connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=0)
            txn = self.coordinator(sock)
            self.acquire_credit(sock, txn, credit=4)
            for i in range(4):
                ch.basic_publish("", "work", bytes([i]))
            self.assertEqual([wire.receive(sock)[-1] for _ in range(3)], [0, 1, 2])
            sock.sendall(wire.frame(0x13, 10, b"R\x03R\x7fR\x01R\x7f@@@@@A"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 3))
            self.discharge_acquisition(sock, txn, False)
            self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual(wire.receive(sock)[-1], 3)
            sock.sendall(wire.frame(0x15, 5, b"ACR\x03B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_acquisition_presettled(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            self.open_session(sock)
            self.source(sock, 0, credit=0, settled=True)
            txn = self.coordinator(sock)
            self.acquire_credit(sock, txn, echo=False)
            reply = wire.receive(sock)
            self.assertEqual(reply[10], 0x16)
            self.assertIn(b"amqp:not-implemented", reply)
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            self.discharge_acquisition(sock, txn, False)
            self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))

    def test_multi_unsettled_transaction_overflow(self):
        for settled in (b"A", b"B"):
            with self.subTest(settled=settled), broker(binary, "--test-mode", "--postgres", "--max-message-size", "4096") as port, \
                    connect(port) as c, wire.connect(port) as sock:
                ch = c.channel()
                ch.queue_declare("work")
                ch.confirm_delivery()
                self.open_session(sock)
                self.source(sock, 0, credit=2)
                self.source(sock, 1, credit=2)
                txn = self.coordinator(sock)
                for i in range(4):
                    ch.basic_publish("", "work", bytes([i]))
                self.assertCountEqual([wire.receive(sock)[-1] for _ in range(4)], list(range(4)))
                state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
                sock.sendall(wire.frame(0x15, 5, b"ACR\x03" + settled + state))
                for _ in range(2):
                    reply = wire.receive(sock)
                    self.assertEqual(reply[10], 0x16)
                    self.assertIn(b"amqp:resource-limit-exceeded", reply)
                self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (4, 0))
                sock.sendall(wire.frame(0x16, 2, b"CA") + wire.frame(0x16, 2, b"R\x01A"))
                self.discharge_acquisition(sock, txn, False)
                self.assertIn(b"amqp:transaction:rollback", wire.receive(sock))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                self.assertCountEqual([ch.basic_get("work", auto_ack=True)[2] for _ in range(4)],
                                      [bytes([i]) for i in range(4)])
                ch.queue_delete("work")

    def test_multi_unsettled_mixed_transaction(self):
        for abort in (False, True):
            with self.subTest(abort=abort), broker(binary, "--test-mode", "--postgres") as port, \
                    connect(port) as c, wire.connect(port) as sock:
                ch = c.channel()
                ch.queue_declare("work")
                ch.confirm_delivery()
                self.open_session(sock)
                self.source(sock, 0, credit=4)
                txn = self.coordinator(sock)
                for i in range(4):
                    ch.basic_publish("", "work", bytes([i]))
                self.assertEqual([wire.receive(sock)[-1] for _ in range(4)], list(range(4)))
                state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
                sock.sendall(wire.frame(0x15, 5, b"\x41\x52\x02\x52\x03\x41" + state))
                sock.sendall(wire.frame(0x15, 5, b"\x41\x43\x52\x01\x42\0S$E"))
                self.assertEqual(wire.receive(sock)[10], 0x15)
                self.assertEqual(self.sql.execute("SELECT leased FROM amqp.dispatch").fetchone(), (2,))
                discharge = b"\0Sw\0S2\xc0\x0c\x02\xa0\x08" + txn + (b"A" if abort else b"B")
                sock.sendall(wire.frame(0x14, 4, b"\x52\x02\x52\x01\xa0\x01b\x43", payload=discharge))
                self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(),
                                 (2 if abort else 0, 0))
                if abort:
                    self.assertCountEqual([ch.basic_get("work", auto_ack=True)[2] for _ in range(2)],
                                          [b"\x02", b"\x03"])
                ch.queue_delete("work")

    def test_multi_unsettled_overlap(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=2)
            txn = self.coordinator(sock)
            for i in range(2):
                ch.basic_publish("", "work", bytes([i]))
            self.assertEqual([wire.receive(sock)[-1] for _ in range(2)], [0, 1])
            state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
            sock.sendall(wire.frame(0x15, 5, b"A\x52\x01@B" + state))
            # The second delivery is enlisted. The invalid range must not
            # commit acceptance of the first before discovering the conflict.
            sock.sendall(wire.frame(0x15, 5, b"AC\x52\x01B\0S$E"))
            reply = wire.receive(sock)
            self.assertEqual(reply[10], 0x16)
            self.assertIn(b"amqp:illegal-state", reply)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (2, 0))

    def test_multi_unsettled_detach(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=4)
            for i in range(4):
                ch.basic_publish("", "work", bytes([i]))
            self.assertEqual([wire.receive(sock)[-1] for _ in range(4)], list(range(4)))
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            self.assertEqual(wire.receive(sock)[10], 0x16)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (4, 0))
            self.assertCountEqual([ch.basic_get("work", auto_ack=True)[2] for _ in range(4)],
                                  [bytes([i]) for i in range(4)])

    def test_oversized_frame_releases_unsettled(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=2)
            for payload in (b"one", b"two"):
                ch.basic_publish("", "work", payload)
                self.assertTrue(wire.receive(sock).endswith(payload))
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 2))
            sock.sendall(b"\xff\xff\xff\xff\x02\0\0\0")
            close = wire.receive(sock)
            self.assertEqual(close[10], 0x18)
            self.assertTrue(close.endswith(b"amqp:connection:framing-error"))
            self.assertEqual(sock.recv(1), b"")
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (2, 0))
            deliveries = [ch.basic_get("work", auto_ack=True) for _ in range(2)]
            self.assertCountEqual([d[2] for d in deliveries], [b"one", b"two"])
            self.assertTrue(all(d[0].redelivered for d in deliveries))

    def test_fragmented_value_at_frame_limit(self):
        for limit in [4096, 131072, 262144]:
            with self.subTest(limit=limit):
                self.check_fragmented_value(limit)

    def check_fragmented_value(self, limit):
        with broker(binary, "--test-mode", "--postgres", "--max-connections", "16",
                    "--frame-max", str(limit)) as port, connect(port) as c, \
                wire.connect(port) as publisher, wire.connect(port) as receiver:
            ch = c.channel()
            ch.queue_declare("work")
            # A small peer receive limit does not constrain its own transmissions.
            self.open_session(publisher, frame_max=512)
            self.fixed_sender(publisher, b"work")
            # A string as long as max-frame-size still needs room for its
            # type, size, section descriptor, Transfer and frame header.
            value = b"\0Sw\xb1" + limit.to_bytes(4, "big") + b"*" * limit
            fields = b"CC\xa0\x01tC@A"
            cut = limit - len(wire.frame(0x14, 6, fields))
            publisher.sendall(wire.frame(0x14, 6, fields, payload=value[:cut]))
            self.assertEqual(wire.receive(publisher)[10], 0x13)
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            publisher.sendall(wire.frame(0x14, 1, b"C", payload=value[cut:]))
            self.assertTrue(wire.receive(publisher).endswith(b"@A\0S$E"))

            self.open_session(receiver, frame_max=4096)
            self.source(receiver, 0, window=1, second=True)
            first = wire.receive(receiver, frame_max=4096)
            self.assertEqual((len(first), first[10], first[32]), (4096, 0x14, 0x41))
            data = bytearray(first[33:])
            receiver.sendall(wire.frame(0x15, 5, b"AC@B\0S#\xc0\x04\x02C\x53\x40"))
            self.assertTrue(wire.receive(receiver, frame_max=4096).endswith(b"@@@@@A"))
            receiver.sendall(wire.frame(0x13, 4, b"R\x01R\x7fCR\x7f"))
            for _ in range(127):
                part = wire.receive(receiver, frame_max=4096)
                self.assertLessEqual(len(part), 4096)
                self.assertEqual(part[10], 0x14)
                data.extend(part[24:])
                if part[23] == 0x42:
                    break
            else:
                self.fail("missing final fragment")
            self.assertTrue(data.endswith(value))
            receiver.sendall(wire.frame(0x15, 5, b"AC@B\0S$E"))
            self.assertEqual(wire.receive(receiver, frame_max=4096)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_received_during_fragmented_delivery(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, window=1, second=True)
            body = bytes(range(200)) * 3
            ch.basic_publish("", "work", body)
            first = wire.receive(sock)
            self.assertEqual(first[10], 0x14)
            self.assertEqual(first[31:33], b"BA")
            # A progress report does not replenish the one-frame session window.
            progress = wire.frame(0x15, 5, b"AC@B\0S#\xc0\x04\x02C\x53\x40")
            sock.sendall(progress)
            request = wire.receive(sock)
            self.assertEqual((request[10], request[13]), (0x13, 10))
            self.assertTrue(request.endswith(b"@@@@@A"))
            # Repeated progress is coalesced. Only the peer's explicit echo
            # request below gets another reply while the window stays shut.
            sock.sendall(progress)
            sock.sendall(wire.frame(0x13, 10, b"\x52\x01CC\x52\x7f@@@@@A"))
            reply = wire.receive(sock)
            self.assertEqual((reply[10], reply[13]), (0x13, 4))
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 1))
            sock.sendall(wire.frame(0x13, 4, b"\x52\x01\x52\x01C\x52\x7f"))
            last = wire.receive(sock)
            self.assertEqual(last[10], 0x14)
            self.assertTrue((first[33:] + last[24:]).endswith(body))
            sock.sendall(wire.frame(0x15, 5, b"AC@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_fragment_early_range_settlement(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, credit=3, window=2, second=True)
            body = bytes(range(200)) * 6
            for payload in (b"short", body, b"after"):
                ch.basic_publish("", "work", payload)
            self.assertTrue(wire.receive(sock).endswith(b"short"))
            first = wire.receive(sock)
            self.assertEqual(first[31:33], b"BA")
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 2))
            accept = wire.frame(0x15, 5, b"ACR\x01B\0S$E")
            sock.sendall(accept)
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 0))
            # The duplicate does not settle a second time or grant more frames.
            sock.sendall(accept + wire.frame(0x13, 10, b"R\x02CCR\x7f@@@@@A"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            sock.sendall(wire.frame(0x13, 4, b"R\x02R\x03CR\x7f"))
            middle, last = wire.receive(sock), wire.receive(sock)
            self.assertEqual((middle[23], last[23]), (0x41, 0x42))
            self.assertTrue((first[33:] + middle[24:] + last[24:]).endswith(body))
            self.assertTrue(wire.receive(sock).endswith(b"after"))
            sock.sendall(wire.frame(0x15, 5, b"AR\x02@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_fragment_early_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, window=1, second=True)
            body = b"rollback" * 100
            ch.basic_publish("", "work", body)
            self.assertEqual(wire.receive(sock)[32], 0x41)
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_accept() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'rollback at commit'; END $$;
                CREATE CONSTRAINT TRIGGER fail_accept AFTER DELETE ON amqp.outstanding
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_accept()
            """)
            sock.sendall(wire.frame(0x15, 5, b"AC@B\0S$E"))
            detach = wire.receive(sock)
            self.assertEqual(detach[10], 0x16)
            self.assertIn(b"amqp:internal-error", detach)
            self.sql.execute("DROP TRIGGER fail_accept ON amqp.outstanding")
            method, _, redelivered = ch.basic_get("work", auto_ack=True)
            self.assertTrue(method.redelivered)
            self.assertEqual(redelivered, body)

    def test_fragment_early_transaction(self):
        for abort in (True, False):
            with self.subTest(abort=abort), broker(binary, "--test-mode", "--postgres") as port, \
                    connect(port) as c, wire.connect(port) as sock:
                ch = c.channel()
                ch.queue_declare("work")
                ch.confirm_delivery()
                self.open_session(sock, frame_max=512)
                self.source(sock, 0, window=1)
                txn = self.coordinator(sock)
                body = b"transaction" * 60
                ch.basic_publish("", "work", body)
                first = wire.receive(sock)
                self.assertEqual(first[32], 0x41)
                state = b"\0S4\xc0\x0f\x02\xa0\x08" + txn + b"\0S$E"
                sock.sendall(wire.frame(0x15, 5, b"AC@A" + state))
                discharge = b"\0Sw\0S2\xc0\x0c\x02\xa0\x08" + txn + (b"A" if abort else b"B")
                sock.sendall(wire.frame(0x14, 4, b"R\x02R\x01\xa0\x01bC", payload=discharge))
                self.assertTrue(wire.receive(sock).endswith(b"\0S$E"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(),
                                 (int(abort), 0))
                sock.sendall(wire.frame(0x13, 4, b"R\x01R\x01R\x02R\x7f"))
                last = wire.receive(sock)
                self.assertTrue((first[33:] + last[24:]).endswith(body))
                if abort:
                    self.assertEqual(ch.basic_get("work", auto_ack=True)[2], body)
                ch.queue_delete("work")

    def test_fragment_early_settlement_timeout(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-consumer-timeout": 800})
            ch.confirm_delivery()
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, window=1, second=True)
            ch.basic_publish("", "work", b"x" * 800)
            self.assertEqual(wire.receive(sock)[32], 0x41)
            sock.sendall(wire.frame(0x15, 5, b"AC@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            sock.settimeout(4)
            self.assertIn(b"amqp:resource-limit-exceeded", wire.receive(sock))
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_fragment_window_sequence(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            body = b"fragment" * 250
            ch.basic_publish("", "work", body)
            self.open_session(sock, frame_max=512)
            begin = b"@CR\x7fR\x7f"
            sock.sendall(wire.frame(0x11, 4, begin, channel=1))
            self.assertEqual(wire.receive(sock)[10], 0x11)
            for invalid in (3, 0):
                self.source(sock, 0, window=1)
                self.assertEqual(wire.receive(sock)[10], 0x14)
                # Repeating the same grant cannot free a second frame.
                sock.sendall(wire.frame(0x13, 10, b"CR\x01CR\x7f@@@@@A"))
                self.assertEqual(wire.receive(sock)[10], 0x13)
                sock.sendall(wire.frame(0x13, 4, b"R\x01R\x01CR\x7f"))
                self.assertEqual(wire.receive(sock)[10], 0x14)
                # One frame acknowledged, two sent. Neither three nor zero is valid.
                sock.sendall(wire.frame(0x13, 10, bytes([0x52, invalid]) + b"R\x7fCR\x7f@@@@@A"))
                end = wire.receive(sock)
                self.assertEqual(end[10], 0x17)
                self.assertTrue(end.endswith(b"amqp:session:window-violation"))
                self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 0))
                sock.sendall(wire.frame(0x17, 0, b"") + wire.frame(0x11, 4, begin))
                self.assertEqual(wire.receive(sock)[10], 0x11)
            sock.sendall(wire.frame(0x17, 0, b"", channel=1))
            self.assertEqual(wire.receive(sock)[6:11], b"\0\x01\0S\x17")
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], body)

    def test_fragment_window_request_timeout(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-consumer-timeout": 800})
            ch.confirm_delivery()
            self.open_session(sock, frame_max=512)
            self.source(sock, 0, window=1, second=True)
            body = b"blocked" * 100
            ch.basic_publish("", "work", body)
            first = wire.receive(sock)
            self.assertEqual((first[10], first[32]), (0x14, 0x41))
            progress = wire.frame(0x15, 5, b"AC@B\0S#\xc0\x04\x02C\x53\x40")
            sock.sendall(progress)
            self.assertTrue(wire.receive(sock).endswith(b"@@@@@A"))
            # A zero-window reply leaves the request coalesced. Progress
            # cannot prevent timeout or turn the partial delivery into an ack.
            sock.sendall(wire.frame(0x13, 4, b"\x52\x01CC\x52\x7f") + progress)
            sock.settimeout(4)
            detach = wire.receive(sock)
            self.assertEqual(detach[10], 0x16)
            self.assertIn(b"amqp:resource-limit-exceeded", detach)
            method, _, redelivered = ch.basic_get("work", auto_ack=True)
            self.assertTrue(method.redelivered)
            self.assertEqual(redelivered, body)

    def test_multi_unsettled_timeout(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-consumer-timeout": 1000})
            ch.confirm_delivery()
            for body in [b"first", b"middle", b"last"]:
                ch.basic_publish("", "work", body)
            self.open_session(sock)
            self.source(sock, 0, credit=3)
            for body in [b"first", b"middle", b"last"]:
                self.assertTrue(wire.receive(sock).endswith(body))
            # Received leaves both claims live and produces no settlement reply.
            sock.sendall(wire.frame(0x15, 5, b"AC\x52\x02B\0S#\xc0\x03\x02CD"))
            sock.sendall(wire.frame(0x15, 5, b"\x41\x52\x01\x40\x42\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            for delivery in (0, 2):
                suffix = b"\x42\x70" + delivery.to_bytes(4, "big") + b"\x40\x41\0S\x26\x45"
                self.assertTrue(wire.receive(sock).endswith(suffix))
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (2, 0))
            self.assertCountEqual([ch.basic_get("work", auto_ack=True)[2] for _ in range(2)], [b"first", b"last"])

    def test_proton_receiver_range_and_rollback(self):
        self.check_receiver_range_and_rollback(second=False)

    def test_receiver_second_rejected_dead_letters_once(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.exchange_declare("dead", "fanout")
            ch.queue_declare("sink")
            ch.queue_bind("sink", "dead")
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "dead"})
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, second=True)
            ch.basic_publish("", "work", b"rejected")
            self.assertTrue(wire.receive(sock).endswith(b"rejected"))
            sock.sendall(wire.frame(0x15, 5, b"AC@B\0S%E"))
            settled = wire.receive(sock)
            self.assertEqual(settled[10], 0x15)
            self.assertTrue(settled.endswith(b"A"))
            # A late copy of the peer's outcome must not settle or route again.
            sock.sendall(wire.frame(0x15, 5, b"AC@A\0S%E") + wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            for _ in range(100):
                method, props, body = ch.basic_get("sink", auto_ack=True)
                if method:
                    break
                time.sleep(0.02)
            self.assertEqual(body, b"rejected")
            self.assertEqual(props.headers["x-death"][0]["reason"], "rejected")
            self.assertIsNone(ch.basic_get("sink", auto_ack=True)[0])

    def test_proton_receiver_second_range_and_rollback(self):
        self.check_receiver_range_and_rollback(second=True)

    def check_receiver_range_and_rollback(self, second):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, second=second)
            self.source(sock, 1, second=second)
            for body in [b"left", b"right"]:
                ch.basic_publish("", "work", body)
            for body in [b"left", b"right"]:
                frame = wire.receive(sock)
                self.assertEqual(frame[10], 0x14)
                self.assertTrue(frame.endswith(body))
            self.assertEqual(self.sql.execute("SELECT leased FROM amqp.dispatch").fetchone(), (2,))
            sock.sendall(wire.frame(0x15, 5, b"\x41\x43\x52\x01\x42\0\x53\x24\x45"))
            self.assertEqual(wire.receive(sock), wire.frame(0x15, 4, b"\x42\x70\0\0\0\0\x70\0\0\0\x01\x41"))
            self.assertEqual(self.sql.execute("SELECT leased FROM amqp.dispatch").fetchone(), (0,))
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_accept() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'rollback at commit'; END $$;
                CREATE CONSTRAINT TRIGGER fail_accept AFTER DELETE ON amqp.outstanding
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_accept()
            """)
            ch.basic_publish("", "work", b"rollback")
            # No credit remains. Echo the session state as an ordering barrier.
            sock.sendall(wire.frame(0x13, 10, b"\x52\x02\x52\x7f\x43\x52\x7f" + b"\x40" * 5 + b"\x41"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual(self.sql.execute("SELECT ready FROM amqp.dispatch").fetchone(), (1,))
            sock.sendall(wire.frame(0x13, 7, b"\x52\x02\x52\x7f\x43\x52\x7f\x43\x52\x01\x52\x01"))
            self.assertTrue(wire.receive(sock).endswith(b"rollback"))
            sock.sendall(wire.frame(0x15, 5, b"\x41\x52\x02\x40\x42\0\x53\x24\x45"))
            self.assertIn(b"amqp:internal-error", wire.receive(sock))
            self.sql.execute("DROP TRIGGER fail_accept ON amqp.outstanding")
            method, _, body = ch.basic_get("work", auto_ack=True)
            self.assertTrue(method.redelivered)
            self.assertEqual(body, b"rollback")
            sock.sendall(wire.frame(0x16, 2, b"\x43\x41") + wire.frame(0x17, 0, b""))
            self.assertEqual(wire.receive(sock)[10], 0x17)
            self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 0)

    def test_proton_publisher_burst(self):
        self.publisher_burst(False)

    def test_transfer_wrong_direction(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0)
            ch.basic_publish("", "work", b"leased")
            self.assertTrue(wire.receive(sock).endswith(b"leased"))
            sock.sendall(wire.frame(0x14, 4, b"CC\xa0\x01tC", payload=b"\0Su\xa0\x03bad"))
            self.assertIn(b"amqp:illegal-state", wire.receive(sock))
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 0))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            self.source(sock, 1, next_outgoing=1)
            self.assertTrue(wire.receive(sock).endswith(b"leased"))
            sock.sendall(wire.frame(0x15, 5, b"AR\x01@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_publisher_delivery_tag_scope(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            self.open_session(sock)
            target = b"\0S)\xc0\x0f\x01\xa1\x0c/queues/work"
            for name, handle in [(b"A", b"C"), (b"B", b"R\x01")]:
                fields = b"\xa1\x01" + name + handle + b"B@P\x01@" + target + b"@@C"
                sock.sendall(wire.frame(0x12, 10, fields))
                self.assertEqual(wire.receive(sock)[10], 0x12)
                self.assertEqual(wire.receive(sock)[10], 0x13)

            def send(handle, delivery, tag, body, more=False):
                fields = bytes([0x52, handle, 0x52, delivery, 0xa0, len(tag)]) + tag + b"C"
                sock.sendall(wire.frame(0x14, 6 if more else 4, fields + (b"@A" if more else b""),
                                        payload=b"\0Su\xa0" + bytes([len(body)]) + body))

            tag = bytes(range(32))
            send(0, 0, tag, b"one")
            send(0, 1, tag, b"duplicate", more=True)
            self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
            self.assertIn(b"amqp:invalid-field", wire.receive(sock))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            send(1, 2, tag, b"two")
            self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
            sock.sendall(wire.frame(0x15, 4, b"BR\x02@A"))
            self.assertEqual(wire.receive(sock)[-2:], b"R\x08")
            send(1, 3, tag, b"three")
            self.assertTrue(wire.receive(sock).endswith(b"@B\0S$E"))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            self.assertEqual([ch.basic_get("work", auto_ack=True)[2] for _ in range(3)],
                             [b"one", b"two", b"three"])
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_proton_publisher_second(self):
        self.publisher_burst(True)

    def test_durable_outcome_rollback(self):
        self.publisher_burst(True, durable=True)

    def publisher_burst(self, second, durable=False):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            self.open_session(sock)
            if durable:
                self.durable_sender(sock, second=True, level=2)
            else:
                target = b"\0S)\xc0\x0f\x01\xa1\x0c/queues/work"
                sock.sendall(wire.frame(0x12, 10, b"\xa1\x01ACB@" + (b"P\x01" if second else b"@") + b"@" + target + b"@@C"))
                attach = wire.receive(sock)
                self.assertEqual(attach[10], 0x12)
                self.assertIn(b"AP\x02P" + bytes([second]), attach)
                self.assertEqual(wire.receive(sock)[-2:], b"\x52\x08")
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_fourth() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'rollback at commit'; END $$;
                CREATE CONSTRAINT TRIGGER fail_fourth AFTER INSERT ON amqp.messages_1
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.body=decode('03','hex'))
                EXECUTE FUNCTION amqp.abort_fourth()
            """)
            # Pipeline a complete window across delivery-id wrap. A failed
            # commit must release just that delivery and preserve FIFO order.
            ids = [(0xfffffffc + i) % 2**32 for i in range(8)]
            sock.sendall(b"".join(wire.frame(0x14, 4, b"C\x70" + delivery.to_bytes(4, "big")
                                              + bytes([0xa0, 1, i, 0x43]),
                                              payload=b"\0Su\xa0\x01" + bytes([i]))
                                   for i, delivery in enumerate(ids)))
            for i, delivery in enumerate(ids):
                outcome = b"\0S&E" if i == 3 else b"\0S$E"
                self.assertEqual(wire.receive(sock), wire.frame(0x15, 5, b"A\x70" + delivery.to_bytes(4, "big")
                                                               + (b"@B" if second else b"@A") + outcome))
                if (i + 1) % 4:
                    continue
                flow = wire.receive(sock)
                self.assertEqual(flow[10], 0x13)
                self.assertEqual(flow[14:21], b"\x70" + (i+1).to_bytes(4, "big") + b"\x52\x08")
                credit = 7 - i if second else 8
                self.assertEqual(flow[-7:], b"\x70" + (i+1).to_bytes(4, "big") + bytes([0x52, credit]))
            if durable:
                expected = b"".join(bytes([1, i, 38 if i == 3 else 36]) for i in range(8))
                self.assertEqual(self.sql.execute("SELECT outcomes FROM amqp.durable_targets").fetchone(), (expected,))
            for i in (0, 1, 2, 4, 5, 6, 7):
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], bytes([i]))
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

            if second:
                # The committed publications were already consumable. Settlement
                # only releases credit, even for the failed commit.
                sock.sendall(wire.frame(0x15, 4, b"Bp\xff\xff\xff\xfcp\0\0\0\x03A"))
                flow = wire.receive(sock)
                self.assertEqual(flow[10], 0x13)
                self.assertEqual(flow[-2:], b"R\x08")
                self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

                if durable:
                    self.assertEqual(self.sql.execute("SELECT outcomes FROM amqp.durable_targets").fetchone(), (b"",))

    def test_proton_raw_interleaved_transfers(self):
        def start(handle, delivery, data):
            fields = bytes([0x52, handle, 0x52, delivery, 0xa0, 1, delivery, 0x43, 0x40, 0x41])
            sock.sendall(wire.frame(0x14, 6, fields, payload=data))
            self.assertEqual(wire.receive(sock)[10:14], b"\x13\xc0\x0b\x04")

        def check_credit(remaining):
            flow = wire.receive(sock)
            self.assertEqual(flow[10], 0x13)
            self.assertEqual(flow[-2:], bytes([0x52, remaining]))

        def accepted(delivery):
            reply = wire.receive(sock)
            self.assertEqual(reply, wire.frame(0x15, 5, b"\x41\x70" + delivery.to_bytes(4, "big")
                                               + b"\x40\x41\0\x53\x24\x45"))

        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            self.open_session(sock)
            for handle in [0, 1]:
                fields = bytes([0xa1, 1, 65 + handle, 0x52, handle, 0x42, 0x40, 0x40, 0x40])
                target = b"\0\x53\x29\xc0\x0f\x01\xa1\x0c/queues/work"
                sock.sendall(wire.frame(0x12, 10, fields + target + b"\x40\x40\x43"))
                self.assertEqual(wire.receive(sock)[10], 0x12)
                check_credit(8)

            # A fragment can end inside the section descriptor. Neither partial
            # delivery may be visible until its final transfer commits.
            start(0, 0, b"\0\x53")
            # Echo on a partially transferred link must not create new credit.
            sock.sendall(wire.frame(0x13, 10, b"\x43\x52\x7f\x52\x01\x52\x7e\x43\x52\x01\x43\x40\x42\x41"))
            check_credit(7)
            start(1, 1, b"\0\x53\x75\xa0\x03t")
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            sock.sendall(wire.frame(0x14, 1, b"\x52\x01", payload=b"wo"))
            accepted(1)
            sock.sendall(wire.frame(0x14, 1, b"\x43", payload=b"\x75\xa0\x03one"))
            accepted(0)
            check_credit(8)  # Fourth transfer across both links.
            for expected in [b"two", b"one"]:
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], expected)

            start(0, 2, b"\0\x53\x75\xa0\x03")
            # Aborted takes precedence over more. No disposition is sent.
            abort = b"\x43\x40\x40\x40\x40\x41\x40\x40\x40\x41"
            sock.sendall(wire.frame(0x14, 10, abort, payload=b"bad"))
            check_credit(8)
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

            start(0, 3, b"\0\x53\x75\xb0\0\x10\0\0")
            for _ in range(8):
                sock.sendall(wire.frame(0x14, 6, b"\x43\x40\x40\x40\x40\x41", payload=b"x" * 120000))
                self.assertEqual(wire.receive(sock)[10], 0x13)
            sock.sendall(wire.frame(0x14, 1, b"\x43", payload=b"x" * 88576))
            self.assertIn(b"amqp:link:message-size-exceeded", wire.receive(sock))
            self.assertEqual(wire.receive(sock)[10], 0x13)
            sock.sendall(wire.frame(0x16, 2, b"\x43\x41"))
            start(1, 4, b"\0\x53\x75\xa0\x02")
            sock.sendall(wire.frame(0x14, 1, b"\x52\x01", payload=b"ok"))
            accepted(4)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"ok")
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_proton_receiver(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver("/queues/work")
                self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 1)
                for data in [b"hi", b"", bytes(range(256)) * 3000]:
                    ch.basic_publish("", "work", data)
                    received = receiver.receive()
                    self.assertEqual(bytes(received.body), data)
                    receiver.accept()
                props = pika.BasicProperties(content_type="text/plain", content_encoding="utf-8",
                                             priority=7, delivery_mode=2, message_id="id-1",
                                             correlation_id="corr", reply_to="reply/1", app_id="team",
                                             timestamp=1700000000)
                ch.basic_publish("", "work", b"metadata", props)
                received = receiver.receive()
                self.assertEqual(bytes(received.body), b"metadata")
                self.assertEqual(received.content_type, "text/plain")
                self.assertEqual(received.content_encoding, "utf-8")
                self.assertEqual(received.priority, 7)
                self.assertTrue(received.durable)
                self.assertEqual(received.id, "id-1")
                self.assertEqual(received.correlation_id, "corr")
                self.assertEqual(received.reply_to, "/queues/reply%2F1")
                self.assertEqual(received.group_id, "team")
                self.assertEqual(received.creation_time, 1700000000)
                receiver.accept()
                ch.basic_publish("", "work", b"retry")
                received = receiver.receive()
                self.assertEqual(bytes(received.body), b"retry")
                receiver.release(delivered=False)
                again = receiver.receive()
                self.assertEqual(bytes(again.body), b"retry")
                self.assertEqual(again.delivery_count, 1)
                receiver.reject()
                ch.basic_publish("", "work", b"unfinished")
                received = receiver.receive()
                self.assertEqual(bytes(received.body), b"unfinished")
                receiver.close()
                self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 0)
                method, _, body = ch.basic_get("work", auto_ack=True)
                self.assertTrue(method.redelivered)
                self.assertEqual(body, b"unfinished")
                self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            finally:
                client.close()

    def test_proton_metadata_across_protocols(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                headers = {"traceparent": "00-" + "ab"*16 + "-" + "01"*8 + "-01",
                           "tracestate": "a=b,c=d", "code": -12, "ok": True,
                           "note": "é"*900}
                payload = b"abc" * 100000
                sender.send(Message(body=payload, properties=headers, durable=True, priority=7,
                                    annotations={symbol("x-region"): "eu"}, id="id-1",
                                    reply_to="/queues/reply%2F1", correlation_id="corr",
                                    content_type="text/plain", content_encoding="utf-8",
                                    group_id="team", creation_time=1700000000))
                method, props, body = ch.basic_get("work")
                self.assertEqual(body, payload)
                self.assertEqual(props.headers, {**headers, "x-region": "eu", "x-amqp-binary-value": True})
                self.assertEqual((props.delivery_mode, props.priority, props.message_id), (2, 7, "id-1"))
                self.assertEqual((props.correlation_id, props.reply_to), ("corr", "reply/1"))
                self.assertEqual((props.content_type, props.content_encoding), ("text/plain", "utf-8"))
                self.assertEqual((props.app_id, props.timestamp), ("team", 1700000000))
                ch.basic_reject(method.delivery_tag, requeue=True)
                ch.basic_publish("", "work", payload, props)
                receiver = client.create_receiver("/queues/work", name="metadata-receiver")
                for count in (1, 0):
                    received = receiver.receive()
                    self.assertEqual(received.delivery_count, count)
                    self.assertEqual(received.id, "id-1")
                    self.assertEqual(received.properties, headers)
                    self.assertEqual(received.annotations[symbol("x-region")], "eu")
                    self.assertEqual(bytes(received.body), payload)
                    receiver.accept()
                receiver.close()
                with self.assertRaises(LinkDetached):
                    sender.send(Message(body=b"over", properties={"huge": "x"*4100}))
                self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            finally:
                client.close()

    def test_relay_transactional_rejection(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("q")
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender(None)
                handler = TxEvents()
                tx = client.container.declare_transaction(client.conn, handler)
                client.wait(lambda: handler.result is not None)
                self.assertEqual(handler.result, "declared")
                for address, outcome in [("/queues/q", 0x24), ("/queues/absent", 0x25)]:
                    delivery = tx.send(sender.link, Message(address=address, body=b"staged"))
                    client.wait(lambda: delivery.settled)
                    self.assertEqual(delivery.remote.data[1].descriptor, outcome)
                handler.result = None
                tx.commit()
                client.wait(lambda: handler.result is not None)
                self.assertEqual(handler.result, "committed")
                self.assertEqual(ch.basic_get("q", auto_ack=True)[2], b"staged")
                sender.send(Message(address="/queues/q", body=b"next"))
                self.assertEqual(ch.basic_get("q", auto_ack=True)[2], b"next")
            finally:
                client.close()

    def test_proton_anonymous_relay(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("events", "direct")
            ch.queue_declare("q")
            ch.queue_bind("q", "events", "ok")
            ch.queue_declare("other")
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                self.assertIn(symbol("ANONYMOUS-RELAY"), client.conn.remote_offered_capabilities)
                sender = client.create_sender(None)
                self.assertIsNone(sender.link.remote_target.address)
                for address in (None, "absent", "/queues/absent", "/exchanges/missing", "/queues/%zz"):
                    with self.assertRaises(SendException) as err:
                        sender.send(Message(address=address, body=b"reject"))
                    self.assertEqual(err.exception.state, 0x25)
                for address, subject, queue, payload in [
                    ("/exchanges/events", "ok", "q", b"subject" * 40000),
                    ("other", "ignored", "other", b"plain"),
                    ("/exchanges/events/ok", "ignored", "q", b"fixed"),
                    ("/queues/other", None, "other", b"queue"),
                ]:
                    sender.send(Message(address=address, subject=subject, body=payload))
                    self.assertEqual(ch.basic_get(queue, auto_ack=True)[2], payload)
                ch.queue_delete("other")
                with self.assertRaises(SendException):
                    sender.send(Message(address="other", body=b"gone"))
                ch.queue_declare("other")
                sender.send(Message(address="other", body=b"new queue"))
                self.assertEqual(ch.basic_get("other", auto_ack=True)[2], b"new queue")
                fixed = client.create_sender("/queues/q")
                fixed.send(Message(address="/queues/other", body=b"pinned"))
                self.assertEqual(ch.basic_get("q", auto_ack=True)[2], b"pinned")
                self.assertIsNone(ch.basic_get("other")[0])
            finally:
                client.close()

    def test_proton_exchange_graph(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("events/us", exchange_type="topic", durable=True)
            ch.exchange_declare("relay", exchange_type="fanout", internal=True, durable=True)
            ch.exchange_bind("relay", "events/us", "job.*")
            ch.exchange_bind("events/us", "relay", "")
            for name in ("left", "right"):
                ch.queue_declare(name, durable=True)
                ch.queue_bind(name, "relay", "")
            ch.queue_bind("left", "events/us", "job.*")
            ch.queue_bind("right", "events/us", "")
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                for address in ("/exchanges/absent", "/exchanges/relay"):
                    with self.assertRaises(LinkDetached):
                        client.create_sender(address)
                explicit = client.create_sender("/exchanges/events%2Fus/job.a%2Fb")
                subject = client.create_sender("/exchanges/events%2Fus")
                with self.assertRaises(SendException):
                    subject.send(Message(body=b"no match", subject="miss"))
                for sender, key, payload in [(explicit, "job.a/b", b"fixed"),
                                             (subject, "job.blue", b"abc" * 100000)]:
                    sender.send(Message(body=payload, subject="job.blue", id="m1",
                                        properties={"traceparent": "opaque"}))
                    for name in ("left", "right"):
                        method, props, body = ch.basic_get(name, auto_ack=True)
                        self.assertEqual((method.exchange, method.routing_key), ("events/us", key))
                        self.assertEqual((props.message_id, props.headers), ("m1", {
                            "traceparent": "opaque", "x-amqp-subject": "job.blue", "x-amqp-binary-value": True}))
                        self.assertEqual(body, payload)
                        self.assertIsNone(ch.basic_get(name, auto_ack=True)[0])
                subject.send(Message(body=b"empty"))
                method, _, body = ch.basic_get("right", auto_ack=True)
                self.assertEqual((method.routing_key, body), ("", b"empty"))
                self.assertIsNone(ch.basic_get("left", auto_ack=True)[0])
                ch.exchange_delete("events/us")
                ch.exchange_declare("events/us", exchange_type="fanout", durable=True)
                ch.queue_bind("left", "events/us", "")
                with self.assertRaises((SendException, LinkDetached)):
                    explicit.send(Message(body=b"stale"))
                self.assertIsNone(ch.basic_get("left", auto_ack=True)[0])
            finally:
                client.close()

    def test_proton_exchange_headers_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.queue_bind("work", "amq.headers", "", arguments={"region": "eu"})
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/exchanges/amq.headers")
                with self.assertRaises(SendException):
                    sender.send(Message(body=b"no", properties={"region": "us"}))
                self.sql.execute("""
                    CREATE FUNCTION amqp.abort_graph() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'rollback at commit'; END $$;
                    CREATE CONSTRAINT TRIGGER fail_graph AFTER INSERT ON amqp.messages_1
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_graph()
                """)
                with self.assertRaises(SendException):
                    sender.send(Message(body=b"failed", properties={"region": "eu"}))
                self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
                self.sql.execute("DROP TRIGGER fail_graph ON amqp.messages_1")
                sender.send(Message(body=b"retry", properties={"region": "eu"}))
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"retry")
            finally:
                client.close()

    def test_ttl_zero_waiting_receiver(self):
        flags = ("--test-mode", "--postgres")
        with broker(binary, *flags) as first, broker(binary, *flags) as second, connect(first) as c, wire.connect(second) as sock:
            ch = c.channel()
            ch.confirm_delivery()
            ch.queue_declare("work", arguments={"x-message-ttl": 0})
            self.open_session(sock)
            self.source(sock, 0, credit=0)
            ch.basic_publish("", "work", b"no-credit")
            self.assertIsNone(self.sql.execute("SELECT handoff_seq FROM amqp.dispatch").fetchone()[0])
            sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x01"))
            for _ in range(60):
                ready = self.sql.execute("SELECT ready_until>clock_timestamp() FROM amqp.subscriptions").fetchone()[0]
                if ready:
                    break
                time.sleep(.025)
            self.assertTrue(ready)
            ch.basic_publish("", "work", b"waiting")
            self.assertTrue(wire.receive(sock).endswith(b"waiting"))
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 1))
            sock.sendall(wire.frame(0x16, 2, b"CA"))
            self.assertEqual(wire.receive(sock)[10], 0x16)
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_ttl_fanout_and_admission(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.confirm_delivery()
            args = {"x-message-ttl": 0, "x-max-length": 1, "x-max-length-bytes": 8,
                    "x-overflow": "reject-publish"}
            ch.queue_declare("short", durable=True, arguments=args)
            ch.queue_declare("long", durable=True, arguments={"x-message-ttl": 60000})
            for name in ("short", "long"):
                ch.queue_bind(name, "amq.fanout", "")
            for data in (b"one", b"two"):
                ch.basic_publish("amq.fanout", "", data, pika.BasicProperties(expiration="30000"))
            self.assertEqual(ch.queue_declare("short", passive=True).method.message_count, 0)
            self.assertIsNone(ch.basic_get("short", auto_ack=True)[0])
            for data in (b"one", b"two"):
                _, properties, body = ch.basic_get("long", auto_ack=True)
                self.assertEqual((properties.expiration, body), ("30000", data))
            ch.basic_publish("", "long", b"expired", pika.BasicProperties(expiration="0"))
            ch.basic_publish("", "long", b"keep")
            self.assertEqual(ch.basic_get("long", auto_ack=True)[2], b"keep")
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                c.channel().queue_declare("short", durable=True, arguments={**args, "x-message-ttl": 1})
            self.assertEqual(error.exception.reply_code, 406)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                c.channel().queue_declare("invalid", arguments={"x-message-ttl": -1})
            self.assertEqual(error.exception.reply_code, 406)

    def test_ttl_invalid_message_expiration(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            for value in ["-1", "3.5", "9007199254740992", "1s", ""]:
                invalid = c.channel()
                invalid.confirm_delivery()
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    invalid.basic_publish("", "work", b"bad", pika.BasicProperties(expiration=value))
                self.assertEqual(error.exception.reply_code, 406)
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_ttl_legacy_expiration(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            # Schema 10 allowed opaque Basic expiration strings with no deadline.
            sender, = self.sql.execute(
                "INSERT INTO amqp.publishers(vhost) SELECT id FROM amqp.vhosts RETURNING id"
            ).fetchone()
            self.sql.execute(
                "SELECT amqp.publish(%s,1,ARRAY[id],'','work',%s,'legacy') FROM amqp.queues",
                (sender, b"\x01\0\x02-1"))
            _, props, body = ch.basic_get("work", auto_ack=True)
            self.assertEqual((props.expiration, body), ("-1", b"legacy"))

    def test_ttl_requeue_restart_and_idle(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"leased", pika.BasicProperties(expiration="600"))
            first, _, body = ch.basic_get("work")
            self.assertEqual(body, b"leased")
            ch.basic_publish("", "work", b"idle", pika.BasicProperties(expiration="50"))
            for _ in range(80):
                if self.sql.execute("SELECT ready FROM amqp.dispatch").fetchone() == (0,):
                    break
                c.sleep(0.05)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 1))
            c.sleep(0.65)
            ch.basic_reject(first.delivery_tag, requeue=True)
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            ch.basic_publish("", "work", b"old", pika.BasicProperties(expiration="200"))
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            c.sleep(0.25)
            self.assertIsNone(c.channel().basic_get("work", auto_ack=True)[0])
            self.assertEqual(self.sql.execute("SELECT ready,leased,live_bytes FROM amqp.dispatch").fetchone(),
                             (0, 0, 0))

    def test_ttl_cross_protocol(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work", name="writer")
                sender.send(Message(body=b"expire", ttl=0.1))
                sender.send(Message(body=b"converted", ttl=30))
                c.sleep(0.2)
                _, props, body = ch.basic_get("work", auto_ack=True)
                self.assertEqual((props.expiration, body), ("30000", b"converted"))
                ch.basic_publish("", "work", b"remaining", pika.BasicProperties(expiration="30000"))
                c.sleep(0.1)
                receiver = client.create_receiver("/queues/work", name="reader")
                message = receiver.receive()
                self.assertEqual(bytes(message.body), b"remaining")
                self.assertGreater(message.ttl, 0)
                self.assertLess(message.ttl, 30)
                receiver.accept()
            finally:
                client.close()

    def test_queue_policy_delivery_admin(self):
        cmd = self.vhost_cmd
        base = ("set-policy", "/", "retry", "^work$", "0", "-", "-")
        for options in [("--delivery-limit", "-2"), ("--delivery-limit", str(1<<31)),
                        ("--dead-letter-exchange", "a"*256), ("--dead-letter-routing-key", "q"),
                        ("--dead-letter-exchange", "", "--dead-letter-routing-key", "π"*128),
                        ("--delivery-limit", "1", "--delivery-limit", "2")]:
            cmd(*base, *options, expected=2)
        cmd(*base, "--delivery-limit", "-1", "--dead-letter-exchange", "",
            "--dead-letter-routing-key", "q'π", "--max-length-bytes", "12",
            "--consumer-timeout", "999", "--expires", "60000")
        rule, = json.loads(cmd("list-policies", "/"))
        self.assertEqual((rule["delivery-limit"],rule["dead-letter-exchange"],rule["dead-letter-routing-key"]),
                         (-1,"","q'π"))

    def test_queue_policy_delivery_and_management(self):
        cmd = self.vhost_cmd
        cmd("set-policy", "/", "retry", "^work$", "1", "-", "-", "--delivery-limit", "1",
            "--dead-letter-exchange", "", "--dead-letter-routing-key", "sink")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("sink")
            ch.queue_declare("work", durable=True)
            self.open_session(sock)
            self.management_pair(sock)
            self.management_send(sock, 0, "GET", "/queues/work")
            self.assertEqual(self.management_receive(sock, 0)["arguments"], {"x-queue-type": "classic"})
            ch.queue_declare("work", durable=True)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as mismatch:
                c.channel().queue_declare("work", durable=True, arguments={"x-delivery-limit": 1})
            self.assertEqual(mismatch.exception.reply_code, 406)
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"retry")
            first = ch.basic_get("work")[0]
            ch.basic_nack(first.delivery_tag, requeue=True)
            method, props, _ = ch.basic_get("work")
            self.assertEqual(props.headers["x-delivery-count"], 0)
            ch.basic_reject(method.delivery_tag, requeue=True)
            method, props, _ = ch.basic_get("work")
            self.assertEqual(props.headers["x-delivery-count"], 1)
            cmd("set-operator-policy", "/", "hard", "^work$", "0", "-", "-", "--delivery-limit", "0")
            ch.basic_reject(method.delivery_tag, requeue=True)
            method, props, body = self.dead_get(c,ch,"sink")
            self.assertEqual((body,props.headers["x-first-death-reason"]), (b"retry","delivery_limit"))
            ch.basic_ack(method.delivery_tag)
            cmd("clear-operator-policy", "/", "hard")
            cmd("clear-policy", "/", "retry")
            ch.queue_declare("work", durable=True)
            ch.basic_publish("", "work", b"plain")
            self.assertFalse(ch.basic_get("work", auto_ack=True)[1].headers)

    def test_queue_policy_delivery_pending_restart(self):
        cmd = self.vhost_cmd
        cmd("set-policy", "/", "dl", "^work$", "1", "-", "-", "--dead-letter-exchange", "late",
            "--dead-letter-routing-key", "old")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"before")
            ch.basic_reject(ch.basic_get("work")[0].delivery_tag, requeue=False)
            ch.queue_declare("work", passive=True)
            self.assertEqual(self.sql.execute("SELECT target,target_key FROM amqp.dead_letters").fetchone(),
                             ("late",b"old"))
            cmd("set-policy", "/", "dl", "^work$", "1", "-", "-", "--dead-letter-exchange", "late")
            ch.basic_publish("", "work", b"after")
            ch.basic_reject(ch.basic_get("work")[0].delivery_tag, requeue=False)
            ch.queue_declare("work", passive=True)
            cmd("clear-policy", "/", "dl")
            self.assertEqual(self.sql.execute("SELECT pending FROM amqp.dead_sources").fetchone(), (2,))
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("late", "direct")
            for key, expected in [("old", b"before"), ("work", b"after")]:
                ch.queue_declare("sink."+key)
                ch.queue_bind("sink."+key,"late",key)
                method, _, body = self.dead_get(c,ch,"sink."+key)
                self.assertEqual((method.exchange,method.routing_key,body), ("late",key,expected))
                ch.basic_ack(method.delivery_tag)
            self.assertEqual(self.sql.execute("SELECT pending FROM amqp.dead_sources").fetchone(), (0,))

    def test_queue_policy_delivery_operator_and_modified(self):
        cmd = self.vhost_cmd
        cmd("set-policy", "/", "ordinary", "^work$", "1", "-", "-", "--dead-letter-exchange", "missing")
        args = {"x-queue-type": "quorum", "x-delivery-limit": -1,
                "x-dead-letter-exchange": "", "x-dead-letter-routing-key": "client"}
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments=args)
            ch.queue_declare("client")
            ch.queue_declare("operator")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=2, second=True)
            self.activity_flow(sock, True, 2)
            ch.basic_publish("", "work", b"poison")
            self.assertTrue(wire.receive(sock).endswith(b"poison"))
            cmd("set-operator-policy", "/", "override", "^work$", "0", "-", "-", "--delivery-limit", "0",
                "--dead-letter-exchange", "", "--dead-letter-routing-key", "operator")
            for tag, failed in enumerate([False, True]):
                modified = bytes.fromhex("005327c00201") + bytes([0x41 if failed else 0x42])
                sock.sendall(wire.frame(0x15, 5, bytes([0x41,0x52,tag,0x40,0x42]) + modified))
                self.assertEqual(wire.receive(sock)[10], 0x15)
                if not failed:
                    self.assertTrue(wire.receive(sock).endswith(b"poison"))
            method, props, body = self.dead_get(c,ch,"operator")
            self.assertEqual((body,props.headers["x-first-death-reason"]), (b"poison","delivery_limit"))
            ch.basic_ack(method.delivery_tag)
            cmd("clear-operator-policy", "/", "override")
            ch.queue_declare("work", durable=True, arguments=args)
            ch.basic_publish("", "work", b"restored")
            ch.basic_reject(ch.basic_get("work")[0].delivery_tag, requeue=False)
            method, _, body = self.dead_get(c,ch,"client")
            self.assertEqual(body,b"restored")
            ch.basic_ack(method.delivery_tag)

    def test_queue_policy_byte_admin(self):
        cmd = self.vhost_cmd
        base = ("set-policy", "/", "bytes", "^work", "1", "-", "-", "--max-length-bytes")
        for options in [("-1",), (str(1<<63),), ("3", "--max-length-bytes", "2"), (), ("bad",)]:
            cmd(*base, *options, expected=2)
        cmd(*base, str((1<<63)-1), "--consumer-timeout", "5000", "--expires", "60000")
        rule, = json.loads(cmd("list-policies", "/"))
        self.assertEqual((rule["max-length-bytes"], rule["expires"], rule["consumer-timeout"]),
                         ((1<<63)-1, 60000, 5000))
        cmd(*base, "0")
        rule, = json.loads(cmd("list-policies", "/"))
        self.assertEqual(rule["max-length-bytes"], 0)

    def test_queue_policy_byte_live_and_restart(self):
        cmd = self.vhost_cmd
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            for body in (b"leased", b"first", b"last"):
                ch.basic_publish("", "work", body, pika.BasicProperties(headers={"note": "x"*512}))
            tag = ch.basic_get("work")[0].delivery_tag
            cmd("set-policy", "/", "bytes", "^work$", "1", "-", "drop-head", "--max-length-bytes", "4")
            self.assertEqual(ch.queue_declare("work", durable=True).method.message_count, 1)
            ch.basic_nack(tag, requeue=True)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"last")
            cmd("set-policy", "/", "bytes", "^work$", "1", "-", "reject-publish", "--max-length-bytes", "4")
            ch.basic_publish("", "work", b"1234")
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("", "work", b"5")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                with self.assertRaises(SendException):
                    sender.send(Message(body=b"5"))
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"1234")
                sender.send(Message(body=b"abcd"))
                cmd("clear-policy", "/", "bytes")
                sender.send(Message(body=b"efghi"))
                self.assertEqual(ch.queue_purge("work").method.message_count, 2)
                self.assertEqual(self.sql.execute("SELECT ready_bytes,max_bytes FROM amqp.dispatch").fetchone(),
                                 (0, None))
            finally:
                client.close()

    def test_queue_policy_byte_precedence(self):
        cmd = self.vhost_cmd
        cmd("set-policy", "/", "base", "^work$", "1", "-", "reject-publish", "--max-length-bytes", "6")
        args = {"x-max-length-bytes": 5, "x-queue-type": "quorum"}
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments=args)
            ch.confirm_delivery()
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("", "work", b"123456")
            ch.basic_publish("", "work", b"12345")
            cmd("set-operator-policy", "/", "hard", "^work$", "0", "-", "drop-head", "--max-length-bytes", "0")
            self.assertEqual(ch.queue_declare("work", durable=True, arguments=args).method.message_count, 0)
            ch.basic_publish("", "work", b"")
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"")
            cmd("clear-operator-policy", "/", "hard")
            cmd("clear-policy", "/", "base")
            ch.basic_publish("", "work", b"123456")
            self.assertIsNone(ch.basic_get("work")[0])
            self.assertEqual(self.sql.execute("SELECT ready_bytes,max_bytes FROM amqp.dispatch").fetchone(), (0, 5))

    def test_queue_policy_timer_admin(self):
        cmd = self.vhost_cmd
        base = ("set-policy", "/", "timers", "^work", "1", "-", "-")
        for options in [("--expires", "0"), ("--expires", str(1<<53)),
                        ("--consumer-timeout", "0"), ("--consumer-timeout", str(1<<32)),
                        ("--expires", "1", "--expires", "2"), ("--expires", "1", "--consumer-timeout"),
                        ("--consumer-timeout", "10", "--consumer-timeout", "15"), ("--bad", "1")]:
            cmd(*base, *options, expected=2)
        cmd(*base, "--expires", str((1<<53)-1), "--consumer-timeout", str((1<<32)-1))
        self.assertEqual(json.loads(cmd("list-policies", "/")), [{
            "name": "timers", "pattern": "^work", "priority": 1, "max-length": None, "max-length-bytes": None,
            "delivery-limit": None, "dead-letter-exchange": None, "dead-letter-routing-key": None,
            "overflow": None, "expires": (1<<53)-1, "consumer-timeout": (1<<32)-1}])
        cmd("set-policy", "/", "timers", "^work", "1", "5", "drop-head")
        rule, = json.loads(cmd("list-policies", "/"))
        self.assertEqual((rule["expires"], rule["consumer-timeout"]), (None, None))

    def test_queue_policy_timers_management(self):
        args = {"x-expires": 120000, "x-consumer-timeout": 90000, "x-queue-type": "classic"}
        self.vhost_cmd("set-policy", "/", "normal", "^work$", "1", "2", "reject-publish",
                       "--consumer-timeout", "75000", "--expires", "60000")
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, connect(port) as c:
            self.open_session(sock)
            self.management_pair(sock)
            self.management_send(sock, 0, "PUT", "/queues/work", {"arguments": args})
            self.assertEqual(self.management_receive(sock, 0)["arguments"], args)
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments=args)
            self.vhost_cmd("set-operator-policy", "/", "cap", "^work$", "0", "-", "-",
                           "--expires", "30000", "--consumer-timeout", "20000")
            self.management_send(sock, 1, "GET", "/queues/work")
            self.assertEqual(self.management_receive(sock, 1)["arguments"], args)
            ch.queue_declare("work", durable=True, arguments=args)
            for changed in [{"x-expires": 30000}, {"x-consumer-timeout": 20000}]:
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("work", durable=True, arguments={**args, **changed})
                self.assertEqual(error.exception.reply_code, 406)
            ch.confirm_delivery()
            ch.basic_publish("", "work", b"one")
            tag = ch.basic_get("work")[0].delivery_tag
            self.assertEqual(self.sql.execute("""
                SELECT q.idle_ms,o.deadline_ns-o.issued_ns FROM amqp.queues q
                JOIN amqp.outstanding o ON o.queue_id=q.id""").fetchone(), (30000, 20000000000))
            self.vhost_cmd("clear-operator-policy", "/", "cap")
            self.assertEqual(self.sql.execute("SELECT idle_ms,policy_timeout FROM amqp.queues").fetchone(),
                             (60000, 75000))
            ch.basic_ack(tag)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            c.channel().queue_declare("work", durable=True, arguments=args)
            self.vhost_cmd("clear-policy", "/", "normal")
            self.assertEqual(self.sql.execute("SELECT idle_ms,policy_timeout,consumer_timeout FROM amqp.queues")
                             .fetchone(), (120000, None, 90000))

    def test_queue_policy_expiry_after_link_close(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                receiver = client.create_receiver("/queues/work", name="reader", credit=1)
                self.vhost_cmd("set-policy", "/", "temporary", "^work$", "1", "-", "-", "--expires", "250")
                ch.queue_declare("work", durable=True)
                c.sleep(0.4)
                self.assertEqual(self.sql.execute("SELECT idle_ms,idle_until FROM amqp.queues").fetchone(),
                                 (250, None))
                receiver.close()
            finally:
                client.close()
            for _ in range(80):
                if not self.sql.execute("SELECT id FROM amqp.queues").fetchone():
                    break
                c.sleep(0.05)
            self.assertIsNone(self.sql.execute("SELECT id FROM amqp.queues").fetchone())

    def test_queue_policy_timeout_release(self):
        self.vhost_cmd("set-policy", "/", "timeout", "^work$", "1", "-", "-", "--consumer-timeout", "400")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c, wire.connect(port) as sock:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            self.open_session(sock)
            self.source(sock, 0, credit=2)
            ch.basic_publish("", "work", b"retry")
            self.assertTrue(wire.receive(sock).endswith(b"retry"))
            release = wire.receive(sock)
            self.assertEqual(release[10], 0x15)
            self.assertTrue(release.endswith(bytes.fromhex("00532645")))
            self.assertTrue(wire.receive(sock).endswith(b"retry"))
            sock.sendall(wire.frame(0x15, 5, bytes.fromhex("415201404200532445")))
            self.assertEqual(wire.receive(sock)[10], 0x15)
            self.assertEqual(self.sql.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_queue_policy_live_and_restart(self):
        cmd = self.vhost_cmd
        cmd("add-vhost", "blue")
        cmd("set-policy", "blue", "other", ".*", "99", "0", "reject-publish")
        cmd("set-policy", "/", "base", "^orders", "1", "3", "drop-head")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("orders", durable=True)
            ch.queue_declare("elsewhere")
            ch.confirm_delivery()
            for body in [b"one", b"two", b"three", b"four"]:
                ch.basic_publish("", "orders", body)
                ch.basic_publish("", "elsewhere", body)
            self.assertEqual(ch.queue_declare("elsewhere", passive=True).method.message_count, 4)
            self.assertEqual(ch.queue_declare("orders", durable=True).method.message_count, 3)
            cmd("set-policy", "/", "priority", "^orders$", "2", "2", "drop-head")
            self.assertEqual(ch.queue_declare("orders", durable=True).method.message_count, 2)
            cmd("set-operator-policy", "/", "hard", "^orders", "0", "1", "reject-publish")
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("", "orders", b"full")
            self.assertEqual(ch.basic_get("orders", auto_ack=True)[2], b"three")
            self.assertEqual(ch.basic_get("orders", auto_ack=True)[2], b"four")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("orders", durable=True)
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/orders")
                sender.send(Message(body=b"five"))
                with self.assertRaises(SendException):
                    sender.send(Message(body=b"six"))
                cmd("clear-operator-policy", "/", "hard")
                sender.send(Message(body=b"six"))
                cmd("clear-policy", "/", "priority")
                sender.send(Message(body=b"seven"))
                self.assertEqual(ch.queue_declare("orders", durable=True).method.message_count, 3)
                cmd("clear-policy", "/", "base")
                sender.send(Message(body=b"eight"))
                self.assertEqual(ch.queue_declare("orders", durable=True).method.message_count, 4)
            finally:
                client.close()

    def test_queue_policy_precedence(self):
        cmd = self.vhost_cmd
        cmd("set-policy", "/", "a", "^a", "1", "2", "drop-head")
        cmd("set-policy", "/", "b", ".*", "1", "0", "reject-publish")
        self.assertEqual([p["name"] for p in json.loads(cmd("list-policies", "/"))], ["a", "b"])
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            args = {"x-queue-type": "quorum", "x-overflow": "reject-publish", "x-max-length": 1}
            ch.queue_declare("abc", durable=True, arguments=args)
            ch.confirm_delivery()
            ch.basic_publish("", "abc", b"one")
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("", "abc", b"two")
            cmd("set-operator-policy", "/", "op", ".*", "-1", "5", "drop-head")
            ch.basic_publish("", "abc", b"two")
            self.assertEqual(ch.basic_get("abc", auto_ack=True)[2], b"two")
            cmd("set-operator-policy", "/", "op", ".*", "-1", "0", "-")
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("", "abc", b"three")
            ch.queue_declare("abc", durable=True, arguments=args)
            cmd("clear-operator-policy", "/", "op")
            ch.basic_publish("", "abc", b"four")
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker):
                ch.queue_declare("abc", durable=True, arguments={**args, "x-max-length": 2})

    def test_queue_policy_dead_letters(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-dead-letter-exchange": "late",
                                                "x-max-length": 0, "x-overflow": "reject-publish-dlx"})
            ch.confirm_delivery()
            self.vhost_cmd("set-operator-policy", "/", "plain", ".*", "0", "-", "reject-publish")
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("", "work", b"reject")
            self.assertEqual(self.sql.execute("SELECT pending FROM amqp.dead_sources").fetchone(), (0,))
            self.vhost_cmd("clear-operator-policy", "/", "plain")
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("", "work", b"forward")
            self.assertEqual(self.sql.execute("SELECT pending FROM amqp.dead_sources").fetchone(), (1,))

    def test_queue_policy_validation_and_atomicity(self):
        cmd = self.vhost_cmd
        for args in [("[", "1", "3", "-"), (".*", "1", "-1", "-"), (".*", "1", "-", "-"),
                     (".*", "1", "-", "bad"), (".*", "2147483648", "0", "-")]:
            cmd("set-policy", "/", "invalid", *args, expected=2)
        cmd("set-policy", "missing", "unknown", ".*", "1", "1", "-", expected=1)
        cmd("clear-policy", "/", "missing", expected=1)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("small")
            ch.queue_declare("large")
            ch.basic_publish("", "small", b"keep")
            for _ in range(257):
                ch.basic_publish("", "large", b"keep")
            self.assertEqual(ch.queue_declare("large", passive=True).method.message_count, 257)
            cmd("set-policy", "/", "shrink", ".*", "1", "0", "drop-head", expected=1)
            self.assertEqual(json.loads(cmd("list-policies", "/")), [])
            self.assertEqual(ch.queue_declare("large", passive=True).method.message_count, 257)
            self.assertEqual(ch.basic_get("small", auto_ack=True)[2], b"keep")
            cmd("set-policy", "/", "shrink", ".*", "1", "1", "drop-head")
            self.assertEqual(ch.queue_declare("large", passive=True).method.message_count, 1)

    def test_queue_limits_drop_head(self):
        args = {"x-max-length": 2, "x-max-length-bytes": 5, "x-overflow": "drop-head"}
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments=args)
            ch.queue_declare("work", durable=True, arguments=dict(reversed(list(args.items()))))
            ch.confirm_delivery()
            props = pika.BasicProperties(headers={"large": "a" * 100})
            for body in (b"abc", b"d", b"e"):
                ch.basic_publish("", "work", body, props)
            self.assertEqual(self.sql.execute("SELECT ready,ready_bytes FROM amqp.dispatch").fetchone(), (2, 2))
            tag, _, body = ch.basic_get("work")
            self.assertEqual(body, b"d")
            ch.basic_publish("", "work", b"fghi")
            self.assertEqual(self.sql.execute("SELECT ready,ready_bytes,leased FROM amqp.dispatch").fetchone(),
                             (2, 5, 1))
            ch.basic_nack(tag.delivery_tag, requeue=True)
            self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 2)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"e")
            ch.basic_publish("", "work", b"12345")
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"12345")
            ch.basic_publish("", "work", b"123456")
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            self.assertEqual(self.sql.execute("SELECT ready_bytes,live_bytes,leased FROM amqp.dispatch").fetchone(),
                             (0, 0, 0))
            ch.basic_publish("", "work", b"abc")
            ch.queue_purge("work")
            ch.basic_publish("", "work", b"abcd")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True, arguments=args)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"abcd")
            ch.queue_declare("empty", arguments={"x-max-length": 0})
            ch.confirm_delivery()
            ch.basic_publish("", "empty", b"drop")
            self.assertIsNone(ch.basic_get("empty", auto_ack=True)[0])

    def test_queue_limits_partial_rejection(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("small", arguments={"x-max-length": 1, "x-max-length-bytes": 4,
                                                "x-overflow": "reject-publish"})
            ch.queue_declare("large")
            for name in ("small", "large"):
                ch.queue_bind(name, "amq.fanout", "")
            ch.confirm_delivery()
            ch.basic_publish("", "small", b"keep")
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("amq.fanout", "", b"two", mandatory=True)
            self.assertEqual(ch.basic_get("large", auto_ack=True)[2], b"two")
            tag, _, body = ch.basic_get("small")
            self.assertEqual(body, b"keep")
            ch.basic_publish("", "small", b"next")
            ch.basic_ack(tag.delivery_tag)
            self.assertEqual(ch.basic_get("small", auto_ack=True)[2], b"next")
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("", "small", b"oversized")
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/small")
                with self.assertRaises(SendException):
                    sender.send(Message(body=b"oversized"))
                sender.send(Message(body=b"ok"))
                self.assertEqual(ch.basic_get("small", auto_ack=True)[2], b"ok")
            finally:
                client.close()

    def test_queue_limits_invalid_and_inequivalent(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", arguments={"x-max-length": 1})
            for args in [{}, {"x-max-length": 2}, {"x-max-length": -1},
                         {"x-max-length": True}, {"x-max-length-bytes": "42"},
                         {"x-overflow": "unknown"}, {"unknown": 2}]:
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("work", arguments=args)
                self.assertEqual(error.exception.reply_code, 406)
            ch.queue_declare("work", passive=True)

    def test_proton_binary_to_pika(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work/blue", durable=True)
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work%2Fblue")
                for data in [b"hello", b"", bytes(range(256)) * 10, bytes(range(256)) * 3000]:
                    sender.send(Message(body=data))
                    method, _, body = ch.basic_get("work/blue", auto_ack=True)
                    self.assertEqual(method.routing_key, "work/blue")
                    self.assertEqual(body, data)
                sender.close()
            finally:
                client.close()

    def test_proton_commit_failure_and_link_isolation(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/queues/work")
                with self.assertRaises(LinkDetached) as missing:
                    client.create_sender("/queues/absent")
                self.assertIn("amqp:not-found", str(missing.exception))
                self.sql.execute("""
                    CREATE FUNCTION amqp.abort_transfer() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'rollback at commit'; END $$;
                    CREATE CONSTRAINT TRIGGER fail_transfer AFTER INSERT ON amqp.messages_1
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_transfer()
                """)
                with self.assertRaises(SendException):
                    sender.send(Message(body=b"rollback" * 40000))
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.messages").fetchone(), (0,))
                self.sql.execute("DROP TRIGGER fail_transfer ON amqp.messages_1")
                sender.send(Message(body=b"retry"))
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"retry")
                ch.queue_delete("work")
                ch.queue_declare("work", durable=True)
                with self.assertRaises((SendException, LinkDetached)):
                    sender.send(Message(body=b"stale"))
                self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            finally:
                client.close()

    def test_segments_skip_pinned_ranges(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work", durable=True)
                ch.confirm_delivery()
                ch.basic_publish("", "work", b"leased")
                ch.basic_publish("", "work", b"unread")
                tag = ch.basic_get("work")[0].delivery_tag
                self.sql.execute("SELECT setval('amqp.message_seq',65536)")
                ch.basic_publish("", "work", b"next")
                self.wait_segments(c, [1, 65537, 131073])
                self.sql.execute("SELECT setval('amqp.message_seq',131072)")
                ch.basic_publish("", "work", b"latest")
                self.wait_segments(c, [1, 65537, 131073, 196609])
                for body in [b"unread", b"next"]:
                    self.assertEqual(ch.basic_get("work", auto_ack=True)[2], body)
                self.wait_segments(c, [1, 131073, 196609])
                ch.basic_ack(tag)
                self.wait_segments(c, [131073, 196609])
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"latest")

    def test_segments_restart_and_lock_contention(self):
        self.sql.execute("SELECT setval('amqp.message_seq',131071)")
        with self.sql.transaction():
            self.sql.execute("LOCK TABLE ONLY amqp.messages IN ACCESS SHARE MODE")
            with broker(binary, "--test-mode", "--postgres") as port:
                with connect(port) as c:
                    ch = c.channel()
                    ch.queue_declare("work", durable=True)
                    ch.confirm_delivery()
                    ch.basic_publish("", "work", b"boundary")
                    c.sleep(0.35)
                    self.assertEqual(self.sql.execute(
                        "SELECT count(*) FROM amqp.segments").fetchone()[0], 2)
        with broker(binary, "--test-mode", "--postgres") as port, broker(
                binary, "--test-mode", "--postgres"):
            with connect(port) as c:
                self.wait_segments(c, [65537, 131073])
                ch = c.channel()
                ch.confirm_delivery()
                ch.basic_publish("", "work", b"after")
                self.wait_segments(c, [65537, 131073, 196609])
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"boundary")
                self.wait_segments(c, [131073, 196609])
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"after")

    def test_auto_delete_last_consumer_across_instances(self):
        with broker(binary, "--test-mode", "--postgres") as a, broker(
                binary, "--test-mode", "--postgres") as b:
            with connect(a) as c, connect(b) as other:
                first, second = c.channel(), other.channel()
                first.queue_declare("work", auto_delete=True)
                first.basic_publish("", "work", b"before")
                self.assertEqual(first.basic_get("work", auto_ack=True)[2], b"before")
                first.basic_consume("work", lambda *args: None, consumer_tag="first")
                second.basic_consume("work", lambda *args: None, consumer_tag="second")
                first.basic_cancel("first")
                self.assertEqual(first.queue_declare("work", passive=True).method.consumer_count, 1)
                second.basic_cancel("second")
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("work", passive=True)
                self.assertEqual(error.exception.reply_code, 404)
                first.queue_declare("work", auto_delete=True)
                c.sleep(0.35)
                self.assertEqual(first.queue_declare("work", passive=True).method.consumer_count, 0)

    def test_auto_delete_late_ack_and_recreation(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work", auto_delete=True)
                seen = []
                ch.basic_consume("work", lambda _, m, *args: seen.append(m), consumer_tag="job")
                ch.basic_publish("", "work", b"old")
                self.wait_deliveries(c, seen, 1)
                ch.basic_cancel("job")
                ch.queue_declare("work", durable=True)
                ch.basic_publish("", "work", b"new")
                ch.basic_ack(seen[0].delivery_tag)
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"new")
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.retired").fetchone()[0], 0)

    def test_auto_delete_cancel_commit_failure(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work", auto_delete=True)
                ch.basic_consume("work", lambda *args: None, consumer_tag="job")
                self.sql.execute("""
                    CREATE FUNCTION amqp.abort_delete() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'rollback at commit' USING ERRCODE='23514'; END $$;
                    CREATE CONSTRAINT TRIGGER fail_delete AFTER DELETE ON amqp.queues
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_delete()
                """)
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    ch.basic_cancel("job")
                self.assertEqual(error.exception.reply_code, 506)
                self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchall(), [("work",)])
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.subscriptions").fetchone()[0], 1)
                # Failed channel cleanup must leave unrelated channels usable.
                other = c.channel(2)
                self.assertEqual(other.queue_declare("keep").method.queue, "keep")

    def test_auto_delete_channel_error_with_unsettled_delivery(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch, healthy = c.channel(), c.channel()
                ch.queue_declare("work", auto_delete=True)
                healthy.queue_declare("keep")
                seen = []
                ch.basic_consume("work", lambda _, m, *args: seen.append(m), consumer_tag="job")
                ch.basic_publish("", "work", b"unsettled")
                self.wait_deliveries(c, seen, 1)
                # Provoke a server close without sending basic.cancel first.
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    ch.queue_declare("work", auto_delete=False)
                self.assertEqual(error.exception.reply_code, 406)
                self.assertEqual(healthy.queue_declare("keep", passive=True).method.queue, "keep")
                self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchall(), [("keep",)])
                for table in ("subscriptions", "retired", "outstanding"):
                    self.assertIsNone(self.sql.execute(
                        sql.SQL("SELECT 1 FROM amqp.{}").format(sql.Identifier(table))).fetchone())

    def test_auto_delete_transport_loss(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as observer:
                c = connect(port)
                try:
                    ch = c.channel()
                    for name in ("one", "two", "keep"):
                        ch.queue_declare(name, auto_delete=name != "keep")
                        ch.basic_consume(name, lambda *args: None, consumer_tag=name)
                    c._impl._transport._sock.shutdown(socket.SHUT_RDWR)
                    with self.assertRaises(pika.exceptions.AMQPConnectionError):
                        c.process_data_events(time_limit=1)
                finally:
                    if c.is_open:
                        c.close()
                for _ in range(60):
                    if not self.sql.execute("SELECT 1 FROM amqp.subscriptions").fetchone():
                        break
                    observer.sleep(0.05)
                self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchall(), [("keep",)])

    def test_auto_delete_expiry_after_restart(self):
        self.sql.execute("""
            SELECT amqp.declare_queue(id,'abandoned',true,true,''::bytea,4096,8)
            FROM amqp.vhosts WHERE name='/'
        """)
        self.sql.execute("SELECT amqp.subscribe('abandoned',nextval('amqp.instance_id'),1,1,1)")
        self.sql.execute("UPDATE amqp.subscriptions SET expires='-infinity'")
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                for _ in range(60):
                    if not self.sql.execute("SELECT 1 FROM amqp.queues").fetchone():
                        break
                    c.sleep(0.05)
                self.assertIsNone(self.sql.execute("SELECT 1 FROM amqp.queues").fetchone())
                self.assertIsNone(self.sql.execute("SELECT 1 FROM amqp.subscriptions").fetchone())

    def test_exclusive_queue_cannot_claim_shared_name(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("shared", durable=True)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                c.channel().queue_declare("shared", durable=True, exclusive=True)
            self.assertEqual(error.exception.reply_code, 405)
            ch.queue_declare("shared", durable=True)

    def test_exclusive_queue_cross_instance(self):
        with broker(binary, "--test-mode", "--postgres") as a, broker(
                binary, "--test-mode", "--postgres") as b:
            with connect(a) as owner, connect(a) as local, connect(b) as remote:
                ch = owner.channel()
                ch.queue_declare("private", exclusive=True)
                ch.exchange_declare("events")
                ch.queue_bind("private", "events", "key")
                ch.close()
                ch = owner.channel()
                ch.queue_declare("private", exclusive=True)
                self.assertEqual(ch.queue_declare("private", passive=True).method.queue, "private")
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as mismatch:
                    owner.channel().queue_declare("private")
                self.assertEqual(mismatch.exception.reply_code, 406)
                for other in (local, remote):
                    for op in (
                        lambda x: x.queue_declare("private", exclusive=True),
                        lambda x: x.queue_declare("private", passive=True),
                        lambda x: x.queue_declare("private"),
                        lambda x: x.queue_purge("private"),
                        lambda x: x.queue_delete("private"),
                        lambda x: x.queue_bind("private", "events", "key"),
                        lambda x: x.queue_unbind("private", "events", "key"),
                        lambda x: x.basic_get("private"),
                        lambda x: x.basic_consume("private", lambda *args: None),
                    ):
                        with self.subTest(operation=op), self.assertRaises(
                                pika.exceptions.ChannelClosedByBroker) as locked:
                            op(other.channel())
                        self.assertEqual(locked.exception.reply_code, 405)
                pub = remote.channel()
                pub.confirm_delivery()
                pub.basic_publish("", "private", b"default", mandatory=True)
                pub.basic_publish("events", "key", b"bound", mandatory=True)
                for body in (b"default", b"bound"):
                    self.assertEqual(ch.basic_get("private", auto_ack=True)[2], body)
                ch.queue_delete("private")
                pub.queue_declare("private")

    def test_exclusive_queue_graceful_close(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as observer:
                with connect(port) as owner:
                    owner.channel().queue_declare("private", exclusive=True)
                # Connection.CloseOk must follow the delete transaction.
                self.assertIsNone(self.sql.execute("SELECT id FROM amqp.queues").fetchone())
                observer.channel().queue_declare("private")

    def test_exclusive_queue_close_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            owner = connect(port)
            ch = owner.channel()
            ch.queue_declare("private", exclusive=True)
            ch.close()
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_release() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'rollback at commit' USING ERRCODE='23514'; END $$;
                CREATE CONSTRAINT TRIGGER fail_release AFTER DELETE ON amqp.queues
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_release()
            """)
            with self.assertRaises(pika.exceptions.AMQPConnectionError):
                owner.close()
            self.assertEqual(self.sql.execute("SELECT name FROM amqp.queues").fetchall(), [("private",)])

    def test_exclusive_queue_socket_loss(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as observer:
                c = connect(port)
                try:
                    ch = c.channel()
                    name = ch.queue_declare("", exclusive=True).method.queue
                    ch.queue_declare("second", exclusive=True)
                    ch.basic_publish("", name, b"gone")
                    self.assertEqual(ch.basic_get(name)[2], b"gone")
                    ch.close()
                    self.assertEqual(c.channel().queue_declare(name, passive=True).method.message_count, 1)
                    c._impl._transport._sock.shutdown(socket.SHUT_RDWR)
                    with self.assertRaises(pika.exceptions.AMQPConnectionError):
                        c.process_data_events(time_limit=1)
                finally:
                    if c.is_open:
                        c.close()
                for _ in range(60):
                    if not self.sql.execute("SELECT 1 FROM amqp.queues").fetchone():
                        break
                    observer.sleep(0.05)
                self.assertIsNone(self.sql.execute("SELECT 1 FROM amqp.queues").fetchone())
                observer.channel().queue_declare("second")

    def test_exclusive_queue_lease(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("idle", exclusive=True)
                initial = self.sql.execute("SELECT exclusive_until FROM amqp.queues").fetchone()[0]
                for _ in range(100):
                    c.sleep(0.25)
                    current = self.sql.execute("SELECT exclusive_until FROM amqp.queues").fetchone()[0]
                    if current > initial:
                        break
                self.assertGreater(current, initial)
                self.sql.execute("UPDATE amqp.queues SET exclusive_until='-infinity'")
                for _ in range(60):
                    if not self.sql.execute("SELECT 1 FROM amqp.queues").fetchone():
                        break
                    c.sleep(0.05)
                self.assertIsNone(self.sql.execute("SELECT 1 FROM amqp.queues").fetchone())
                ch.queue_declare("idle")

    def test_clear_exclusive_subscriptions_across_instances(self):
        with broker(binary, "--test-mode", "--postgres") as a, broker(binary, "--test-mode", "--postgres") as b:
            with connect(a) as c, connect(b) as other:
                first, second = c.channel(), other.channel()
                first.queue_declare("work")
                first.basic_consume("work", lambda *args: None, exclusive=True, consumer_tag="first")
                for exclusive in (False, True):
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                        other.channel().basic_consume("work", lambda *args: None, exclusive=exclusive)
                    self.assertEqual(error.exception.reply_code, 403)
                first.basic_cancel("first")
                second.basic_consume("work", lambda *args: None, consumer_tag="second")
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().basic_consume("work", lambda *args: None, exclusive=True)
                self.assertEqual(error.exception.reply_code, 403)
                second.basic_cancel("second")
                first.basic_consume("work", lambda *args: None, exclusive=True, consumer_tag="first")
                first.basic_cancel("first")
                self.assertEqual(second.queue_delete("work", if_unused=True).method.message_count, 0)

    def test_clear_purge_preserves_outstanding(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work")
                for body in [b"held", b"returned", b"unread"]:
                    ch.basic_publish("", "work", body)
                ch.basic_get("work")
                ch.basic_get("work")
                ch.basic_reject(2, requeue=True)
                self.assertEqual(ch.queue_purge("").method.message_count, 2)
                self.assertEqual(ch.queue_purge("work").method.message_count, 0)
                self.assertEqual(self.sql.execute(
                    "SELECT ready,leased,live_bytes FROM amqp.dispatch").fetchone(), (0, 1, 6))
                ch.basic_nack(1, requeue=True)
                ch.basic_publish("", "work", b"after")
                first, _, body = ch.basic_get("work", auto_ack=True)
                self.assertEqual((first.redelivered, body), (True, b"held"))
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"after")
                self.assertEqual(ch.basic_get("work"), (None, None, None))
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_purge("absent")
                self.assertEqual(error.exception.reply_code, 404)

    def test_clear_delete_recreation_and_bindings(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.confirm_delivery()
                ch.queue_declare("work")
                ch.exchange_declare("events", auto_delete=True)
                for exchange in ["events", "amq.direct"]:
                    ch.queue_bind("work", exchange, "k")
                for body in (b"held", b"ready"):
                    ch.basic_publish("events", "k", body)
                ch.basic_get("work")
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_delete("work", if_empty=True)
                self.assertEqual(error.exception.reply_code, 406)
                self.assertEqual(ch.queue_delete("").method.message_count, 1)
                self.assertEqual(ch.queue_delete("work").method.message_count, 0)
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.bindings").fetchone(), (0,))
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().exchange_declare("events", passive=True)
                self.assertEqual(error.exception.reply_code, 404)
                ch.queue_declare("work")
                ch.basic_nack(1, requeue=True)
                with self.assertRaises(pika.exceptions.UnroutableError):
                    ch.basic_publish("amq.direct", "k", b"old binding", mandatory=True)
                self.assertEqual(ch.basic_get("work"), (None, None, None))
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.retired").fetchone(), (0,))

    def test_clear_cross_instance_cancel_when_prefetch_full(self):
        with broker(binary, "--test-mode", "--postgres") as a, broker(binary, "--test-mode", "--postgres") as b:
            with connect(a) as c, connect(b) as other:
                ch, admin = c.channel(), other.channel()
                # Cancellation can arrive before the replacement publish.
                # Wait for the other broker's commit before the final Basic.Get.
                admin.confirm_delivery()
                ch.queue_declare("work")
                ch.basic_qos(prefetch_count=1)
                cancelled, bodies = [], []
                ch.add_on_cancel_callback(lambda frame: cancelled.append(frame.method.consumer_tag))
                ch.basic_consume("work", lambda *args: bodies.append(args[-1]), consumer_tag="reader")
                self.assertEqual(admin.queue_declare("work", passive=True).method.consumer_count, 1)
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    other.channel().queue_delete("work", if_unused=True)
                self.assertEqual(error.exception.reply_code, 406)
                admin.basic_publish("", "work", b"first")
                self.wait_deliveries(c, bodies, 1)
                admin.queue_delete("work")
                admin.queue_declare("work")
                admin.basic_publish("", "work", b"second")
                self.wait_deliveries(c, cancelled, 1)
                self.assertEqual(cancelled, ["reader"])
                ch.basic_ack(1)
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"second")
                self.assertEqual(bodies, [b"first"])

    def test_clear_failures_at_commit(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work")
                ch.confirm_delivery()
                ch.basic_publish("", "work", b"kept")
                self.sql.execute("""
                    CREATE FUNCTION amqp.abort_clear() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'rollback at commit' USING ERRCODE='23514'; END $$;
                    CREATE CONSTRAINT TRIGGER fail_clear AFTER UPDATE OR DELETE ON amqp.dispatch
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_clear()
                """)
                for action in ("queue_purge", "queue_delete"):
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                        getattr(c.channel(), action)("work")
                    self.assertEqual(error.exception.reply_code, 506)
                    self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 1)
                self.sql.execute("DROP TRIGGER fail_clear ON amqp.dispatch")
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"kept")

    def test_push_recover(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work")
                ch.basic_recover(requeue=True)
                ch.basic_qos(prefetch_count=1)
                ch.basic_publish("", "work", b"first")
                ch.basic_publish("", "work", b"second")
                seen = []
                ch.basic_consume("work", lambda channel, method, props, body:
                                 seen.append((method.delivery_tag, method.redelivered, body)),
                                 consumer_tag="reader")
                self.wait_deliveries(c, seen, 1)
                ch.basic_recover(requeue=True)
                self.wait_deliveries(c, seen, 2)
                ch.basic_ack(2)
                self.wait_deliveries(c, seen, 3)
                ch.basic_ack(3)
                ch.basic_cancel("reader")
                self.assertEqual(seen, [(1, False, b"first"), (2, True, b"first"),
                                        (3, False, b"second")])
                self.assertEqual(ch.basic_get("work"), (None, None, None))

    def test_push_idle_and_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                sub, pub = c.channel(), c.channel()
                pub.queue_declare("work")
                pub.confirm_delivery()
                before = self.sql.execute("SELECT xmin FROM amqp.dispatch").fetchone()
                seen = []
                sub.basic_consume("work", lambda *args: seen.append(args), consumer_tag="reader")
                c.sleep(0.35)
                self.assertEqual(self.sql.execute("SELECT xmin FROM amqp.dispatch").fetchone(), before)
                self.sql.execute("""
                    CREATE FUNCTION amqp.abort_delivery() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        RAISE EXCEPTION 'rollback at commit' USING ERRCODE='23514';
                    END $$;
                    CREATE CONSTRAINT TRIGGER fail_delivery AFTER INSERT ON amqp.outstanding
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_delivery()
                """)
                pub.basic_publish("", "work", b"uncommitted claim")
                for _ in range(40):
                    if sub.is_closed:
                        break
                    c.process_data_events(time_limit=0.05)
                self.assertTrue(sub.is_closed)
                self.assertEqual(seen, [])
                self.assertEqual(pub.basic_get("work", auto_ack=True)[2], b"uncommitted claim")

    def test_push_precedes_competing_get_until_credit_exhausted(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("fan", "fanout")
            ch.queue_declare("work")
            ch.queue_bind("work", "fan")
            ch.basic_qos(prefetch_count=1)
            seen = []
            ch.basic_consume("work", lambda _, m, __, body: seen.append((m.delivery_tag, body)))
            large = b"x" * 300000
            ch.basic_publish("fan", "", large)
            ch.basic_publish("fan", "", b"pull")
            method, _, body = ch.basic_get("work")
            self.assertEqual((method.delivery_tag, body), (2, b"pull"))
            self.wait_deliveries(c, seen, 1)
            self.assertEqual(seen, [(1, large)])
            ch.basic_ack(0, multiple=True)
            self.assertEqual(ch.basic_get("work"), (None, None, None))
            ch.basic_publish("fan", "", b"next")
            self.assertEqual(ch.basic_get("work", auto_ack=True), (None, None, None))
            self.wait_deliveries(c, seen, 2)
            self.assertEqual(seen[-1], (3, b"next"))
            ch.basic_ack(3)

    def test_push_and_pull_share_tags_only(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work")
                for body in [b"get", b"deliver", b"again"]:
                    ch.basic_publish("", "work", body)
                self.assertEqual(ch.basic_get("work")[0].delivery_tag, 1)
                ch.basic_qos(prefetch_count=1, global_qos=True)
                seen = []
                ch.basic_consume("work", lambda channel, method, props, body: seen.append(method))
                self.wait_deliveries(c, seen, 1)
                self.assertEqual(seen[0].delivery_tag, 2)
                ch.basic_ack(1)
                c.sleep(0.2)
                self.assertEqual(len(seen), 1)
                ch.basic_ack(2)
                self.wait_deliveries(c, seen, 2)
                self.assertEqual(seen[1].delivery_tag, 3)
                ch.basic_ack(3)

    def test_push_prefetch_cancel_and_tag_reuse(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work")
                ch.confirm_delivery()
                ch.basic_qos(prefetch_count=1)
                received = []

                def record(channel, method, properties, body):
                    received.append((method, properties, body))

                ch.basic_consume("work", record, consumer_tag="reader")
                self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 1)
                for body in (b"one", b"two", b"three"):
                    ch.basic_publish("", "work", body, pika.BasicProperties(headers={"n": 3}))
                self.wait_deliveries(c, received, 1)
                c.sleep(0.2)
                self.assertEqual(len(received), 1)
                self.assertEqual(received[0][1].headers, {"n": 3})
                self.assertEqual(received[0][0].consumer_tag, "reader")
                self.assertEqual(self.sql.execute(
                    "SELECT ready,leased FROM amqp.dispatch").fetchone(), (2, 1))
                ch.basic_cancel("reader")
                self.assertEqual(ch.queue_declare("work", passive=True).method.consumer_count, 0)
                ch.basic_consume("work", record, consumer_tag="reader")
                self.wait_deliveries(c, received, 2)
                ch.basic_ack(received[0][0].delivery_tag)
                c.sleep(0.2)
                self.assertEqual(len(received), 2)
                ch.basic_nack(received[1][0].delivery_tag, requeue=True)
                self.wait_deliveries(c, received, 3)
                self.assertTrue(received[2][0].redelivered)
                ch.basic_ack(received[2][0].delivery_tag)
                self.wait_deliveries(c, received, 4)
                ch.basic_ack(0, multiple=True)
                ch.basic_cancel("reader")
                self.assertEqual([x[2] for x in received], [b"one", b"two", b"two", b"three"])
                self.assertEqual(self.sql.execute(
                    "SELECT ready,leased FROM amqp.dispatch").fetchone(), (0, 0))

    def test_push_global_qos_stops_auto_ack(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("manual")
            ch.queue_declare("auto")
            ch.basic_qos(prefetch_count=1, global_qos=True)
            manual, auto = [], []
            ch.basic_consume("manual", lambda _, m, *rest: manual.append(m.delivery_tag))
            ch.basic_publish("", "manual", b"hold")
            self.wait_deliveries(c, manual, 1)
            ch.basic_consume("auto", lambda *args: auto.append(args[-1]), auto_ack=True)
            ch.basic_publish("", "auto", b"a")
            ch.basic_publish("", "auto", b"b")
            c.sleep(.25)
            self.assertEqual(auto, [])
            ch.basic_ack(manual[0])
            self.wait_deliveries(c, auto, 2)
            self.assertEqual(auto, [b"a", b"b"])

    def test_push_multiple_consumers_and_global_qos(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("jobs")
                ch.basic_qos(prefetch_count=1)
                ch.basic_qos(prefetch_count=2, global_qos=True)
                seen = []

                def record(channel, method, properties, body):
                    seen.append(method)

                for tag in ("a", "b", "c"):
                    ch.basic_consume("jobs", record, consumer_tag=tag)
                with connect(port) as other:
                    sender = other.channel()
                    sender.confirm_delivery()
                    for _ in range(5):
                        sender.basic_publish("", "jobs", b"payload")
                self.wait_deliveries(c, seen, 2)
                c.sleep(0.25)
                self.assertEqual(len(seen), 2)
                self.assertNotEqual(seen[0].consumer_tag, seen[1].consumer_tag)
                ch.basic_ack(2, multiple=True)
                self.wait_deliveries(c, seen, 4)
                ch.basic_ack(0, multiple=True)
                self.wait_deliveries(c, seen, 5)
                ch.close()
                replacement = c.channel(1)
                self.assertEqual(replacement.queue_declare("jobs", passive=True).method.consumer_count, 0)
                method, _, body = replacement.basic_get("jobs", auto_ack=True)
                self.assertTrue(method.redelivered)
                self.assertEqual(body, b"payload")

    def test_push_auto_ack_large_and_missing_queue(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().basic_consume("absent", lambda *args: None)
                self.assertEqual(error.exception.reply_code, 404)
                ch = c.channel()
                ch.queue_declare("stream")
                bodies = [b"", bytes(range(256)) * 1500]
                for body in bodies:
                    ch.basic_publish("", "stream", body)
                seen = []
                ch.basic_consume("stream", lambda channel, method, props, body: seen.append(body),
                                 auto_ack=True, consumer_tag="auto")
                self.wait_deliveries(c, seen, 2)
                ch.basic_cancel("auto")
                self.assertEqual(seen, bodies)
                self.assertEqual(self.sql.execute(
                    "SELECT ready,leased,live_bytes FROM amqp.dispatch").fetchone(), (0, 0, 0))

    def test_headers_predicates(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.confirm_delivery()
                ch.exchange_declare("filter", exchange_type="headers")
                rules = {
                    "all": {"kind": "order", "n": 3, "x-ignore": 42},
                    "any": {"x-match": "any", "n": "3", "paid": True, "x-label": "ok"},
                    "strict": {"x-match": "all-with-x", "paid": True, "x-label": "ok"},
                    "extended": {"x-match": "any-with-x", "x-label": "ok", "n": 4},
                    "exists": {"paid": None},
                    "always": {},
                    "never": {"x-match": "any"},
                    "nested": {"details": {"fields": [3, True, "ok"]}},
                }
                for name, args in rules.items():
                    ch.queue_declare(name)
                    ch.queue_bind(name, "filter", "irrelevant", arguments=args)
                for fields, expected in [
                    (None, set()),
                    ({"n": 3, "x-label": "ok", "kind": "order", "paid": False}, {"all", "exists", "extended"}),
                    ({"n": "3"}, {"any"}),
                    ({"paid": 1}, {"exists"}),
                    ({"paid": True, "x-label": "ok"}, {"strict", "extended", "any", "exists"}),
                    ({"details": {"fields": [3, True, "ok"]}}, {"nested"}),
                ]:
                    props = pika.BasicProperties(content_type="text/plain", content_encoding="utf-8",
                                                headers=fields, delivery_mode=2, message_id="id")
                    ch.basic_publish("filter", "unrelated", b"body", props, mandatory=True)
                    for name in rules:
                        method, got, body = ch.basic_get(name, auto_ack=True)
                        self.assertEqual(method is not None, name in expected | {"always"}, (fields, name))
                        if method is not None:
                            self.assertEqual((got.headers, got.message_id, body), (fields, "id", b"body"))

    def test_headers_graph_and_reordered_unbind(self):
        rule = {"x-match": "all", "type": "x"*512, "version": 1}
        reverse = dict(reversed(list(rule.items())))
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("dest", durable=True)
                ch.exchange_declare("relay", exchange_type="fanout", durable=True)
                ch.queue_bind("dest", "relay", "")
                for args in (rule, reverse):
                    ch.exchange_bind("relay", "amq.headers", "edge", arguments=args)
                    ch.queue_bind("dest", "amq.headers", "edge", arguments=args)
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.bindings").fetchone()[0], 3)
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.confirm_delivery()
                headers = {"version": 1, "type": "x"*512, "traceparent": "opaque", "tracestate": "a=b"}
                for step in (1, 2):
                    ch.basic_publish("amq.headers", "", b"copy", pika.BasicProperties(headers=headers),
                                     mandatory=True)
                    method, props, body = ch.basic_get("dest", auto_ack=True)
                    self.assertEqual((method.message_count, props.headers, body), (0, headers, b"copy"))
                    if step == 1:
                        ch.queue_unbind("dest", "amq.headers", "edge", arguments=reverse)
                    else:
                        ch.exchange_unbind("relay", "amq.headers", "edge", arguments=reverse)
                with self.assertRaises(pika.exceptions.UnroutableError):
                    ch.basic_publish("amq.headers", "", b"gone", pika.BasicProperties(headers=headers),
                                     mandatory=True)

    def test_headers_invalid_predicate_and_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work")
                for args in ({"x-match": "some"}, {"x-match": 3}, {"a": "x"*2048}):
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                        c.channel().queue_bind("work", "amq.match", "", arguments=args)
                    self.assertEqual(error.exception.reply_code, 406)
                self.sql.execute("""
                    CREATE FUNCTION amqp.abort_header() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'rollback at commit' USING ERRCODE='23514'; END $$;
                    CREATE CONSTRAINT TRIGGER fail_header AFTER INSERT ON amqp.bindings
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_header()
                """)
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_bind("work", "amq.match", "", arguments={"a": 1})
                self.assertEqual(error.exception.reply_code, 506)
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.bindings").fetchone()[0], 0)
                self.sql.execute("DROP TRIGGER fail_header ON amqp.bindings")
                ch.queue_bind("work", "amq.match", "", arguments={"a": 1})
                ch.confirm_delivery()
                ch.basic_publish("amq.match", "", b"ok", pika.BasicProperties(headers={"a": 1}), mandatory=True)
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"ok")

    def test_graph_auto_delete_and_unbind(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            for name in ["a", "b", "c", "d", "root", "unused"]:
                ch.exchange_declare(name, "fanout", auto_delete=True)
            for source, dest in [("a", "b"), ("b", "a"), ("root", "a"),
                                 ("root", "c"), ("c", "d"), ("root", "d")]:
                ch.exchange_bind(dest, source, "")
            ch.exchange_unbind("a", "b", "")
            for name in ["a", "b"]:
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().exchange_declare(name, passive=True)
                self.assertEqual(error.exception.reply_code, 404)
            ch.exchange_declare("root", passive=True)
            ch.exchange_unbind("a", "b", "")
            ch.queue_unbind("missing", "amq.direct", "key")
            ch.queue_declare("leaf")
            ch.queue_unbind("leaf", "missing", "key")
            ch.queue_unbind("leaf", "unused", "key")
            ch.exchange_declare("unused", passive=True)
            ch.queue_bind("leaf", "d", "")
            ch.queue_delete("leaf")
            for name in ["root", "c", "d"]:
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().exchange_declare(name, passive=True)
                self.assertEqual(error.exception.reply_code, 404)

    def test_graph_auto_delete_rollback(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("parent", "fanout", auto_delete=True)
            ch.exchange_declare("child", "fanout", auto_delete=True)
            ch.exchange_bind("child", "parent", "")
            self.sql.execute("""
                CREATE FUNCTION amqp.abort_prune() RETURNS trigger LANGUAGE plpgsql
                AS $$ BEGIN RAISE EXCEPTION 'rollback deletion'; END $$;
                CREATE CONSTRAINT TRIGGER fail_prune AFTER DELETE ON amqp.exchanges
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.name='parent')
                EXECUTE FUNCTION amqp.abort_prune()
            """)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker):
                ch.exchange_delete("child")
            peer = c.channel()
            peer.queue_declare("q")
            peer.queue_bind("q", "child", "")
            peer.basic_publish("parent", "", b"intact")
            self.assertEqual(peer.basic_get("q", auto_ack=True)[2], b"intact")

    def test_graph_cycle_and_diamond(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                self.assertTrue(c.exchange_exchange_bindings_supported)
                ch = c.channel()
                ch.exchange_declare("root", exchange_type="topic", durable=True)
                ch.exchange_declare("left", exchange_type="fanout", durable=True, internal=True)
                ch.exchange_declare("right", durable=True)
                ch.exchange_declare("sink", durable=True)
                for side in ("left", "right"):
                    ch.exchange_bind(side, "root", "job.*")
                    ch.exchange_bind(side, "root", "job.*")
                    ch.exchange_bind("sink", side, "job.ok")
                ch.exchange_bind("root", "sink", "job.ok")
                ch.exchange_bind("root", "root", "#")
                for name in ("shared", "only"):
                    ch.queue_declare(name, durable=True)
                    ch.queue_bind(name, "sink", "job.ok")
                ch.queue_bind("shared", "left", "ignored")
                ch.queue_bind("shared", "root", "job.ok")
                self.assertEqual(self.sql.execute(
                    "SELECT count(*) FROM amqp.bindings WHERE target_exchange IS NOT NULL").fetchone()[0], 6)
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.confirm_delivery()
                with self.assertRaises(pika.exceptions.UnroutableError):
                    ch.basic_publish("root", "miss", b"loop", mandatory=True)
                ch.basic_publish("root", "job.ok", b"one", mandatory=True)
                for name in ("shared", "only"):
                    method, _, body = ch.basic_get(name, auto_ack=True)
                    self.assertEqual((method.exchange, method.routing_key, body), ("root", "job.ok", b"one"))
                    self.assertIsNone(ch.basic_get(name, auto_ack=True)[0])
                ch.exchange_unbind("left", "root", "job.*")
                ch.exchange_unbind("left", "root", "job.*")
                with self.assertRaises(pika.exceptions.UnroutableError):
                    ch.basic_publish("root", "job.other", b"miss", mandatory=True)
                ch.exchange_delete("right")
                ch.basic_publish("root", "job.ok", b"direct", mandatory=True)
                self.assertEqual(ch.basic_get("shared", auto_ack=True)[2], b"direct")
                self.assertIsNone(ch.basic_get("only", auto_ack=True)[0])

    def test_graph_atomic_append(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.confirm_delivery()
                ch.exchange_declare("root", exchange_type="fanout")
                ch.exchange_declare("dest", exchange_type="topic")
                for i in range(19):
                    ch.exchange_bind("dest", "root", str(i))
                for queue, exchange in (("a", "root"), ("b", "dest")):
                    ch.queue_declare(queue)
                    ch.queue_bind(queue, exchange, "#")
                self.sql.execute("""
                    UPDATE amqp.dispatch SET byte_limit=1 WHERE queue_id=
                    (SELECT id FROM amqp.queues WHERE name='b')
                """)
                with self.assertRaises(pika.exceptions.NackError):
                    ch.basic_publish("root", "job", b"reject")
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.messages").fetchone(), (0,))
                self.sql.execute("UPDATE amqp.dispatch SET byte_limit=1048576")
                ch.basic_publish("root", "job", b"retry")
                for name in ("a", "b"):
                    self.assertEqual(ch.basic_get(name, auto_ack=True)[2], b"retry")
                for dest, source, code in (("missing", "root", 404), ("dest", "missing", 404),
                                            ("", "root", 403), ("dest", "", 403)):
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                        c.channel().exchange_bind(dest, source)
                    self.assertEqual(error.exception.reply_code, code)

    def test_exchange_application_fields(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("events", "direct", arguments={"note": ["one", 2]})
            ch.exchange_declare("events", "direct")
            ch.exchange_declare("events", "direct", arguments={"note": {"env": "dev"}})
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                ch.exchange_declare("events", "direct", arguments={"x-feature": True})
            self.assertEqual(error.exception.reply_code, 406)

    def test_modulus_exchange(self):
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, connect(port) as c:
            self.open_session(sock)
            self.management_pair(sock)
            self.management_send(sock, 0, "PUT", "/exchanges/hash", {"type": "x-modulus-hash"})
            self.management_receive(sock, 0, "204")
            ch = c.channel()
            ch.exchange_declare("hash", "x-modulus-hash", durable=True)
            ch.confirm_delivery()
            with self.assertRaises(pika.exceptions.UnroutableError):
                ch.basic_publish("hash", "hello", b"none", mandatory=True)
            for name in ("z", "a", "linked"):
                ch.queue_declare(name, durable=True)
            ch.queue_bind("z", "hash", "ignored")
            ch.queue_bind("a", "hash", "other")
            ch.exchange_declare("zzz", "fanout", durable=True)
            ch.exchange_bind("zzz", "hash", "also ignored")
            ch.queue_bind("linked", "zzz", "")
            # OTP phash2 mod 3, with exchanges before queues and queues in byte order.
            for key, dest in [("", "linked"), ("hello", "linked"), ("foo", "a"), ("key", "z")]:
                ch.basic_publish("hash", key, b"single", mandatory=True)
                self.assertEqual(ch.basic_get(dest, auto_ack=True)[2], b"single")
            ch.basic_publish("hash", "one", b"multi", pika.BasicProperties(headers={"CC": ["two"]}))
            self.assertEqual(ch.basic_get("a", auto_ack=True)[2], b"multi")
            for name in ("z", "a", "linked"):
                self.assertIsNone(ch.basic_get(name)[0])
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                client.create_sender("/exchanges/hash/key").send(Message(body=b"across"))
                self.assertEqual(ch.basic_get("z", auto_ack=True)[2], b"across")
            finally:
                client.close()
            # A distinct binding adds a slot. Repeating it is idempotent.
            for _ in range(2):
                ch.queue_bind("a", "hash", "other", arguments={"region": "west"})
            tx = c.channel()
            tx.tx_select()
            tx.basic_publish("hash", "key", b"four")
            self.assertIsNone(ch.basic_get("linked")[0])
            tx.tx_commit()
            self.assertEqual(ch.basic_get("linked", auto_ack=True)[2], b"four")

    def test_local_random_exchange(self):
        args = {"x-a": "a", "alternate-exchange": "backup", "x-z": "z"}
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("rpc", "x-local-random", durable=True, arguments=args)
            ch.confirm_delivery()
            with self.assertRaises(pika.exceptions.UnroutableError):
                ch.basic_publish("rpc", "anything", b"none", mandatory=True)
            ch.exchange_declare("backup", "fanout", durable=True)
            ch.queue_declare("fallback", durable=True)
            ch.queue_bind("fallback", "backup", "")
            ch.basic_publish("rpc", "anything", b"fallback", mandatory=True)
            self.assertEqual(ch.basic_get("fallback", auto_ack=True)[2], b"fallback")
            ch.queue_declare("quorum", durable=True, arguments={"x-queue-type": "quorum"})
            for name in ("left", "right"):
                ch.queue_declare(name, durable=True)
                ch.queue_bind(name, "rpc", "")
            for op in [lambda x: x.queue_bind("left", "rpc", "wrong"),
                       lambda x: x.exchange_bind("backup", "rpc", ""),
                       lambda x: x.queue_bind("quorum", "rpc", ""),
                       lambda x: x.exchange_declare("rpc", "x-local-random", durable=True,
                                                    arguments={**args, "x-a": "different"})]:
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    op(c.channel())
                self.assertEqual(error.exception.reply_code, 406)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("rpc", "x-local-random", durable=True, arguments=dict(reversed(list(args.items()))))
            ch.confirm_delivery()
            for i in range(12):
                ch.basic_publish("rpc", "ignored", bytes([i]), mandatory=True)
            bodies = []
            for name in ("left", "right", "fallback"):
                count = ch.queue_declare(name, passive=True).method.message_count
                if name == "fallback":
                    self.assertEqual(count, 0)
                bodies.extend(ch.basic_get(name, auto_ack=True)[2] for _ in range(count))
            self.assertEqual(sorted(bodies), [bytes([i]) for i in range(12)])
            ch.queue_unbind("left", "rpc", "")
            ch.basic_publish("rpc", "", b"last", mandatory=True)
            self.assertEqual(ch.basic_get("right", auto_ack=True)[2], b"last")

    def test_exchange_policy_management_and_restart(self):
        cmd = self.vhost_cmd
        cmd("add-vhost", "blue")
        cmd("set-exchange-policy", "blue", "other", "^events$", "99", "elsewhere")
        cmd("set-exchange-policy", "/", "base", "^events$", "0", "late")
        with broker(binary, "--test-mode", "--postgres") as port, wire.connect(port) as sock, connect(port) as c:
            self.open_session(sock)
            self.management_pair(sock)
            self.management_send(sock, 0, "PUT", "/exchanges/events", {"type": "direct", "durable": True})
            self.management_receive(sock, 0, "204")
            ch = c.channel()
            ch.exchange_declare("events", durable=True)
            ch.confirm_delivery()
            with self.assertRaises(pika.exceptions.UnroutableError):
                ch.basic_publish("events", "lost", b"missing", mandatory=True)
            ch.exchange_declare("late", "fanout", durable=True, internal=True)
            ch.queue_declare("sink", durable=True)
            ch.queue_bind("sink", "late", "")
            ch.basic_publish("events", "k", b"forwarded", mandatory=True)
            self.assertEqual(ch.basic_get("sink", auto_ack=True)[2], b"forwarded")
            ch.queue_bind("sink", "events", "local")
            ch.basic_publish("events", "local", b"local", mandatory=True)
            self.assertEqual(ch.basic_get("sink", auto_ack=True)[2], b"local")
            self.assertIsNone(ch.basic_get("sink", auto_ack=True)[0])
            ch.queue_unbind("sink", "events", "local")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/exchanges/events")
                sender.send(Message(body=b"after", subject="job"))
                method, _, body = ch.basic_get("sink", auto_ack=True)
                self.assertEqual((method.exchange, method.routing_key, body), ("events", "job", b"after"))
                cmd("set-exchange-policy", "/", "cycle", "^events$", "1", "events")
                with self.assertRaises(SendException):
                    sender.send(Message(body=b"cycle"))
                cmd("clear-exchange-policy", "/", "cycle")
                sender.send(Message(body=b"back"))
                self.assertEqual(ch.basic_get("sink", auto_ack=True)[2], b"back")
                cmd("clear-exchange-policy", "/", "base")
                with self.assertRaises(SendException):
                    sender.send(Message(body=b"none"))
            finally:
                client.close()

    def test_exchange_policy_precedence(self):
        cmd = self.vhost_cmd
        cmd("set-exchange-policy", "/", "base", "^events", "99", "ordinary")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.confirm_delivery()
            for name in ("ordinary", "client", "operator"):
                ch.exchange_declare(name, "fanout")
                ch.queue_declare(name)
                ch.queue_bind(name, name, "")
            args = {"alternate-exchange": "client"}
            ch.exchange_declare("events", arguments=args)
            ch.exchange_declare("events2")
            def check(source, dest):
                ch.basic_publish(source, "k", b"item", mandatory=True)
                self.assertEqual(ch.basic_get(dest, auto_ack=True)[2], b"item")
            check("events", "client")
            check("events2", "ordinary")
            cmd("set-operator-exchange-policy", "/", "hard", "^events", "-5", "operator")
            self.assertEqual(json.loads(cmd("list-operator-exchange-policies", "/")),
                             [{"name": "hard", "pattern": "^events", "priority": -5,
                               "alternate-exchange": "operator"}])
            ch.exchange_declare("events", arguments=args)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as mismatch:
                c.channel().exchange_declare("events", arguments={"alternate-exchange": "operator"})
            self.assertEqual(mismatch.exception.reply_code, 406)
            check("events", "operator")
            check("events2", "operator")
            cmd("clear-operator-exchange-policy", "/", "hard")
            check("events", "client")
            check("events2", "ordinary")

    def test_exchange_policy_authorization(self):
        self.account("set-password", "alice", b"secret")
        self.permissions("^events$", "^events$", "^events$")
        self.vhost_cmd("set-exchange-policy", "/", "fallback", "^events$", "1", "amq.fanout")
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("audit")
            ch.queue_bind("audit", "amq.fanout", "")
        with broker(binary, "--accounts", "--postgres") as port, self.account_login(port) as c:
            ch = c.channel()
            ch.exchange_declare("events")
            ch.confirm_delivery()
            ch.basic_publish("events", "k", b"allowed", mandatory=True)
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as denied:
                c.channel().exchange_declare("events", arguments={"alternate-exchange": "amq.fanout"})
            self.assertEqual(denied.exception.reply_code, 403)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            self.assertEqual(c.channel().basic_get("audit", auto_ack=True)[2], b"allowed")

    def test_exchange_policy_admin(self):
        cmd = self.vhost_cmd
        for pattern, target in [("[", "target"), (".*", ""), ("", "target"), (".*", "a"*256)]:
            cmd("set-exchange-policy", "/", "bad", pattern, "0", target, expected=2)
        cmd("set-exchange-policy", "/", "bad", ".*", "0", "1", "reject-publish", expected=2)
        cmd("clear-exchange-policy", "/", "missing", expected=1)
        cmd("set-exchange-policy", "unknown", "bad", ".*", "0", "target", expected=1)
        cmd("set-exchange-policy", "/", "a'b", "^π", "0", "q'π")
        self.assertEqual(json.loads(cmd("list-exchange-policies", "/")),
                         [{"name": "a'b", "pattern": "^π", "priority": 0, "alternate-exchange": "q'π"}])
        self.assertEqual(json.loads(cmd("list-policies", "/")), [])

    def test_alternate_chain_restart(self):
        args = {"alternate-exchange": "relay"}
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("events", durable=True, arguments=args)
            ch.confirm_delivery()
            with self.assertRaises(pika.exceptions.UnroutableError):
                ch.basic_publish("events", "lost", b"missing", mandatory=True)
            ch.exchange_declare("relay", exchange_type="topic", durable=True, internal=True,
                                arguments={"alternate-exchange": "fallback"})
            ch.exchange_declare("fallback", exchange_type="fanout", durable=True)
            for name, exchange, key in [("primary", "events", "main"), ("secondary", "relay", "job.*"),
                                        ("other", "fallback", "")]:
                ch.queue_declare(name, durable=True)
                ch.queue_bind(name, exchange, key)
            for invalid in ({}, {"alternate-exchange": "other"}, {"alternate-exchange": 3},
                            {"alternate-exchange": ""}, {"alternate-exchange": "a" * 256}):
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().exchange_declare("events", durable=True, arguments=invalid)
                self.assertEqual(error.exception.reply_code, 406)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("events", durable=True, arguments=args)
            ch.confirm_delivery()
            for key, queue in [("main", "primary"), ("job.blue", "secondary"), ("miss", "other")]:
                ch.basic_publish("events", key, key.encode(), mandatory=True)
                method, _, body = ch.basic_get(queue, auto_ack=True)
                self.assertEqual((method.exchange, method.routing_key, body), ("events", key, key.encode()))
            for queue in ("primary", "secondary", "other"):
                self.assertIsNone(ch.basic_get(queue, auto_ack=True)[0])
            ch.exchange_delete("fallback")
            with self.assertRaises(pika.exceptions.UnroutableError):
                ch.basic_publish("events", "miss", b"gone", mandatory=True)
            ch.exchange_declare("fallback", exchange_type="fanout")
            ch.queue_bind("other", "fallback", "")
            ch.basic_publish("events", "miss", b"back", mandatory=True)
            self.assertEqual(ch.basic_get("other", auto_ack=True)[2], b"back")

    def test_alternate_cycle_and_local_matches(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            for source, target in [("events", "sink"), ("a", "b"), ("b", "a")]:
                ch.exchange_declare(source, arguments={"alternate-exchange": target})
            ch.exchange_declare("sink", exchange_type="fanout")
            ch.exchange_bind("a", "events", "loop")
            ch.queue_declare("work")
            ch.queue_bind("work", "sink", "")
            ch.confirm_delivery()
            with self.assertRaises(pika.exceptions.UnroutableError):
                ch.basic_publish("events", "loop", b"cycle", mandatory=True)
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])
            ch.queue_bind("work", "b", "loop")
            ch.queue_bind("work", "events", "loop")
            ch.basic_publish("events", "loop", b"once", mandatory=True)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"once")
            self.assertIsNone(ch.basic_get("work", auto_ack=True)[0])

    def test_alternate_proton(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.exchange_declare("events", exchange_type="headers",
                                arguments={"alternate-exchange": "amq.topic"})
            ch.queue_declare("work")
            ch.queue_bind("work", "amq.topic", "job.*")
            client = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{port}", timeout=5,
                                        allowed_mechs="PLAIN", allow_insecure_mechs=True)
            try:
                sender = client.create_sender("/exchanges/events")
                with self.assertRaises(SendException):
                    sender.send(Message(body=b"lost", subject="miss"))
                sender.send(Message(body=b"fallback", subject="job.red"))
                method, _, body = ch.basic_get("work", auto_ack=True)
                self.assertEqual((method.exchange, method.routing_key, body), ("events", "job.red", b"fallback"))
            finally:
                client.close()

    def test_route_large_snapshot_and_atomic_failure(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.confirm_delivery()
                ch.exchange_declare("log", exchange_type="topic", auto_delete=True)
                for name in ("left", "right"):
                    ch.queue_declare(name)
                    for i in range(17):
                        ch.queue_bind(name, "log", "unused." + str(i))
                    ch.queue_bind(name, "log", "#")
                self.sql.execute("""
                    UPDATE amqp.dispatch SET byte_limit=1 WHERE queue_id=
                    (SELECT id FROM amqp.queues WHERE name='right')
                """)
                with self.assertRaises(pika.exceptions.NackError):
                    ch.basic_publish("log", "event", b"full")
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.messages").fetchone(), (0,))
                self.sql.execute("UPDATE amqp.dispatch SET byte_limit=1048576")
                ch.basic_publish("log", "event", b"retry")
                for name in ("left", "right"):
                    self.assertEqual(ch.basic_get(name, auto_ack=True)[2], b"retry")
                    for i in range(17):
                        ch.queue_unbind(name, "log", "unused." + str(i))
                    ch.queue_unbind(name, "log", "#")
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    ch.exchange_declare("log", passive=True)
                self.assertEqual(error.exception.reply_code, 404)

    def test_route_late_bind_rollback(self):
        self.sql.execute("""
            CREATE FUNCTION amqp.abort_bind() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'rollback binding at commit' USING ERRCODE='23514';
            END $$;
            CREATE CONSTRAINT TRIGGER fail_binding AFTER INSERT ON amqp.bindings
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_bind()
        """)
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work")
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_bind("work", "amq.direct", "job")
                self.assertEqual(error.exception.reply_code, 506)
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().exchange_bind("amq.topic", "amq.direct", "job")
                self.assertEqual(error.exception.reply_code, 506)
                ch.confirm_delivery()
                with self.assertRaises(pika.exceptions.UnroutableError):
                    ch.basic_publish("amq.direct", "job", b"returned", mandatory=True)
                self.sql.execute("DROP TRIGGER fail_binding ON amqp.bindings")
                ch.queue_bind("work", "amq.direct", "job")
                ch.basic_publish("amq.direct", "job", b"accepted", mandatory=True)
                self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"accepted")

    def test_route_named_exchanges(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.confirm_delivery()
                for kind in ("direct", "topic", "fanout"):
                    exchange = "orders." + kind
                    ch.exchange_declare(exchange, exchange_type=kind, durable=True)
                    ch.exchange_declare(exchange, exchange_type=kind, durable=True)
                    ch.exchange_declare(exchange, passive=True)
                    for name in ("a", "b"):
                        ch.queue_declare(name, durable=True)
                        pattern = "orders.*" if kind == "topic" else "orders.eu"
                        for _ in range(2):
                            ch.queue_bind(name, exchange, pattern)
                        if kind == "topic":
                            ch.queue_bind(name, exchange, "orders.#")
                    key = "another" if kind == "fanout" else "orders.eu"
                    ch.basic_publish(exchange, key, b"multicast", mandatory=True)
                    for name in ("a", "b"):
                        method, _, body = ch.basic_get(name, auto_ack=True)
                        self.assertEqual((method.exchange, method.routing_key, body),
                                         (exchange, key, b"multicast"))
                        self.assertEqual(ch.basic_get(name), (None, None, None))
                        ch.queue_unbind(name, exchange, pattern)
                        if kind == "topic":
                            ch.queue_unbind(name, exchange, "orders.#")
                    with self.assertRaises(pika.exceptions.UnroutableError) as error:
                        ch.basic_publish(exchange, key, b"lost", mandatory=True)
                    returned, = error.exception.messages
                    self.assertEqual((returned.method.exchange, returned.method.routing_key,
                                      returned.body), (exchange, key, b"lost"))
                    ch.exchange_delete(exchange, if_unused=True)
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                        c.channel().exchange_declare(exchange, passive=True)
                    self.assertEqual(error.exception.reply_code, 404)

    def test_route_implicit_queue_binding_key(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("named")
                recent = ch.queue_declare("").method.queue
                ch.queue_bind("named", "amq.direct", "")
                ch.queue_bind("", "amq.direct", "")
                ch.queue_bind("", "amq.direct", "other")
                for key in ["", recent, "other"]:
                    ch.basic_publish("amq.direct", key, key.encode())
                self.assertEqual(ch.basic_get("named", auto_ack=True)[2], b"")
                self.assertEqual(ch.basic_get(recent, auto_ack=True)[2], recent.encode())
                self.assertEqual(ch.basic_get(recent, auto_ack=True)[2], b"other")
                ch.queue_unbind("", "amq.direct", "")
                ch.basic_publish("amq.direct", recent, b"removed")
                self.assertIsNone(ch.basic_get(recent)[0])

    def test_route_topology_errors_and_restart(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.exchange_declare("events", exchange_type="topic", durable=True)
                name = ch.queue_declare("", durable=True).method.queue
                ch.queue_bind("", "events", "news.#")
                for code, action in [
                    (406, lambda x: x.exchange_declare("events", exchange_type="direct")),
                    (406, lambda x: x.exchange_delete("events", if_unused=True)),
                    (403, lambda x: x.queue_bind(name, "", "forbidden")),
                    (404, lambda x: x.queue_bind("absent", "events", "news")),
                    (404, lambda x: x.queue_bind(name, "absent", "news")),
                ]:
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                        action(c.channel())
                    self.assertEqual(error.exception.reply_code, code)
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.confirm_delivery()
                ch.basic_publish("events", "news.local", b"stored", mandatory=True)
                self.assertEqual(ch.basic_get(name, auto_ack=True)[2], b"stored")
                for exchange, code in [("absent", 404), ("private", 403)]:
                    ch.exchange_declare("private", internal=True)
                    test = c.channel()
                    test.confirm_delivery()
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                        test.basic_publish(exchange, "key", b"no")
                    self.assertEqual(error.exception.reply_code, code)
                ch.basic_publish("events", "news", b"after")
                self.assertEqual(ch.basic_get(name, auto_ack=True)[2], b"after")

    def test_get_settle_and_redeliver(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work")
                ch.confirm_delivery()
                self.assertEqual(ch.basic_get("work"), (None, None, None))
                bodies = [b"", bytes(range(256)) * 1500, b"last"]
                for body in bodies:
                    ch.basic_publish("", "work", body,
                                     pika.BasicProperties(headers={"x": 17}))
                for i, body in enumerate(bodies):
                    method, props, payload = ch.basic_get("work")
                    self.assertEqual((method.delivery_tag, method.message_count,
                                      method.routing_key, method.exchange,
                                      method.redelivered, props.headers, payload),
                                     (i + 1, 2 - i, "work", "", False, {"x": 17}, body))
                ch.basic_ack(1)
                ch.basic_nack(0, multiple=True, requeue=True)
                method, _, payload = ch.basic_get("work")
                self.assertEqual((method.delivery_tag, method.redelivered, payload),
                                 (4, True, bodies[1]))
                ch.basic_reject(4, requeue=False)
                method, _, payload = ch.basic_get("work", auto_ack=True)
                self.assertEqual((method.delivery_tag, method.redelivered, payload),
                                 (5, True, b"last"))
                self.assertEqual(ch.basic_get("work"), (None, None, None))
                self.assertEqual(self.sql.execute(
                    "SELECT ready,leased,live_bytes FROM amqp.dispatch").fetchone(), (0, 0, 0))
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().basic_get("missing")
                self.assertEqual(error.exception.reply_code, 404)
                generated = ch.queue_declare("").method.queue
                ch.basic_publish("", generated, b"implicit")
                self.assertEqual(ch.basic_get("", auto_ack=True)[2], b"implicit")

    def test_implicit_queue_requires_channel_declaration(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            original = c.channel()
            original.queue_declare("work")
            for operation in (lambda ch: ch.basic_get(""),
                              lambda ch: ch.basic_consume("", lambda *_: None),
                              lambda ch: ch.queue_purge(""),
                              lambda ch: ch.queue_delete(""),
                              lambda ch: ch.queue_bind("", "amq.fanout"),
                              lambda ch: ch.queue_unbind("", "amq.fanout")):
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    operation(c.channel())
                self.assertEqual(error.exception.reply_code, 404)
            self.assertEqual(original.basic_get(""), (None, None, None))

    def test_get_channel_fencing(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                first, second = c.channel(), c.channel()
                first.queue_declare("work")
                for body in [b"one", b"two", b"three"]:
                    first.basic_publish("", "work", body)
                self.assertEqual(first.basic_get("work")[0].delivery_tag, 1)
                self.assertEqual(second.basic_get("work")[0].delivery_tag, 1)
                second.basic_ack(1)
                second.queue_declare("work", passive=True)
                first.close()
                reopened = c.channel(1)
                method, _, body = reopened.basic_get("work")
                self.assertEqual((method.delivery_tag, method.redelivered, body), (1, True, b"one"))
                reopened.basic_ack(2, multiple=True)
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    reopened.queue_declare("work", passive=True)
                self.assertEqual(error.exception.reply_code, 406)
                self.assertTrue(second.is_open)

    def test_get_disconnect_and_restart(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            publisher = connect(port)
            try:
                ch = publisher.channel()
                ch.queue_declare("work", durable=True)
                ch.basic_publish("", "work", b"unsettled")
                self.assertEqual(ch.basic_get("work")[2], b"unsettled")
                # Break the transport without a channel.close or connection.close.
                publisher._impl._transport._sock.shutdown(socket.SHUT_RDWR)
                with self.assertRaises(pika.exceptions.AMQPConnectionError):
                    publisher.process_data_events(time_limit=1)
            finally:
                if publisher.is_open:
                    publisher.close()
            with connect(port) as c:
                ch = c.channel()
                for _ in range(40):
                    method, _, body = ch.basic_get("work", auto_ack=True)
                    if method is not None:
                        break
                    c.sleep(0.025)
                self.assertEqual(body, b"unsettled")
                self.assertTrue(method.redelivered)
                ch.basic_publish("", "work", b"next")
                self.assertEqual(ch.queue_declare("work", passive=True).method.message_count, 1)
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                self.assertEqual(c.channel().basic_get("work", auto_ack=True)[2], b"next")

    def test_get_commit_failure_never_delivers(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("work")
                ch.confirm_delivery()
                ch.basic_publish("", "work", b"preserved")
                self.sql.execute("""
                    CREATE FUNCTION amqp.abort_get() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        RAISE EXCEPTION 'rollback get at commit' USING ERRCODE='23514';
                    END $$;
                    CREATE CONSTRAINT TRIGGER fail_get AFTER UPDATE ON amqp.dispatch
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_get()
                """)
                for auto in (False, True):
                    with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                        c.channel().basic_get("work", auto_ack=auto)
                    self.assertEqual(error.exception.reply_code, 506)
                    self.assertEqual(self.sql.execute(
                        "SELECT ready,leased FROM amqp.dispatch").fetchone(), (1, 0))
                self.sql.execute("DROP TRIGGER fail_get ON amqp.dispatch")
                method, _, body = ch.basic_get("work", auto_ack=True)
                self.assertEqual((method.redelivered, body), (False, b"preserved"))

    def test_declare_restart_and_passive(self):
        name = "orders.'$1.東京"
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                result = ch.queue_declare(name, durable=True).method
                self.assertEqual((result.queue, result.message_count), (name, 0))
                row = self.sql.execute("SELECT id,durable FROM amqp.queues WHERE name=%s",
                                       (name,)).fetchone()
                self.assertTrue(row[1])
                generated = ch.queue_declare("").method.queue
                self.assertTrue(generated.startswith("amq.gen-"))
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare(name, durable=False)
                self.assertEqual(error.exception.reply_code, 406)
                self.assertTrue(ch.is_open)
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("missing", passive=True)
                self.assertEqual(error.exception.reply_code, 404)
                self.assertEqual(ch.queue_declare(name, durable=True).method.queue, name)
        self.sql.execute("INSERT INTO amqp.publishers(vhost) SELECT id FROM amqp.vhosts")
        self.sql.execute("SELECT amqp.publish(1,1,ARRAY[%s]::bigint[],'','k','','body')",
                         (row[0],))
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                result = c.channel().queue_declare(name, passive=True).method
                self.assertEqual(result.message_count, 1)

    def test_publisher_confirm_and_mandatory_return(self):
        bodies = [b"", b"small", bytes(range(256)) * 1500]
        properties = pika.BasicProperties(content_type="application/octet-stream",
                                          delivery_mode=2, correlation_id="order-1",
                                          headers={"nested": {"values": [42, True, "hello"]}})
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("orders", durable=True)
                ch.confirm_delivery()
                for seq, body in enumerate(bodies, 1):
                    ch.basic_publish("", "orders", body, properties, mandatory=True)
                    # A different database session must see each confirmed write.
                    record = self.sql.execute("""
                        SELECT routing_key, body, publish_seq FROM amqp.messages
                        ORDER BY seq DESC LIMIT 1
                    """).fetchone()
                    self.assertEqual(record, (b"orders", body, seq))
                for body in bodies:
                    with self.assertRaises(pika.exceptions.UnroutableError) as rejected:
                        ch.basic_publish("", "missing", body, properties, mandatory=True)
                    returned, = rejected.exception.messages
                    self.assertEqual(returned.method.reply_code, 312)
                    self.assertEqual(returned.method.routing_key, "missing")
                    self.assertEqual(returned.properties.headers, properties.headers)
                    self.assertEqual(returned.properties.correlation_id, "order-1")
                    self.assertEqual(returned.body, body)
                ch.basic_publish("", "missing", b"dropped")
                self.assertEqual(ch.queue_declare("orders", passive=True).method.message_count, 3)
                # A non-confirm publisher is serialized with subsequent requests.
                plain = c.channel()
                plain.basic_publish("", "orders", b"four")
                self.assertEqual(plain.queue_declare("orders", passive=True).method.message_count, 4)
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                result = c.channel().queue_declare("orders", passive=True)
                self.assertEqual(result.method.message_count, 4)

    def raw_login(self, sock, credentials, mechanism="PLAIN", denied=False, notify=True, advertised=True,
                  heartbeat=60, expected_frame_max=131072):
        def send(channel, method):
            sock.sendall(pika.frame.Method(channel, method).marshal())

        def receive(channel, expected):
            prefix = sock.recv(7, socket.MSG_WAITALL)
            self.assertEqual(len(prefix), 7)
            size = int.from_bytes(prefix[3:], "big")
            self.assertLessEqual(size, 4096)
            packet = prefix + sock.recv(size + 1, socket.MSG_WAITALL)
            n, frame = pika.frame.decode_frame(packet)
            self.assertEqual(n, len(packet))
            self.assertEqual(frame.channel_number, channel)
            self.assertIsInstance(frame.method, expected)
            return frame.method

        spec = pika.spec
        sock.sendall(b"AMQP\x00\x00\x09\x01")
        offered = receive(0, spec.Connection.Start)
        self.assertEqual(offered.server_properties["product"], "amqp-sql")
        self.assertEqual(offered.server_properties["platform"], "Rust")
        self.assertTrue(offered.server_properties["version"])
        self.assertTrue(offered.server_properties["capabilities"]["authentication_failure_close"])
        self.assertEqual(mechanism.encode() in offered.mechanisms.split(), advertised)
        properties = {} if notify is None else {"capabilities": {"authentication_failure_close": notify}}
        start = time.monotonic()
        send(0, spec.Connection.StartOk(properties, mechanism=mechanism, response=credentials))
        if denied:
            if not notify:
                self.assertEqual(sock.recv(1), b"")
                self.assertGreaterEqual(time.monotonic() - start, .24)
                return
            self.assertEqual(receive(0, spec.Connection.Close).reply_code, 403)
            self.assertGreaterEqual(time.monotonic() - start, .24)
            send(0, spec.Connection.CloseOk())
            return
        self.assertEqual(receive(0, spec.Connection.Tune).frame_max, expected_frame_max)
        send(0, spec.Connection.TuneOk(2, 4096, heartbeat))
        send(0, spec.Connection.Open())
        receive(0, spec.Connection.OpenOk)
        return send, receive

    def test_basic_anonymous_and_login_failure(self):
        for flags in [("--test-mode",), ("--accounts",), ()]:
            with broker(binary, "--postgres", *flags, observe=True) as (port, http, _):
                allowed = flags == ("--test-mode",)
                with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                    result = self.raw_login(sock, b"trace", "ANONYMOUS", denied=not allowed, advertised=allowed)
                    if allowed:
                        send, receive = result
                        send(0, pika.spec.Connection.Close(200, "bye", 0, 0))
                        receive(0, pika.spec.Connection.CloseOk)
                for notify in (None, False, True):
                    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                        self.raw_login(sock, b"\0guest\0wrong", denied=True, notify=notify)
                snapshot = probe(http, "/metrics")[1]
                failures = 3 if allowed else 4
                self.assertIn(f"amqp_sql_authentication_failures_total {failures}\n".encode(), snapshot)
                self.assertIn(b"amqp_sql_authentication_deferrals_total 0\n", snapshot)

    def test_account_amqplain(self):
        self.account("set-password", "alice", b"secret")
        self.account("grant-root", "alice")
        with broker(binary, "--accounts", "--postgres") as port:
            with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                fields = []
                pika.data.encode_table(fields, {"PASSWORD": "secret", "LOGIN": "alice"})
                send, receive = self.raw_login(sock, b"".join(fields)[4:], "AMQPLAIN")
                send(0, pika.spec.Connection.Close(200, "bye", 0, 0))
                receive(0, pika.spec.Connection.CloseOk)
            with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                fields = []
                pika.data.encode_table(fields, {"LOGIN": "alice", "PASSWORD": "wrong"})
                self.raw_login(sock, b"".join(fields)[4:], "AMQPLAIN", denied=True)

    def test_invalid_frame_terminates_session(self):
        spec = pika.spec
        late = pika.frame.Method(1, spec.Queue.Declare(queue="late")).marshal()
        with broker(binary, "--test-mode", "--postgres") as port:
            for malformed, code in (
                (b"\x08\0\x01\0\0\0\0", 505),  # heartbeat on channel 1
                (b"\0\0\x01\0\0\0\x15", 501),  # unknown type
                (b"\x01\0\x01\xff\xff\xff\xff", 501),  # oversized
                (b"\x08\0\0\0\0\0\x01", 501),  # heartbeat with content
                (b"\x08\0\0\0\0\0\0\0", 501),  # bad frame end
            ):
                with self.subTest(frame=malformed), socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
                    send, receive = self.raw_login(sock, b"\0guest\0guest")
                    send(1, spec.Channel.Open())
                    receive(1, spec.Channel.OpenOk)
                    sock.sendall(malformed + late)
                    self.assertEqual(receive(0, spec.Connection.Close).reply_code, code)
                    self.assertEqual(sock.recv(1), b"")
            self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues WHERE name='late'").fetchone(), (0,))

    def test_close_with_queued_channel_data(self):
        with broker(binary, "--test-mode", "--postgres", observe=True) as (port, http, _):
            with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
                spec = pika.spec
                send, receive = self.raw_login(sock, b"\0guest\0guest")
                send(1, spec.Channel.Open())
                receive(1, spec.Channel.OpenOk)
                close = pika.frame.Method(0, spec.Connection.Close(200, "bye", 0, 0)).marshal()
                late = pika.frame.Method(1, spec.Queue.Declare(queue="late")).marshal()
                sock.sendall(close + late * 4096)
                receive(0, spec.Connection.CloseOk)
                self.assertEqual(sock.recv(1), b"")
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.queues WHERE name='late'").fetchone(), (0,))
                # Keep our write half open past the broker's absolute deadline.
                for _ in range(50):
                    if b"amqp_sql_connections 0\n" in probe(http, "/metrics")[1]:
                        break
                    time.sleep(.05)
                else:
                    self.fail("closed connection retained its slot")

    def test_interleaved_channels_and_confirm_tags(self):
        # Use Pika's codec directly so the frame schedule is deterministic.
        self.sql.execute("""
            SELECT amqp.declare_queue(id,'jobs',true,false,'',1000,8)
            FROM amqp.vhosts WHERE name='/'
        """)
        with broker(binary, "--test-mode", "--postgres") as port:
            with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
                spec = pika.spec
                send, receive = self.raw_login(sock, b"\0guest\0guest")
                for channel in (1, 2):
                    send(channel, spec.Channel.Open())
                    receive(channel, spec.Channel.OpenOk)
                    send(channel, spec.Confirm.Select())
                    receive(channel, spec.Confirm.SelectOk)
                    send(channel, spec.Basic.Publish(routing_key="jobs"))
                    sock.sendall(pika.frame.Header(channel, 4, pika.BasicProperties()).marshal())
                    sock.sendall(pika.frame.Body(channel, b"ab").marshal())
                for channel in (2, 1):
                    sock.sendall(pika.frame.Body(channel, bytes([channel, channel])).marshal())
                    ack = receive(channel, spec.Basic.Ack)
                    self.assertEqual((ack.delivery_tag, ack.multiple), (1, False))
                send(2, spec.Basic.Publish(routing_key="jobs"))
                sock.sendall(pika.frame.Header(2, 0, pika.BasicProperties()).marshal())
                ack = receive(2, spec.Basic.Ack)
                self.assertEqual((ack.delivery_tag, ack.multiple), (2, True))
                rows = self.sql.execute("SELECT body FROM amqp.messages ORDER BY seq").fetchall()
                self.assertEqual(rows, [(b"ab\x02\x02",), (b"ab\x01\x01",), (b"",)])

    def test_basic_configured_frame_limit(self):
        for limit in [4096, 262144]:
            with self.subTest(limit=limit), broker(binary, "--test-mode", "--postgres",
                    "--max-connections", "16", "--frame-max", str(limit)) as port:
                with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                    send, receive = self.raw_login(sock, b"\0guest\0guest", expected_frame_max=limit)
                    send(0, pika.spec.Connection.Close(200, "bye", 0, 0))
                    receive(0, pika.spec.Connection.CloseOk)
                with connect(port) as c:
                    ch = c.channel()
                    ch.queue_declare("work")
                    ch.confirm_delivery()
                    body = bytes(range(256)) * 1025
                    ch.basic_publish("", "work", body)
                    self.assertEqual(ch.basic_get("work", auto_ack=True)[2], body)

    def test_large_header_small_body_frames(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("large")
                ch.confirm_delivery()
                props = pika.BasicProperties(headers={"big": "x" * 50000})
                body = b"y" * 50000
                ch.basic_publish("", "large", body, props)
                ch.basic_publish("", "large", body, props)
            with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                spec = pika.spec
                send, receive = self.raw_login(sock, b"\0guest\0guest")
                send(1, spec.Channel.Open())
                receive(1, spec.Channel.OpenOk)
                for push in (False, True):
                    if push:
                        send(1, spec.Basic.Consume(queue="large", consumer_tag="rx", no_ack=True))
                        receive(1, spec.Basic.ConsumeOk)
                        receive(1, spec.Basic.Deliver)
                    else:
                        send(1, spec.Basic.Get(queue="large", no_ack=True))
                        receive(1, spec.Basic.GetOk)
                    header = pika.frame.Header(1, len(body), props).marshal()
                    self.assertEqual(sock.recv(len(header), socket.MSG_WAITALL), header)
                    for start in range(0, len(body), 4088):
                        frame = pika.frame.Body(1, body[start:start+4088]).marshal()
                        self.assertEqual(sock.recv(len(frame), socket.MSG_WAITALL), frame)
                send(0, spec.Connection.Close(200, "bye", 0, 0))
                receive(0, spec.Connection.CloseOk)

    def test_large_publish_configured_slots(self):
        options = ("--test-mode", "--postgres", "--message-buffers", "4", "--max-message-size", "16777216")
        payload = bytes(range(256)) * 65535
        with broker(binary, *options) as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("big", durable=True)
            ch.confirm_delivery()
            ch.basic_publish("", "big", payload, pika.BasicProperties(delivery_mode=2))
        with broker(binary, *options) as port, connect(port) as c:
            ch = c.channel()
            self.assertEqual(ch.basic_get("big", auto_ack=True)[2], payload)
            self.assertIsNone(ch.basic_get("big")[0])

    def test_oversized_content_closes_only_its_channel(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                healthy = c.channel()
                healthy.queue_declare("orders")
                limited = c.channel()
                limited.confirm_delivery()
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    limited.basic_publish("", "orders", b"x" * (1024 * 1024))
                self.assertEqual(error.exception.reply_code, 311)
                healthy.confirm_delivery()
                healthy.basic_publish("", "orders", b"after")
                self.assertEqual(self.sql.execute("SELECT body FROM amqp.messages").fetchall(),
                                 [(b"after",)])

    def test_delivery_rebind_late_failure_is_never_replayed(self):
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work")
            ch.confirm_delivery()
            for body in (b"first", b"second"):
                ch.basic_publish("", "work", body)
            self.sql.execute("""
                CREATE SEQUENCE amqp.claim_attempts;
                CREATE FUNCTION amqp.abort_claim() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    PERFORM nextval('amqp.claim_attempts');
                    RAISE EXCEPTION 'after execution' USING ERRCODE='0A000';
                END $$;
                CREATE CONSTRAINT TRIGGER fail_claim AFTER UPDATE ON amqp.dispatch
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.ready=1 AND NEW.ready=0)
                EXECUTE FUNCTION amqp.abort_claim()
            """)
            self.assertEqual(ch.basic_get("work", auto_ack=True)[2], b"first")
            with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                ch.basic_get("work", auto_ack=True)
            self.assertEqual(error.exception.reply_code, 506)
            self.assertEqual(self.sql.execute("SELECT last_value,is_called FROM amqp.claim_attempts").fetchone(),
                             (1, True))
            self.sql.execute("DROP TRIGGER fail_claim ON amqp.dispatch")
            self.assertEqual(c.channel().basic_get("work", auto_ack=True)[2], b"second")

    def test_delivery_rebind_missing_statement(self):
        from postgres_rebind import invalidate_statement

        for statement in (b"WITH registration AS MATERIALIZED", b"WITH released AS MATERIALIZED"):
            with self.subTest(statement=statement), invalidate_statement(statement) as injected, \
                    broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
                ch = c.channel()
                ch.confirm_delivery()
                for queue in ("left", "right"):
                    ch.queue_declare(queue)
                for i in range(6):
                    ch.basic_publish("", "left" if i % 2 == 0 else "right", bytes([i]) * 8192)
                for i in range(6):
                    method, _, body = ch.basic_get("left" if i % 2 == 0 else "right")
                    self.assertEqual(body, bytes([i]) * 8192)
                    self.assertEqual(method.delivery_tag, i + 1)
                for tag in range(1, 7):
                    ch.basic_ack(tag)
                self.assertIsNone(ch.basic_get("left")[0])
                self.assertIsNone(ch.basic_get("right")[0])
                self.assertEqual(len(injected), 1)
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.outstanding").fetchone(), (0,))

    def test_direct_publish_rebind_missing_statement(self):
        from postgres_rebind import invalidate_statement

        with invalidate_statement() as injected, broker(binary, "--test-mode", "--postgres") as port, \
                connect(port) as c:
            ch = c.channel()
            ch.queue_declare("work", durable=True)
            ch.confirm_delivery()
            bodies = [b"first", bytes(range(256)) * 32, b"third"]
            for body in bodies:
                ch.basic_publish("", "work", body, mandatory=True)
            self.assertEqual(len(injected), 1)
            rows = self.sql.execute("SELECT body FROM amqp.messages ORDER BY seq").fetchall()
            self.assertEqual(rows, [(body,) for body in bodies])

    def test_direct_publish_rebind_and_rollback(self):
        self.sql.execute("""
            CREATE SEQUENCE amqp.failure_count;
            CREATE FUNCTION amqp.abort_one() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.body='abort'::bytea THEN
                    PERFORM nextval('amqp.failure_count');
                    RAISE EXCEPTION 'late feature error' USING ERRCODE='0A000';
                END IF;
                RETURN NULL;
            END $$;
            CREATE CONSTRAINT TRIGGER fail_one AFTER INSERT ON amqp.messages_1
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_one()
        """)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            ch = c.channel()
            for name in ("left", "right"):
                ch.queue_declare(name, durable=True)
            ch.confirm_delivery()
            for n in range(12):
                key = "left" if n % 2 == 0 else "right"
                ch.basic_publish("", key, bytes([n]), pika.BasicProperties(priority=n), mandatory=True)
            with self.assertRaises(pika.exceptions.NackError):
                ch.basic_publish("", "left", b"abort")
            # A matching SQLSTATE after BindComplete cannot trigger a retry.
            self.assertEqual(self.sql.execute("SELECT last_value FROM amqp.failure_count").fetchone(), (1,))
            ch.basic_publish("", "right", b"after")
            self.assertEqual(ch.queue_declare("left", passive=True).method.message_count, 6)
            # A different unnamed Parse must force the next publish to parse again.
            ch.basic_publish("", "left", b"fresh")
            ch.basic_publish("", "right", b"last")
            rows = self.sql.execute("""
                SELECT q.name,m.body FROM amqp.messages m JOIN amqp.queues q ON q.id=m.queue_id
                ORDER BY m.seq
            """).fetchall()
            self.assertEqual(rows, [("left" if n % 2 == 0 else "right", bytes([n])) for n in range(12)]
                             + [("right", b"after"), ("left", b"fresh"), ("right", b"last")])

    def test_failed_publish_commit_nacks_and_recovers(self):
        self.sql.execute("""
            CREATE FUNCTION amqp.abort_publish() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'rollback publish at commit' USING ERRCODE='23514';
            END $$;
            CREATE CONSTRAINT TRIGGER fail_publish AFTER INSERT ON amqp.messages_1
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.abort_publish()
        """)
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("jobs", durable=True)
                ch.confirm_delivery()
                with self.assertRaises(pika.exceptions.NackError):
                    ch.basic_publish("", "jobs", b"rolled back")
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.messages").fetchone(), (0,))
                self.assertEqual(self.sql.execute("SELECT ready FROM amqp.dispatch").fetchone(), (0,))
                self.sql.execute("DROP TRIGGER fail_publish ON amqp.messages_1")
                ch.basic_publish("", "jobs", b"committed")
                self.assertEqual(self.sql.execute("SELECT body FROM amqp.messages").fetchone(),
                                 (b"committed",))

    def test_late_commit_error_never_returns_declare_ok(self):
        # The statement returns its DataRow before this deferred trigger fires.
        self.sql.execute("""
            CREATE FUNCTION amqp.fail_late() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'rollback at commit' USING ERRCODE='23514';
            END $$;
            CREATE CONSTRAINT TRIGGER fail_late AFTER INSERT ON amqp.queues
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.fail_late()
        """)
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                with self.assertRaises(pika.exceptions.ChannelClosedByBroker) as error:
                    c.channel().queue_declare("rollback", durable=True)
                self.assertEqual(error.exception.reply_code, 506)
                count = self.sql.execute("SELECT count(*) FROM amqp.queues").fetchone()[0]
                self.assertEqual(count, 0)
                self.sql.execute("DROP TRIGGER fail_late ON amqp.queues")
                self.assertEqual(c.channel().queue_declare("retry").method.queue, "retry")

    def test_observe_inflight_confirm_on_shutdown(self):
        self.sql.execute("""
            CREATE FUNCTION amqp.slow_publish() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_sleep(0.7); RETURN NEW; END $$;
            CREATE CONSTRAINT TRIGGER slow_publish AFTER INSERT ON amqp.messages_1
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION amqp.slow_publish()
        """)
        with broker(binary, "--test-mode", "--postgres", observe=True) as (port, _, process):
            client = connect(port)
            ch = client.channel()
            ch.queue_declare("jobs", durable=True)
            ch.confirm_delivery()
            # Read raw frames so a single TCP read containing both the confirm
            # and the forced close cannot hide the ordering behind callbacks.
            ch._impl.basic_publish("", "jobs", b"survives")
            client._flush_output()
            with client._impl._transport._sock as sock:
                sock.settimeout(3)
                for _ in range(60):
                    if self.sql.execute("""SELECT 1 FROM pg_stat_activity
                        WHERE datname=current_database() AND application_name='amqp-sql'
                          AND wait_event='PgSleep'""").fetchone():
                        break
                    time.sleep(.005)
                else:
                    self.fail("deferred trigger never ran")
                process.terminate()
                self.assertEqual(self.sql.execute("SELECT count(*) FROM amqp.messages").fetchone(), (0,))
                with sock.makefile("rb") as stream:
                    for method in (b"\x00\x3c\x00\x50", b"\x00\x0a\x00\x32\x01\x40"):
                        for _ in range(5):
                            header = stream.read(7)
                            if header != b"\x08" + bytes(6):
                                break
                            self.assertEqual(stream.read(1), b"\xce")
                        self.assertEqual(header[:1], b"\x01")
                        length = int.from_bytes(header[3:], "big")
                        self.assertLess(length, 128)
                        self.assertTrue(stream.read(length).startswith(method))
                        self.assertEqual(stream.read(1), b"\xce")
            self.assertEqual(process.wait(timeout=3), 0)
        with broker(binary, "--test-mode", "--postgres") as port, connect(port) as c:
            self.assertEqual(c.channel().basic_get("jobs", auto_ack=True)[2], b"survives")

    def test_observe_durable_source_budget(self):
        def sample(http, sources):
            for _ in range(90):
                body = probe(http, "/metrics")[1]
                if b"amqp_sql_queues 1\n" in body:
                    if sources is None and b"amqp_sql_durable_sources " not in body:
                        self.assertNotIn(b"amqp_sql_messages_parked", body)
                        return
                    if f"amqp_sql_durable_sources {sources}\n".encode() in body:
                        self.assertIn(b"amqp_sql_messages_parked 0\n", body)
                        return
                time.sleep(.1)
            self.fail(f"unexpected durable source sample for {sources}")

        with broker(binary, "--test-mode", "--postgres", observe=True) as (port, http, _):
            with connect(port) as c:
                c.channel().queue_declare("work", durable=True)
            # Simulate another listener with a larger consumer budget.
            self.sql.execute("""
                INSERT INTO amqp.durable_sources(vhost,container,link_name,queue_id,config,owner_id,token)
                SELECT q.vhost,'container',int8send(i),q.id,decode('01','hex'),50000,i
                  FROM amqp.queues q CROSS JOIN generate_series(1::bigint,4097) i
            """)
            sample(http, None)
            self.sql.execute("DELETE FROM amqp.durable_sources WHERE token=4097")
            sample(http, 4096)

    def test_observe_parked_deliveries(self):
        def sample(http, sources, leased, parked, size):
            keys = ("durable_sources", "messages_leased", "messages_parked", "messages_parked_bytes")
            for _ in range(90):
                body = probe(http, "/metrics")[1]
                if all(f"amqp_sql_{key} {value}\n".encode() in body
                       for key, value in zip(keys, (sources, leased, parked, size))):
                    for private in (b"secret-work", b"private-body", b"alice"):
                        self.assertNotIn(private, body)
                    if shutil.which("promtool"):
                        subprocess.run(["promtool", "check", "metrics"], input=body, check=True, timeout=5)
                    return
                time.sleep(.1)
            self.fail(f"missing storage totals for {sources, leased, parked, size}")

        flags = self.vhost_setup()
        with broker(binary, *flags, observe=True) as (port, http, _), \
                broker(binary, *flags, "--vhost", "blue", observe=True) as (_, blue, _), \
                self.account_login(port) as c:
            ch = c.channel()
            ch.queue_declare("secret-work", durable=True)
            ch.confirm_delivery()
            with wire.connect(port) as sock:
                self.open_session(sock, credentials=b"\0alice\0secret")
                self.stream_window_attach(sock, queue=b"secret-work", opening=False)
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x03"))
                for payload in (b"", b"private-body", b"accepted"):
                    ch.basic_publish("", "secret-work", payload, pika.BasicProperties(content_type="text/plain"))
                    self.assertTrue(wire.receive(sock).endswith(payload))
                self.stream_accept(sock, 2)
                sock.sendall(wire.frame(0x17, 0, b""))
                self.assertEqual(wire.receive(sock)[10], 0x17)
            sample(http, 1, 0, 2, len(b"private-body"))
            sample(blue, 0, 0, 0, 0)
            with wire.connect(port) as sock:
                self.open_session(sock, credentials=b"\0alice\0secret")
                self.stream_window_attach(sock, queue=b"secret-work", opening=False)
                sample(http, 1, 2, 0, 0)
                sock.sendall(wire.frame(0x13, 7, b"CR\x7fCR\x7fCCR\x02"))
                for i in range(2):
                    self.assertEqual(wire.receive(sock)[10], 0x14)
                sock.sendall(wire.frame(0x15, 5, b"ACR\x01B\0S$E"))
                self.assertEqual(wire.receive(sock)[10], 0x15)
                self.close_dynamic(sock)
            sample(http, 0, 0, 0, 0)

    def test_observe_pending_dead_letters(self):
        def sample(http, count):
            for _ in range(80):
                body = probe(http, "/metrics")[1]
                if f"amqp_sql_dead_letters_pending {count}\n".encode() in body:
                    self.assertNotIn(b"secret-source", body)
                    if shutil.which("promtool"):
                        subprocess.run(["promtool", "check", "metrics"], input=body, check=True, timeout=5)
                    key = b"amqp_sql_dead_letter_oldest_age_seconds "
                    return int(next(line.removeprefix(key) for line in body.splitlines() if line.startswith(key)))
                time.sleep(.1)
            self.fail(f"pending dead letters did not reach {count}")

        flags = self.vhost_setup()
        with broker(binary, *flags, observe=True) as (root, http, _), \
                broker(binary, *flags, "--vhost", "blue", observe=True) as (blue, http_blue, _), \
                self.account_login(root) as a, self.account_login(blue, vhost="blue") as b:
            left, right = a.channel(), b.channel()
            for ch, n in [(left, 2), (right, 1)]:
                ch.queue_declare("secret-source", arguments={
                    "x-max-length": 0, "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": "later"})
                ch.confirm_delivery()
                for _ in range(n):
                    ch.basic_publish("", "secret-source", b"dead")
            self.sql.execute("""
                UPDATE amqp.dead_letters l SET died=statement_timestamp()-CASE
                    WHEN v.name='blue' THEN interval '2 hours'
                    WHEN l.seq=(SELECT min(seq) FROM amqp.dead_letters) THEN interval '1 minute'
                    ELSE interval '10 seconds' END
                FROM amqp.queues q JOIN amqp.vhosts v ON q.vhost=v.id WHERE q.id=l.queue_id
            """)
            self.assertTrue(60 <= sample(http, 2) < 120)
            self.assertTrue(7200 <= sample(http_blue, 1) < 7260)
            left.queue_declare("later")
            right.queue_delete("secret-source")
            self.assertEqual(sample(http, 0), 0)
            self.assertEqual(sample(http_blue, 0), 0)
            self.assertEqual(left.queue_declare("later", passive=True).method.message_count, 2)

    def test_observe_recovery_and_drain(self):
        with broker(binary, "--test-mode", "--postgres", "--shutdown-delay-ms", "600",
                    observe=True) as (port, http_port, process):
            def ready(expected):
                for _ in range(80):
                    if probe(http_port, "/health/ready")[0] == expected:
                        return
                    time.sleep(.05)
                self.fail(f"readiness did not reach {expected}")

            ready(200)
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("private-name")
                ch.confirm_delivery()
                ch.basic_publish("", "private-name", b"private-body")
                for _ in range(65):
                    body = probe(http_port, "/metrics")[1]
                    if b"amqp_sql_messages_ready 1\n" in body:
                        break
                    c.sleep(.1)
                self.assertIn(b"amqp_sql_messages_ready 1\n", body)
                self.assertNotIn(b"private", body)
            ident = sql.Identifier(self.sql.info.dbname)
            admin = db("postgres")
            self.addCleanup(admin.close)
            admin.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS false").format(ident))
            try:
                self.sql.execute("""SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                    WHERE datname=current_database() AND application_name='amqp-sql'""")
                ready(503)
                self.assertEqual(probe(http_port, "/health/live")[0], 200)
                self.assertEqual(probe(http_port, "/metrics")[0], 200)
            finally:
                admin.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS true").format(ident))
            ready(200)
            c = connect(port)
            with wire.connect(port) as sock:
                self.open_session(sock)
                process.terminate()
                ready(503)
                self.assertEqual(probe(http_port, "/health/live")[0], 200)
                with self.assertRaises(pika.exceptions.ConnectionClosedByBroker) as close:
                    c.sleep(2)
                self.assertEqual(close.exception.reply_code, 320)
                self.assertIn(b"amqp:connection:forced", wire.receive(sock))
            self.assertEqual(process.wait(timeout=3), 0)

    def test_watchdog_without_online_database(self):
        with supervisor() as sock, broker(binary, "--accounts", "--postgres", "--message-buffers", "4",
                                          "--max-connections", "8", observe=True) as (_, http, proc):
            check_privileges(self, proc, 4)
            self.assertEqual(sock.recv(64), b"READY=1")
            self.assertEqual(sock.recv(64), b"WATCHDOG=1")
            self.sql.execute("UPDATE amqp.schema_version SET broker_id=gen_random_uuid()")
            killed = self.sql.execute("""
                SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                WHERE datname=current_database() AND application_name='amqp-sql'
            """).fetchall()
            self.assertTrue(killed and all(row[0] for row in killed))
            for _ in range(60):
                if probe(http, "/health/ready")[0] == 503:
                    break
                time.sleep(.05)
            for _ in range(6):
                self.assertEqual(sock.recv(64), b"WATCHDOG=1")
                self.assertEqual(probe(http, "/health/live")[0], 200)
                self.assertEqual(probe(http, "/health/ready")[0], 503)

    def test_reconnect_checks_broker_identity(self):
        with broker(binary, "--test-mode", "--postgres", observe=True) as (port, http_port, _):
            identity = self.sql.execute("SELECT broker_id FROM amqp.schema_version").fetchone()[0]
            self.sql.execute("UPDATE amqp.schema_version SET broker_id=gen_random_uuid()")
            killed = self.sql.execute("""
                SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                WHERE datname=current_database() AND application_name='amqp-sql'
            """).fetchall()
            self.assertTrue(killed and all(row[0] for row in killed))
            # Wait through retries. A different store can have identical vhost IDs.
            for _ in range(60):
                if probe(http_port, "/health/ready")[0] == 503:
                    break
                time.sleep(.05)
            for _ in range(10):
                time.sleep(.1)
                self.assertEqual(probe(http_port, "/health/ready")[0], 503)
            self.sql.execute("UPDATE amqp.schema_version SET broker_id=%s", (identity,))
            for _ in range(160):
                if probe(http_port, "/health/ready")[0] == 200:
                    break
                time.sleep(.05)
            self.assertEqual(probe(http_port, "/health/ready")[0], 200)
            with connect(port) as c:
                c.channel().queue_declare("recovered")

    def test_reconnect_after_database_sessions_drop(self):
        with broker(binary, "--test-mode", "--postgres") as port:
            with connect(port) as c:
                ch = c.channel()
                ch.queue_declare("before", durable=True)
                ch.confirm_delivery()
                ch.basic_publish("", "before", b"one")
                ch.basic_publish("", "before", b"two")
                killed = self.sql.execute("""
                    SELECT pg_terminate_backend(pid),pid FROM pg_stat_activity
                    WHERE datname=current_database() AND application_name='amqp-sql'
                """).fetchall()
                self.assertGreater(len(killed), 0)
                self.assertTrue(all(row[0] for row in killed))
                for _ in range(50):
                    c.sleep(0.1)
                    restored = self.sql.execute("""
                        SELECT count(*) FROM pg_stat_activity
                        WHERE datname=current_database() AND application_name='amqp-sql'
                          AND pid<>ALL(%s) AND state='idle' AND (query LIKE '%%schema_version%%' OR query LIKE '%%maintain_segments%%'
                               OR query LIKE '%%amqp.unsubscribe%%' OR query LIKE '%%amqp.claim_letter%%'
                               OR query LIKE '%%amqp.renew_dispatch%%')
                    """, ([pid for _, pid in killed],)).fetchone()[0]
                    if restored == len(killed):
                        break
                self.assertEqual(restored, len(killed))
                ch.basic_publish("", "before", b"three")
                ch.basic_publish("", "before", b"four")
                info = ch.queue_declare("before", passive=True).method
                self.assertEqual((info.queue, info.message_count), ("before", 4))

    def test_descriptor_pressure_commit_and_drain(self):
        flags = ("--test-mode", "--postgres", "--max-connections", "8",
                 "--db-connections", "3", "--message-buffers", "4")
        # The three PostgreSQL sockets are additional to the 40 descriptors
        # needed for this listener with HTTP observation and no database.
        with self.assertRaisesRegex(RuntimeError, "needs at least 43 file descriptors"):
            with broker(binary, *flags, observe=True, nofile=(8, 42)):
                self.fail("started without PostgreSQL descriptor capacity")
        with broker(binary, *flags, observe=True, nofile=(8, 43)) as (port, _, proc):
            self.assertEqual(resource.prlimit(proc.pid, resource.RLIMIT_NOFILE), (43, 43))
            c = connect(port)
            ch = c.channel()
            ch.queue_declare("pressure", durable=True)
            ch.confirm_delivery()
            ch.basic_publish("", "pressure", b"first")
            method, _, body = ch.basic_get("pressure")
            self.assertEqual(body, b"first")
            resource.prlimit(proc.pid, resource.RLIMIT_NOFILE, (3, 43))
            with socket.create_connection(("127.0.0.1", port), timeout=2) as pending:
                pending.sendall(b"AMQP\0\0\x09\x01")
                pending.settimeout(.15)
                with self.assertRaises(socket.timeout):
                    pending.recv(1)
                ch.basic_ack(method.delivery_tag)
                ch.basic_publish("", "pressure", b"committed")
                proc.terminate()
                with self.assertRaises(pika.exceptions.ConnectionClosedByBroker) as close:
                    c.sleep(2)
                self.assertEqual(close.exception.reply_code, 320)
                self.assertEqual(proc.wait(timeout=3), 0)
        with broker(binary, *flags) as port, connect(port) as c:
            ch = c.channel()
            self.assertEqual(ch.basic_get("pressure", auto_ack=True)[2], b"committed")
            self.assertIsNone(ch.basic_get("pressure", auto_ack=True)[0])

    def test_startup_memory_plan(self):
        for login in ["--test-mode", "--accounts"]:
            args = [login, "--postgres", "--db-connections", "2", "--message-buffers", "5",
                    "--max-message-size", "65537", "--max-connections", "7"]
            plan = json.loads(self.vhost_cmd("serve", "--memory-plan", *args))
            with broker(binary, *args, "--max-pool-bytes", str(plan["total"]), observe=True) as (_, http, proc):
                self.assertEqual(probe(http, "/health/live")[0], 200)
                proc.terminate()
                proc.wait(timeout=5)
                line = proc.stderr.readline()
                self.assertTrue(line.startswith("amqp-sql: pool bytes "), line)
                self.assertEqual(json.loads(line.removeprefix("amqp-sql: pool bytes ")), plan)

    def test_startup_rejects_incompatible_schema(self):
        for version in (75, 999):
            self.sql.execute("UPDATE amqp.schema_version SET version=%s", (version,))
            with self.assertRaisesRegex(RuntimeError, "PostgreSQL session setup failed"):
                with broker(binary, "--test-mode", "--postgres"):
                    self.fail("served with an incompatible database")


if __name__ == "__main__":
    binary = sys.argv.pop(1)
    unittest.main()
