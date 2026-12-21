"""Storage integration tests. Each test creates and drops its own database.

Requires PostgreSQL 16+, CREATEDB, psql and psycopg 3. Use PGHOST, PGPORT,
PGUSER and PGPASSFILE to select the server. No existing broker DB is touched.
"""

import os
import struct
import subprocess
import sys
import unittest
import uuid
from pathlib import Path
from random import Random

import psycopg
from psycopg import sql


def db(name):
    return psycopg.connect(dbname=name, autocommit=True, connect_timeout=5,
                           options="-c statement_timeout=5000 -c lock_timeout=500 "
                                   "-c idle_in_transaction_session_timeout=10000")


class Storage(unittest.TestCase):
    def setUp(self):
        self.name = "amqp_test_" + uuid.uuid4().hex
        admin = db("postgres")
        self.addCleanup(admin.close)
        ident = sql.Identifier(self.name)
        admin.execute(sql.SQL("CREATE DATABASE {}").format(ident))
        self.addCleanup(admin.execute, sql.SQL("DROP DATABASE {}").format(ident))
        self.migrate()
        self.a = db(self.name)
        self.addCleanup(self.a.close)
        self.b = db(self.name)
        self.addCleanup(self.b.close)
        self.host = self.one("SELECT id FROM amqp.vhosts WHERE name='/'")
        self.pub = self.one("INSERT INTO amqp.publishers(vhost) VALUES(%s) RETURNING id", self.host)
        self.q = self.queue("orders")

    def migrate(self, success=True):
        result = subprocess.run([binary, "migrate"], capture_output=True, timeout=30,
                                env=dict(os.environ, PGDATABASE=self.name))
        self.assertEqual(result.returncode == 0, success, result.stderr)
        return result.stderr

    def one(self, query, *params):
        return self.a.execute(query, params or None).fetchone()[0]

    def queue(self, name, size=1000, host=None, leased=8):
        return self.one("SELECT amqp.declare_queue(%s,%s,true,false,'',%s,%s)",
                        host or self.host, name, size, leased)

    def publish(self, seq, targets, body=b"item"):
        return self.one("SELECT amqp.publish(%s,%s,%s::bigint[],'','orders',%s,%s)",
                        self.pub, seq, targets, b"\x00\x00", body)

    def claim(self, epoch=1, owner=1, auto=False, queue=None):
        return self.a.execute(
            "SELECT delivery_id, redelivered, remaining, body FROM amqp.claim(%s,%s,%s,%s)",
            (queue or self.q, owner, epoch, auto)).fetchone()

    def settle(self, delivery, requeue=False, epoch=1, owner=1):
        return self.one("SELECT amqp.settle(%s,%s,%s,%s,%s)",
                        self.q, owner, epoch, delivery, requeue)

    def test_stream_policy_upgrade_and_serialization(self):
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,-1,-1,'')")
        self.assertTrue(self.publish(1, [q]))
        self.assertTrue(self.publish(2, [q]))
        self.a.execute("""
            DROP TRIGGER update_stream_expiry ON amqp.dispatch;
            DROP TABLE amqp.stream_policies;
            UPDATE amqp.dispatch SET ready_bytes=NULL WHERE stream_next IS NOT NULL;
            UPDATE amqp.schema_version SET version=62
        """)
        self.migrate()
        self.migrate()
        declare = "SELECT qid FROM amqp.open_stream('later',10000,100,10,-1,-1,'')"
        with self.a.transaction():
            self.one("SELECT amqp.change_stream_policy('/',false,'cap','.*',decode('01','hex'),1,4,60000)")
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute(declare)
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute("SELECT body FROM amqp.stream_record(%s,0)", (q,))
        self.assertEqual(self.one("SELECT stream_offset FROM amqp.stream_record(%s,0)", q), 1)
        later = self.one(declare)
        self.assertEqual(self.a.execute("SELECT max_bytes,message_ttl FROM amqp.dispatch WHERE queue_id=%s",
                                        (later,)).fetchone(), (4, 60000))
        self.a.execute("""SELECT amqp.change_stream_policy('/',true,i::text,'.*',
                          decode('01','hex'),i,i) FROM generate_series(1,63) i""")
        with self.assertRaisesRegex(psycopg.Error, "policy limit"):
            self.one("SELECT amqp.change_stream_policy('/',false,'extra','.*',decode('01','hex'),64,0)")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.stream_policies"), 64)

    def test_stream_policy_age_backlog(self):
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,-1,-1,'')")
        for seq in range(1, 386):
            self.assertTrue(self.publish(seq, [q]))
        self.a.execute("SELECT pg_sleep(1.05)")
        self.one("SELECT amqp.change_stream_policy('/',false,'age','.*',decode('01','hex'),1,NULL,1000)")
        # Tightening expires 64 records. Reading advances another batch, but
        # must hide the still-expired record at the new head.
        self.assertEqual(self.one("SELECT amqp.stream_position(%s,'first')", q), 64)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.stream_record(%s,0)", q), 0)
        clear = "SELECT amqp.change_stream_policy('/',false,'age')"
        with self.assertRaises(psycopg.Error) as err:
            self.one(clear)
        self.assertEqual(err.exception.sqlstate, 'AQ506')
        self.assertEqual(self.one("SELECT amqp.stream_position(%s,'first')", q), 128)
        self.assertEqual(self.one("SELECT amqp.sweep_expired()"), 64)
        self.one(clear)
        self.assertEqual(self.one("SELECT amqp.stream_position(%s,'first')", q), 385)
        self.assertTrue(self.publish(386, [q]))
        self.assertEqual(self.one("SELECT stream_offset FROM amqp.stream_record(%s,0)", q), 385)

    def test_stream_policy_age_changes(self):
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,-1,-1,'')")
        change = """SELECT amqp.change_stream_policy('/',false,'age','.*',decode('01','hex'),
                    1,NULL,%s)"""
        self.assertTrue(self.publish(1, [q]))
        self.one(change, 1000)
        self.assertTrue(self.publish(2, [q]))
        self.one(change, 60000)
        self.a.execute("SELECT pg_sleep(1.05)")
        # The second record's original deadline has elapsed but retention was extended.
        self.assertEqual(self.one("SELECT body FROM amqp.stream_record(%s,1)", q), b"item")
        self.one(change, 1000)
        self.assertEqual(self.one("SELECT amqp.stream_position(%s,'first')", q), 2)
        self.assertTrue(self.publish(3, [q]))
        self.a.execute("SELECT pg_sleep(1.05)")
        self.one("SELECT amqp.change_stream_policy('/',false,'age')")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.stream_record(%s,0)", q), 0)
        self.assertTrue(self.publish(4, [q]))
        self.assertEqual(self.one("SELECT stream_offset FROM amqp.stream_record(%s,0)", q), 3)
        self.assertIsNone(self.one("SELECT head_expires FROM amqp.dispatch WHERE queue_id=%s", q))

    def test_stream_policy_model(self):
        change = """SELECT amqp.change_stream_policy('/',%s,%s,'.*',decode('01','hex'),%s,%s,%s)"""
        self.one(change, False, 'low', 1, 16, 2000)
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,8,60000,'')")
        def effective():
            return self.a.execute("SELECT max_bytes,message_ttl FROM amqp.dispatch WHERE queue_id=%s",
                                  (q,)).fetchone()
        self.assertEqual(effective(), (16, 2000))
        for seq in range(1, 5):
            self.assertTrue(self.publish(seq, [q]))
        for op, name, rank, cap, age, expected in (
                (False, 'z', 2, 20, None, (20, 60000)),
                (True, 'limit', 1, 12, None, (12, 60000)),
                (False, 'a', 2, 4, 3000, (4, 3000)),
                (True, 'limit', 1, 24, None, (4, 3000))):
            self.one(change, op, name, rank, cap, age)
            self.assertEqual(effective(), expected)
        for op, name in [(True, 'limit'), (False, 'a'), (False, 'z'), (False, 'low')]:
            self.one("SELECT amqp.change_stream_policy('/',%s,%s)", op, name)
        self.assertEqual(effective(), (8, 60000))
        self.assertEqual(self.one("SELECT stream_offset FROM amqp.stream_record(%s,0)", q), 3)
        self.assertIsNone(self.one("SELECT max_bytes FROM amqp.dispatch WHERE queue_id=%s", self.q))

    def test_stream_policy_retained_prefix_model(self):
        random = Random(63)
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,-1,-1,'')")
        self.one("SELECT amqp.create_vhost('other')")
        self.one("SELECT amqp.change_stream_policy('other',false,'r','.*',decode('01','hex'),1,0)")
        caps = {}
        sizes = []
        seq = 0
        for _ in range(160):
            if random.randrange(3):
                size = random.randrange(10)
                seq += 1
                self.assertTrue(self.publish(seq, [q], bytes(size)))
                sizes.append(size)
            else:
                op = bool(random.randrange(2))
                if op in caps and random.randrange(3) == 0:
                    self.one("SELECT amqp.change_stream_policy('/',%s,'r')", op)
                    del caps[op]
                else:
                    caps[op] = random.randrange(32)
                    self.one("SELECT amqp.change_stream_policy('/',%s,'r','.*',decode('01','hex'),1,%s)",
                             op, caps[op])
            cap = min(caps.values(), default=None)
            if cap is not None:
                while sum(sizes) > cap:
                    sizes.pop(0)
            state = self.a.execute("""SELECT stream_next-ready,stream_next,ready_bytes,live_bytes,max_bytes
                                    FROM amqp.dispatch WHERE queue_id=%s""", (q,)).fetchone()
            self.assertEqual(state, (seq-len(sizes), seq, sum(sizes), sum(sizes)+2*len(sizes), cap))

    def test_stream_policy_eviction_budget(self):
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,-1,-1,'')")
        for seq in range(1, 258):
            self.assertTrue(self.publish(seq, [q]))
        # Simulate an uncapped stream created before schema 63.
        self.a.execute("UPDATE amqp.dispatch SET ready_bytes=NULL WHERE queue_id=%s", (q,))
        change = "SELECT amqp.change_stream_policy('/',true,'cap','.*',decode('01','hex'),1,%s)"
        with self.assertRaises(psycopg.Error) as err:
            self.one(change, 0)
        self.assertEqual(err.exception.sqlstate, 'AQ506')
        self.assertEqual(self.one("SELECT count(*) FROM amqp.stream_policies"), 0)
        self.assertEqual(self.one("SELECT amqp.stream_position(%s,'first')", q), 0)
        self.one(change, 4)
        self.assertEqual(self.one("SELECT amqp.stream_position(%s,'first')", q), 256)
        self.assertEqual(self.one("SELECT ready_bytes FROM amqp.dispatch WHERE queue_id=%s", q), 4)

    def test_durable_outcome_upgrade_and_fencing(self):
        self.a.execute("""
            DROP FUNCTION amqp.recover_target, amqp.record_target, amqp.checkpoint_target;
            ALTER TABLE amqp.durable_targets DROP COLUMN outcomes;
            UPDATE amqp.schema_version SET version=69
        """)
        attach = "SELECT amqp.attach_target('orders',1,2,3,'container','P',0,%s,2)"
        self.assertEqual(self.one(attach, b"\x01\x02\x01"), self.q)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        records = "SELECT outcomes FROM amqp.durable_targets"
        self.assertEqual(self.one(records), b"")
        self.assertEqual(self.one("SELECT amqp.release_target(1,2,3,true)"), 0)
        self.assertEqual(self.one(attach, b"\x02\x02\x01"), self.q)
        for routed, accepted in ((True, True), (True, False), (False, True)):
            self.assertEqual(self.one("SELECT amqp.record_target(1,2,3,%s,%s,%s)",
                                      b"\x01t\0", routed, accepted), accepted)
            self.assertEqual(self.one(records), b"\x01t$" if routed and accepted else b"\x01t&")
        with self.assertRaises(psycopg.Error):
            self.one("SELECT amqp.checkpoint_target(1,2,3,%s)", bytes(273))
        self.a.execute("UPDATE amqp.durable_targets SET expires=clock_timestamp()-interval '1 second'")
        for query in ("SELECT amqp.checkpoint_target(1,2,3,'')",
                      "SELECT amqp.record_target(1,2,3,decode('0000','hex'),true,true)"):
            with self.assertRaises(psycopg.Error):
                self.one(query)
        self.assertEqual(self.one(records), b"\x01t&")

    def test_durable_target_exchange_upgrade(self):
        self.a.execute("""
            DROP TABLE amqp.durable_targets;
            DROP FUNCTION amqp.attach_target, amqp.release_target, amqp.check_target;
            UPDATE amqp.schema_version SET version=67
        """)
        migrations = Path(__file__).resolve().parents[1] / "crates/runtime/migrations"
        self.a.execute((migrations / "0068.sql").read_text())
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 68)
        attach = "SELECT amqp.attach_target('orders',1,2,%s,'container',%s,0,%s,%s)"
        self.assertEqual(self.one(attach, 3, b"P", b"\x01\x02\x00", 1), self.q)
        check = "SELECT amqp.check_target(1,2,%s,%s)::text"
        generation = self.one(check, 3, self.q)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one(check, 3, self.q), generation)
        exchange = self.one("""INSERT INTO amqp.exchanges(vhost,name,kind,durable)
            VALUES(%s,'orders','direct',true) RETURNING id""", self.host)
        subject = b"\x01\x02\x00\x00"
        empty = b"\x01\x02\x00\x01"
        self.assertEqual(self.one(attach, 4, b"P", subject, 2), -406)
        self.assertEqual(self.one(attach, 4, b"E", subject, 1), -506)
        self.assertEqual(self.one(attach, 4, b"E", subject, 2), exchange)
        self.assertTrue(self.one(check, 4, -exchange))
        with self.assertRaises(psycopg.Error):
            self.one(check, 4, exchange)
        self.assertEqual(self.one("SELECT amqp.release_target(1,2,4,false)"), 0)
        self.assertEqual(self.one(attach, 4, b"E", empty, 2), -406)
        self.a.execute("DELETE FROM amqp.exchanges WHERE id=%s", (exchange,))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.durable_targets"), 1)
        self.assertEqual(self.one(check, 3, self.q), generation)

    def test_durable_target_upgrade_and_fencing(self):
        self.a.execute("""
            DROP TABLE amqp.durable_targets;
            DROP FUNCTION amqp.attach_target, amqp.release_target, amqp.check_target;
            UPDATE amqp.schema_version SET version=67
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)

        def attach(owner, link=b"P", mode=2):
            return self.one("SELECT amqp.attach_target('orders',%s,2,3,'container',%s,0,%s,1)",
                            owner, link, bytes([1, mode, 0]))

        self.assertEqual(attach(1), self.q)
        self.assertEqual(attach(2), -405)
        self.assertEqual(attach(2, b"Q"), -506)
        self.assertEqual(attach(2, mode=1), -406)
        self.a.execute("UPDATE amqp.durable_targets SET expires=clock_timestamp()-interval '1 second'")
        self.assertEqual(attach(2), self.q)
        self.assertEqual(self.one("SELECT amqp.release_target(1,2,0,false)"), 0)
        with self.assertRaises(psycopg.Error):
            self.one("SELECT amqp.release_target(1,2,3,true)")
        self.assertTrue(self.one("SELECT amqp.check_target(2,2,3,%s)", self.q))
        # The publication and the ownership check share a transaction lock.
        with self.a.transaction():
            self.assertTrue(self.one("SELECT amqp.check_target(2,2,3,%s)", self.q))
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute("SELECT amqp.release_target(2,2,3,false)")
        self.assertEqual(self.one("SELECT amqp.release_target(2,2,3,true)"), 0)
        self.assertEqual(attach(3, b"Q"), self.q)

    def test_stream_filter_retention(self):
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,16,60000,'')")
        self.assertEqual(self.one("""
            SELECT amqp.subscribe_at('history',1,1,1,1,false,0,false,'blue',false,'first',0)
        """), 0)
        for i, key in enumerate([b"blue", b"red", b"blue", b"red", b"blue"]):
            self.assertTrue(self.one("SELECT amqp.publish(%s,%s,%s::bigint[],'',%s,%s,%s)",
                                     self.pub, i+1, [q], key, bytes(2), i.to_bytes(4,"big")))
        # Byte retention passed the cursor. A clock step also put an expired
        # record inside the retained range behind a younger, nonmatching head.
        self.assertEqual(self.one("SELECT amqp.stream_position(%s,'first')", q),1)
        self.a.execute("""
            UPDATE amqp.messages SET appended_at=statement_timestamp()-interval '2 minutes'
            WHERE queue_id=%s AND stream_offset=2
        """, (q,))
        self.assertEqual(self.one("""
            SELECT position_id FROM amqp.pull_at('history',%s,1,42,1,false,4096,4096,1,1,60000)
        """, q),4)
        self.assertEqual(self.one("SELECT stream_pos FROM amqp.subscriptions"),5)
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s",q),4)

    def test_stream_filter_selection_model(self):
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,-1,-1,'')")
        self.a.execute("""
            DROP FUNCTION amqp.pull_at, amqp.subscribe_at;
            UPDATE amqp.schema_version SET version=73
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        rand = Random(74)
        keys = [b"orders.one" if i==0 or (i>515 and rand.randrange(3)==0) else b"other" for i in range(548)]
        for i,key in enumerate(keys):
            self.assertTrue(self.one("SELECT amqp.publish(%s,%s,%s::bigint[],'',%s,%s,%s)",
                                     self.pub, i+1, [q], key, b"\x00\x00", i.to_bytes(4,"big")))
        for token,expression,topic in [(1,b"orders.one",False),(2,b"orders.*",True)]:
            self.assertEqual(self.one("""
                SELECT amqp.subscribe_durable('history',1,%s,1,%s,0,%s,%s,'first',0,
                                              'container',%s,0,%s,2)
            """, token, token, expression, topic, bytes([token]), bytes([token])), 0)
        query = """SELECT code,position_id,body FROM amqp.pull_at('history',%s,1,%s,%s,false,4096,4096,1,%s,60000)"""
        for token in (1,2):
            pos = 0
            tag = 1
            cursor = "SELECT stream_pos FROM amqp.subscriptions WHERE token=%s"
            checkpoint = "SELECT checkpoint FROM amqp.durable_sources WHERE token=%s"
            for _ in range(len(keys)):
                page = keys[pos:pos+256]
                if not page:
                    break
                expected = None if b"orders.one" not in page else pos+page.index(b"orders.one")
                receiver = token+42
                args = (q,receiver,tag,token)
                self.a.execute("BEGIN")
                row = self.a.execute(query, args).fetchone()
                self.a.execute("ROLLBACK")
                self.assertEqual(self.one(cursor,token),pos)
                self.assertEqual(self.a.execute(query,args).fetchone(),row)
                if expected is None:
                    pos += len(page)
                    self.assertEqual(row,(206 if pos<len(keys) else 0,None,None))
                else:
                    pos = expected+1
                    self.assertEqual(row,(0,expected,expected.to_bytes(4,"big")))
                    if tag>1:
                        self.a.execute("DELETE FROM amqp.retired WHERE receiver=%s AND tag=%s", (receiver,tag))
                    tag += 1
                self.assertEqual(self.one(cursor,token),pos)
                self.assertEqual(self.one(checkpoint,token),0 if token==1 else pos)
            self.assertEqual(pos,len(keys))
            self.assertEqual(self.one("SELECT count(*) FROM amqp.retired WHERE source_token=%s",token),1)
            self.a.execute("DELETE FROM amqp.retired WHERE source_token=%s", (token,))
            self.assertEqual(self.one(checkpoint,token),len(keys))
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s",q),len(keys))

    def test_stream_acquisition_takeover_model(self):
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,32,-1,'')")
        register = """SELECT * FROM amqp.resume_stream('history',1,%s,1,1,0,NULL,false,'first',0,
                       'container','reader',0,decode('02','hex'),2,1,60000)"""
        for i in range(8):
            self.publish(i+1, [q])
        rand = Random(73)
        for iteration in range(16):
            token = 2*iteration+1
            first = rand.randrange(8)
            self.assertEqual(self.a.execute(register, (token,)).fetchone(), (0, 0, b""))
            for i in range(8):
                self.assertEqual(self.one("""
                    SELECT position_id FROM amqp.pull_at('history',%s,1,42,%s,false,4096,4096,1,%s,60000)
                """, q, i+1, token), i)
                if i >= first:
                    self.assertEqual(self.one("SELECT amqp.acquire_stream(1,%s,%s)", token, i), i)
            commit = "SELECT amqp.commit_stream(1,%s,%s)"
            with self.assertRaises(psycopg.Error):
                self.one(commit, token, first+1)
            self.a.execute("BEGIN")
            self.assertEqual(self.one(commit, token, first), 0)
            self.a.execute("ROLLBACK")
            self.assertEqual(self.one("SELECT provisional FROM amqp.durable_sources"), first)
            if iteration % 2 and iteration != 15:
                self.assertEqual(self.one(commit, token, first), 0)
                first = 8
            if iteration == 13:
                # A schema 72 window is committed even if the old registration is gone.
                self.a.execute("""
                    DROP TRIGGER rewind_acquisition ON amqp.durable_sources;
                    DROP FUNCTION amqp.rewind_acquisition, amqp.acquire_stream, amqp.commit_stream;
                    ALTER TABLE amqp.durable_sources DROP COLUMN provisional;
                    UPDATE amqp.schema_version SET version=72
                """)
                self.migrate()
                self.migrate()
            if iteration == 15:
                for seq in range(9, 17):
                    self.publish(seq, [q])
                floor = 8
            else:
                floor = 0
            self.assertEqual(self.one("SELECT amqp.unsubscribe(1,%s,NULL,NULL,1)", token), 0)
            self.a.execute("DELETE FROM amqp.retired WHERE receiver=42")
            status, _, row = self.a.execute(register, (token+1,)).fetchone()
            self.assertEqual(status, 0)
            self.assertEqual(row, b"".join(struct.pack(">q", i) for i in range(floor, first)))
            self.assertEqual(self.one("SELECT stream_pos FROM amqp.subscriptions"), max(first, floor))
            with self.assertRaises(psycopg.Error):
                self.one(commit, token, first)
            self.assertEqual(self.one("SELECT amqp.close_source(1,1,1,1)"), 0)
            self.a.execute("DELETE FROM amqp.retired WHERE owner_id=1")

    def test_acquisition_stream_rollback_model(self):
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,-1,-1,'')")
        self.a.execute("""
            DROP FUNCTION amqp.abort_stream;
            UPDATE amqp.schema_version SET version=71
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        for i in range(8):
            self.publish(i+1, [q])
        rand = Random(72)
        for level in (1, 2):
            self.assertEqual(self.one("""
                SELECT amqp.subscribe_durable('history',1,1,1,1,0,NULL,false,'first',0,
                                              'container','reader',0,%s,2)
            """, bytes([level])), 0)
            for i in range(8):
                self.assertEqual(self.one("""
                    SELECT position_id FROM amqp.pull_at('history',%s,1,42,%s,false,4096,4096,1,1,60000)
                """, q, i+1), i)
                if level == 2 and i >= 2:
                    self.assertEqual(self.one("SELECT amqp.acquire_stream(1,1,%s)", i), i)
            # Leave offset 0 outstanding. Offsets 2..7 were acquired by the controller.
            self.a.execute("DELETE FROM amqp.retired WHERE receiver=42 AND tag=2")
            abort = "SELECT amqp.abort_stream(1,1,42,%s,%s)"
            for _ in range(5):
                self.a.execute("BEGIN")
                for i in rand.sample(range(2, 8), 6):
                    self.assertEqual(self.one(abort, i+1, i), 1)
                self.assertEqual(self.one("SELECT stream_pos FROM amqp.subscriptions"), 2)
                self.assertEqual(self.one("SELECT checkpoint FROM amqp.durable_sources"), 2 if level == 2 else 0)
                self.assertEqual(self.one("SELECT pending FROM amqp.durable_sources"), [0] if level == 2 else [])
                self.a.execute("ROLLBACK")
                self.assertEqual(self.one("SELECT stream_pos FROM amqp.subscriptions"), 8)
                self.assertEqual(self.one("SELECT count(*) FROM amqp.retired"), 7)
            with self.assertRaises(psycopg.Error):
                self.one(abort, 3, 0)
            self.assertEqual(self.one("SELECT stream_pos FROM amqp.subscriptions"), 8)
            self.assertEqual(self.one("SELECT amqp.close_source(1,1,1,1)"), 0)
            self.a.execute("DELETE FROM amqp.retired WHERE receiver=42")

    def register_work(self, owner, token, link=b"reader"):
        return self.a.execute("""
            SELECT * FROM amqp.resume_source('orders',%s,%s,1,1,0,NULL,false,'default',0,
                'container',%s,0,decode('02','hex'),2,1,60000)
        """, (owner,token,link)).fetchone()

    def claim_work(self, owner, token, receiver, serial, acquired=False):
        self.a.execute("UPDATE amqp.subscriptions SET ready_until=clock_timestamp()+interval '1 minute'")
        return self.one("""
            SELECT amqp.record_work(%s,%s,receiver,%s,%s) FROM
              amqp.pull('orders',%s,%s,%s,false,4096,4096,1,%s,60000) WHERE left_count>=0
        """, owner,token,serial,acquired,owner,receiver,serial,token)

    def test_work_window_upgrade_and_model(self):
        self.a.execute("""
            DROP TRIGGER clear_work_claim ON amqp.outstanding;
            DROP TRIGGER disconnect_work ON amqp.subscriptions;
            DROP TRIGGER forget_work ON amqp.durable_sources;
            ALTER TABLE amqp.outstanding DROP COLUMN source_owner, DROP COLUMN source_token, DROP COLUMN provisional;
            UPDATE amqp.schema_version SET version=74
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        rand = Random(75)
        self.assertEqual(self.register_work(1,1), (0,0,b"",True,60000))
        counts = "SELECT ready,leased,live_bytes FROM amqp.dispatch"
        finish = "SELECT settled FROM amqp.finish_deliveries(%s,%s,%s,false,false,8)"
        for owner in range(1,6):
            receiver = 100+owner
            tags = {}
            for i in range(1,9):
                self.assertTrue(self.publish((owner-1)*8+i,[self.q]))
                tags[i] = self.claim_work(owner, owner, receiver, i)
            for i in rand.sample(list(tags), rand.randrange(1,8)):
                self.a.execute("BEGIN")
                self.assertEqual(self.one(finish,owner,receiver,i),1)
                self.a.execute("ROLLBACK")
                self.assertEqual(self.one(finish,owner,receiver,i),1)
                del tags[i]
            self.assertEqual(self.register_work(owner+1,owner+1)[0],405)
            self.assertEqual(self.one("SELECT amqp.unsubscribe(%s,%s,NULL,NULL,1)",owner,owner),0)
            self.assertEqual(self.a.execute(counts).fetchone(),(0,0,6*len(tags)))
            self.one("SELECT amqp.recover_leases(%s,NULL)",self.q)
            self.a.execute("BEGIN")
            self.assertEqual(self.register_work(owner+1,owner+1)[0],0)
            self.a.execute("ROLLBACK")
            self.assertEqual(self.a.execute(counts).fetchone(),(0,0,6*len(tags)))
            status, new_receiver, row, work, timeout = self.register_work(owner+1,owner+1)
            self.assertEqual((status,work,timeout),(0,True,60000))
            self.assertEqual(row,b"".join(struct.pack(">q",x) for x in tags.values()))
            self.assertEqual(self.one("SELECT settled FROM amqp.finish_deliveries(%s,%s,0,true,true,8)",owner,receiver),0)
            self.assertEqual(self.a.execute(counts).fetchone(),(0,len(tags),6*len(tags)))
            for i in range(1,len(tags)+1):
                self.assertEqual(self.one(finish,owner+1,new_receiver,i),1)
            self.assertEqual(self.a.execute(counts).fetchone(),(0,0,0))

    def test_work_window_capacity_and_forget(self):
        self.assertEqual(self.register_work(1,1)[0],0)
        self.assertTrue(self.publish(1,[self.q]))
        tag = self.claim_work(1,1,42,1)
        self.assertEqual(self.one("SELECT amqp.unsubscribe(1,1,NULL,NULL,1)"),0)
        self.assertTrue(self.publish(2,[self.q]))
        self.one("SELECT amqp.acquire(%s,2,60000)",self.q)
        self.assertEqual(self.register_work(3,3)[0],506)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.subscriptions"),0)
        self.assertEqual(self.one("SELECT delivery FROM amqp.outstanding"),tag)
        self.assertEqual(self.one("SELECT removed FROM amqp.clear_queue('orders',false,false,false)"),1)
        self.a.execute("DELETE FROM amqp.durable_sources")
        self.assertEqual(self.a.execute("SELECT ready,leased,live_bytes,ready_bytes FROM amqp.dispatch").fetchone(),(1,0,6,4))
        self.assertIsNone(self.one("SELECT source_owner FROM amqp.outstanding"))

    def test_work_window_mixed_crash(self):
        self.assertEqual(self.register_work(1,1)[0],0)
        self.assertTrue(self.publish(1,[self.q]))
        tag = self.claim_work(1,1,42,1)
        self.assertTrue(self.publish(2,[self.q]))
        self.claim_work(1,1,42,2,True)
        self.a.execute("UPDATE amqp.subscriptions SET expires='-infinity'")
        status, receiver, row, _, _ = self.register_work(2,2)
        self.assertEqual(status,0)
        self.assertGreater(receiver,0)
        self.assertEqual(row,struct.pack(">q",tag))
        self.assertEqual(self.a.execute("SELECT ready,leased,lease_owner FROM amqp.dispatch").fetchone(),(1,1,2))
        self.assertEqual(self.one("SELECT failures FROM amqp.outstanding WHERE delivery IS NULL"),1)

    def test_work_window_provisional_takeover(self):
        self.assertEqual(self.register_work(1,1)[0],0)
        for i in range(1,3):
            self.assertTrue(self.publish(i,[self.q]))
            self.claim_work(1,1,42,i,True)
        with self.assertRaises(psycopg.Error):
            self.one("SELECT amqp.commit_source(1,1,1)")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.outstanding WHERE provisional"),2)
        self.a.execute("UPDATE amqp.subscriptions SET expires='-infinity'")
        self.assertEqual(self.register_work(2,2), (0,0,b"",True,60000))
        self.assertEqual(self.a.execute("SELECT ready,leased FROM amqp.dispatch").fetchone(),(2,0))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.outstanding WHERE source_owner IS NOT NULL"),0)

    def test_stream_window_upgrade_and_model(self):
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,-1,-1,'')")
        self.assertEqual(self.one("""
            SELECT amqp.subscribe_durable('history',1,1,1,1,0,NULL,false,'first',0,
                                          'container','old',0,decode('01','hex'),2)
        """), 0)
        self.a.execute("""
            DROP TRIGGER record_stream_claim ON amqp.retired;
            DROP FUNCTION amqp.record_stream_claim, amqp.resume_stream;
            ALTER TABLE amqp.durable_sources DROP COLUMN pending;
            UPDATE amqp.schema_version SET version=70
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        self.assertEqual(self.one("SELECT pending FROM amqp.durable_sources"), [])
        self.assertEqual(self.one("SELECT amqp.close_source(1,1,1,1)"), 0)
        register = """SELECT * FROM amqp.resume_stream('history',1,%s,1,1,0,NULL,false,'first',0,
                       'container','new',0,decode('02','hex'),2,1,60000)"""
        self.assertEqual(self.a.execute(register, (2,)).fetchone(), (0, 0, b""))
        rand = Random(71)
        for group in range(4):
            tok = group+2
            pending = list(range(8*group, 8*group+8))
            for offset in pending:
                self.publish(offset+1, [q])
                self.assertEqual(self.one("""
                    SELECT position_id FROM amqp.pull_at('history',%s,1,42,%s,false,4096,4096,1,%s,60000)
                """, q, offset+1, tok), offset)
            for offset in rand.sample(pending, 4):
                self.a.execute("BEGIN")
                self.a.execute("DELETE FROM amqp.retired WHERE receiver=42 AND tag=%s", (offset+1,))
                self.a.execute("ROLLBACK")
                self.assertEqual(self.one("SELECT pending FROM amqp.durable_sources"), pending)
                self.a.execute("DELETE FROM amqp.retired WHERE receiver=42 AND tag=%s", (offset+1,))
                pending.remove(offset)
            self.assertEqual(self.one("SELECT amqp.unsubscribe(1,%s,NULL,NULL,1)", tok), 0)
            self.a.execute("DELETE FROM amqp.retired WHERE receiver=42")
            status, recv, row = self.a.execute(register, (tok+1,)).fetchone()
            self.assertEqual(status, 0)
            self.assertGreater(recv, 0)
            self.assertEqual(row, b"".join(struct.pack(">q", x) for x in pending))
            self.a.execute("DELETE FROM amqp.retired WHERE receiver=%s", (recv,))
            self.assertEqual(self.one("SELECT pending FROM amqp.durable_sources"), [])
            self.assertEqual(self.one("SELECT checkpoint FROM amqp.durable_sources"), 8*(group+1))

    def test_durable_source_checkpoint_model(self):
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,32,-1,'')")

        def register(token, link=b"reader", config=b"settings"):
            return self.one("""
                SELECT amqp.subscribe_durable('history',1,%s,1,1,0,NULL,false,'first',0,
                                              'container',%s,0,%s,1)
            """, token, link, config)

        def checkpoint():
            return self.one("SELECT checkpoint FROM amqp.durable_sources")

        self.assertEqual(register(1), 0)
        self.assertEqual(register(2, b"other"), 506)
        self.assertEqual(register(2, config=b"different"), 406)
        self.assertEqual(register(2), 405)
        rand = Random(67)
        for group in range(8):
            offsets = list(range(group * 8, group * 8 + 8))
            for offset in offsets:
                self.publish(offset + 1, [q])
                self.assertEqual(self.one("""
                    SELECT position_id FROM amqp.pull_at('history',%s,1,2,%s,false,4096,4096,1,1,60000)
                """, q, offset + 1), offset)
            rand.shuffle(offsets)
            while offsets:
                tag = offsets.pop() + 1
                before = checkpoint()
                for commit in (False, True):
                    self.a.execute("BEGIN")
                    self.a.execute("DELETE FROM amqp.retired WHERE receiver=2 AND tag=%s", (tag,))
                    after = min(offsets, default=group * 8 + 8)
                    self.assertEqual(checkpoint(), after)
                    self.a.execute("COMMIT" if commit else "ROLLBACK")
                    self.assertEqual(checkpoint(), after if commit else before)
        self.assertEqual(self.one("SELECT amqp.unsubscribe(1,1,NULL,NULL,1)"), 0)
        for seq in range(65, 81):
            self.publish(seq, [q])
        self.assertEqual(register(2), 0)
        self.assertEqual(checkpoint(), 72)
        self.assertEqual(self.one("SELECT amqp.close_source(1,1,1,1)"), 0)
        self.assertEqual(register(3, b"other"), 0)

    def test_stream_independent_readers_and_retention(self):
        q = self.one("SELECT qid FROM amqp.open_stream('history',10000,100,10,8,-1,'')")
        def read(connection, pos):
            return connection.execute("SELECT stream_offset,body FROM amqp.stream_record(%s,%s)",
                                      (q, pos)).fetchone()

        def position(mode, n=None):
            return self.one("SELECT amqp.stream_position(%s,%s,%s)", q, mode, n)

        self.assertEqual(position("next"), 0)
        self.assertEqual(position("last"), 0)
        self.assertIsNone(read(self.a, 0))
        self.a.execute("BEGIN")
        self.publish(1, [q], b"gone")
        self.assertEqual(read(self.a, 0), (0, b"gone"))
        self.a.execute("ROLLBACK")
        self.assertEqual(position("next"), 0)
        for seq in range(1, 5):
            body = bytes([seq]) * 4
            self.assertTrue(self.publish(seq, [q, self.q], body))
            self.assertFalse(self.publish(seq, [q], body))
            self.assertEqual(position("next"), seq)
            self.assertEqual(read(self.b, seq-1), (seq-1, body))
        self.assertEqual(position("first"), 2)
        self.assertEqual(position("last"), 3)
        self.assertEqual(position("offset", 1), 2)
        self.assertEqual(position("offset", 100), 4)
        self.assertEqual(position("timestamp", 0), 2)
        self.assertEqual(position("interval", 60000), 2)
        for connection in (self.a, self.b):
            self.assertEqual(read(connection, 0), (2, b"\x03" * 4))
            self.assertEqual(read(connection, 3), (3, b"\x04" * 4))
            self.assertIsNone(read(connection, 4))
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s", self.q), 4)
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s", q), 2)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.outstanding WHERE queue_id=%s", q), 0)
        self.assertEqual(self.one("SELECT code FROM amqp.clear_queue('history',false,false,false)"), 406)
        self.assertEqual(self.one("SELECT code FROM amqp.clear_queue('history',true,false,false)"), 0)
        with self.assertRaises(psycopg.Error):
            read(self.b, 0)
        self.assertEqual(self.one("SELECT ready_count FROM amqp.open_stream('history',10000,100,10,8,-1,'')"), 0)

    def test_stream_age_retention_and_vhost(self):
        q = self.one("SELECT qid FROM amqp.open_stream('events',10000,100,10,-1,50,'')")
        self.one("SELECT amqp.publish(%s,1,ARRAY[%s]::bigint[],'','','','first',0)", self.pub, q)
        self.assertEqual(self.one("SELECT body FROM amqp.stream_record(%s,0)", q), b"first")
        self.a.execute("SELECT pg_sleep(0.08)")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.stream_record(%s,0)", q), 0)
        self.assertEqual(self.one("SELECT amqp.stream_position(%s,'first')", q), 1)
        self.assertTrue(self.publish(2, [q], b"second"))
        self.assertEqual(self.one("SELECT stream_offset FROM amqp.stream_record(%s,0)", q), 1)
        self.one("SELECT set_config('amqp.vhost_id',amqp.create_vhost('other')::text,false)")
        with self.assertRaises(psycopg.Error):
            self.one("SELECT amqp.stream_position(%s,'next')", q)
        with self.assertRaises(psycopg.Error):
            self.one("SELECT body FROM amqp.stream_record(%s,1)", q)

    def test_modulus_upgrade(self):
        self.a.execute("""
            ALTER TABLE amqp.exchanges DROP CONSTRAINT exchanges_kind_check,
                ADD CONSTRAINT exchanges_kind_check CHECK (kind IN
                ('direct','fanout','topic','headers','x-local-random'));
            UPDATE amqp.schema_version SET version=50
        """)
        self.migrate()
        self.assertEqual(self.one("SELECT amqp.topology('declare','hash','x-modulus-hash','','',2,100,100)"), 0)
        bind = "SELECT amqp.topology('bind','hash','','orders','k',0,100,100)"
        self.assertEqual(self.one(bind), 0)
        self.migrate()
        self.assertEqual(self.one(bind), 0)
        self.assertEqual(self.one("""
            SELECT count(*) FROM amqp.bindings b JOIN amqp.exchanges e ON b.source=e.id
            WHERE e.kind='x-modulus-hash' AND b.target_queue=%s
        """, self.q), 1)

    def test_selector_migration_atomicity(self):
        self.a.execute("""
            ALTER TABLE amqp.dead_letters DROP COLUMN staged;
            UPDATE amqp.schema_version SET version=51;
            ALTER TABLE amqp.schema_version ADD CONSTRAINT stop_upgrade CHECK (version<53)
        """)
        self.assertIn(b"stop_upgrade", self.migrate(success=False))
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 51)
        self.assertFalse(self.one("""SELECT EXISTS (SELECT 1 FROM pg_attribute
            WHERE attrelid='amqp.dead_letters'::regclass AND attname='staged')"""))
        self.a.execute("ALTER TABLE amqp.schema_version DROP CONSTRAINT stop_upgrade")
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)

    def test_boolean_selector_upgrade(self):
        self.a.execute("""
            UPDATE amqp.schema_version SET version=53;
            CREATE OR REPLACE FUNCTION amqp.compile_selector(pattern bytea)
            RETURNS jsonb IMMUTABLE STRICT LANGUAGE plpgsql AS $f$
            BEGIN RAISE EXCEPTION 'old compiler'; END $f$;
        """)
        self.migrate()
        self.migrate()
        for negative in [False, True]:
            encoded = bytes.fromhex("ff4a4d53") + bytes([negative])
            for subject in [b"", b"orders", bytes(255)]:
                self.assertEqual(self.one("SELECT amqp.subject_matches(%s,amqp.compile_subject(%s),%s)",
                                          encoded, encoded, subject), negative)

    def test_property_selector_upgrade(self):
        old = b"\xffJMS\x00\x06orders"
        register = "SELECT amqp.subscribe_source('orders',1,%s,1,%s,false,0,false,%s,true)"
        self.assertEqual(self.one(register, 1, 1, old), 0)
        self.a.execute("""
            UPDATE amqp.schema_version SET version=54;
            DROP FUNCTION amqp.compile_predicates(bytea);
            DROP FUNCTION amqp.message_matches(bytea,jsonb,bytea,bytea)
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        self.assertEqual(self.one(register, 2, 2, b"\xffJMS\x02Z\x03foo"), 0)
        self.assertEqual(self.one("""
            SELECT count(*) FROM amqp.subscriptions
            WHERE amqp.message_matches(subject_filter,topic_program,'orders',decode('0000','hex'))
        """), 2)

    def test_selector_pattern_upgrade(self):
        register = "SELECT amqp.subscribe_source('orders',1,%s,1,%s,false,0,false,%s,true)"
        self.assertEqual(self.one(register, 1, 1, b"\xffJMS\x02Z\x03foo"), 0)
        self.a.execute("""
            UPDATE amqp.schema_version SET version=55;
            DROP FUNCTION amqp.compile_like(bytea), amqp.like_matches(jsonb,bytea),
                          amqp.utf8_width(bytea,integer)
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one(register, 2, 2, b"\xffJMS\x02W\x07JMSType\x02o\xff"), 0)
        self.assertEqual(self.one("""
            SELECT count(*) FROM amqp.subscriptions
            WHERE amqp.message_matches(subject_filter,topic_program,'orders',decode('0000','hex'))
        """), 2)

    def test_selector_patterns(self):
        sql = "SELECT amqp.like_matches(amqp.compile_like(%s),%s)"
        rng = Random(56)
        alphabet = ["a", "b", "%", "_", "\0", "é", "界", "🦀"]
        for _ in range(300):
            pattern = rng.choices(alphabet + [None, None, "", ""], k=rng.randrange(15))
            value = rng.choices(alphabet, k=rng.randrange(12))
            encoded = bytearray()
            # Reference DP tracks matching input prefixes after each token.
            matches = [True] + [False] * len(value)
            for token in pattern:
                if token is None:
                    encoded.append(255)
                    for i in range(len(value)):
                        matches[i+1] |= matches[i]
                else:
                    encoded.extend(token.encode() if token else b"\xfe")
                    matches = [False] + [matches[i] and token in ("", ch) for i, ch in enumerate(value)]
            self.assertEqual(self.one(sql, bytes(encoded), "".join(value).encode()), matches[-1],
                             (pattern, value))
        self.assertTrue(self.one(sql, b"\xff\xff\xfe\xff", "🦀".encode()))
        self.assertTrue(self.one(sql, b"a"*255, b"a"*255))
        self.assertFalse(self.one(sql, b"\xffa"*127+b"b", b"a"*8192))
        self.assertIsNone(self.one(sql, b"\xff", b"a"*8193))
        for bad in [b"\xc0\x80", b"\xe0\x80\x80", b"\xed\xa0\x80", b"\xc2", b"\x80",
                    b"\xf4\x90\x80\x80", b"\xf0\x80\x80\x80", b"\xe2aa"]:
            self.assertIsNone(self.one(sql, b"z", b"a"+bad))
            with self.assertRaises(psycopg.Error):
                self.one(sql, bad, b"")

    def test_creation_time_upgrade(self):
        self.a.execute("""
            UPDATE amqp.schema_version SET version=75;
            DROP FUNCTION amqp.selector_values(bytea,bytea,jsonb)
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        name = b"JMSTimestamp".hex()
        query = "SELECT amqp.selector_values(%s,'',jsonb_build_object(%s::text,true))->%s::text"

        def stamp(ms, seconds, tag=b"L"):
            key = b"x-amqp-creation-time"
            table = bytes([len(key)]) + key + tag + ms.to_bytes(8, "big", signed=True)
            data = (b"\x20\0" if seconds is None else b"\x20\x40") + len(table).to_bytes(4, "big") + table
            if seconds is not None:
                data += seconds.to_bytes(8, "big")
            return self.one(query, data, name, name)

        rng = Random(76)
        for ms in [-2**63, -1000, -1, 0, 1, 999, 1000, 2**63-1] + [
                rng.randrange(-2**63, 2**63) for _ in range(80)]:
            self.assertEqual(stamp(ms, None if ms < 0 else ms // 1000), ms)
        self.assertEqual(stamp(1001, None), 0)
        self.assertEqual(stamp(-1, 0), 0)
        self.assertEqual(stamp(1001, 2), 2000)
        self.assertEqual(stamp(1001, 1, b"l"), 1001)
        self.assertEqual(stamp(-1, None, b"l"), 0)
        self.assertEqual(stamp(1001, 2**64-1), {})

    def test_jms_header_selector(self):
        names = ["JMSPriority", "JMSDeliveryMode", "JMSTimestamp", "JMSMessageID",
                 "JMSCorrelationID", "JMSType"]
        keys = [name.encode().hex() for name in names]
        sql = "SELECT amqp.selector_values(%s,'orders',jsonb_object(%s::text[],array_fill('true'::text,ARRAY[6])))"

        def values(props):
            fields = self.one(sql, props, keys)
            return [fields.get(k) for k in keys]

        def short(s):
            return bytes([len(s)]) + s

        rng = Random(61)
        # Combinations exercise every position before and after the table.
        table = b"".join(short(name.encode()) + b"S\0\0\0\x04fake" for name in names)
        for mask in [0, 0xffff, 0x2000, 0x1cc0] + [rng.getrandbits(16) for _ in range(180)]:
            flags = mask & 0xffc0
            priority = rng.randrange(256)
            seconds = rng.randrange(9223372036854776)
            parts = [short(b"text/plain"), short(b"gzip"), len(table).to_bytes(4, "big") + table,
                     b"\x02", bytes([priority]), short(b"reply"), short(b"queue"), short(b"123"),
                     short(b"item"), seconds.to_bytes(8, "big")]
            props = flags.to_bytes(2, "big") + b"".join(
                data for i, data in enumerate(parts) if flags & (0x8000 >> i))
            self.assertEqual(values(props), [
                priority if flags & 0x0800 else 4,
                (b"PERSISTENT" if flags & 0x1000 else b"NON_PERSISTENT").hex(),
                seconds*1000 if flags & 0x40 else 0,
                b"item".hex() if flags & 0x80 else None,
                b"reply".hex() if flags & 0x0400 else None,
                b"orders".hex(),
            ])
        self.assertEqual(values(b"\0\x40"+bytes([255])*8)[2], {})
        for bad in [b"\x10\0\x03", b"\x80\0\x01", b"\0\x40"+bytes(7), b"\x04\0\x02x",
                    b"\x08\0", b"\0\x80", b"\x20\0\0\0\0\x01"]:
            with self.assertRaises(psycopg.Error):
                values(bad)

    def test_selector_ids(self):
        convert = "SELECT amqp.selector_id(%s)"
        for raw in [b"", b"id", b"AMQP_STRING:normal", b"AMQP_UUID:123", b"AMQP_ULONG:01",
                    b"AMQP_ULONG:18446744073709551616", b"AMQP_BINARY:F", b"AMQP_BINARY:XX",
                    b"AMQP_ULONG:\0", b"AMQP_BINARY:\xff", bytes(255)]:
            self.assertEqual(self.one(convert, raw), raw)
        for raw, expected in [
            (b"AMQP_STRING:AMQP_ULONG:42", b"AMQP_ULONG:42"),
            (b"AMQP_STRING:AMQP_STRING:", b"AMQP_STRING:"),
            (b"AMQP_BINARY:", b""),
            (b"AMQP_ULONG:0", b"0"),
            (b"AMQP_ULONG:18446744073709551615", b"18446744073709551615"),
        ]:
            self.assertEqual(self.one(convert, raw), expected)
        rng = Random(61)
        for size in range(122):
            raw = rng.randbytes(size)
            expected = "".join(chr(b) if 32 <= b < 127 and b != 92 else f"\\x{b:02x}" for b in raw)
            self.assertEqual(self.one(convert, b"AMQP_BINARY:" + raw.hex().upper().encode()), expected.encode())
            identifier = str(uuid.UUID(bytes=rng.randbytes(16)))
            self.assertEqual(self.one(convert, b"AMQP_UUID:" + identifier.upper().encode()), identifier.encode())

    def test_selector_header_upgrade_and_handoff(self):
        register = "SELECT amqp.subscribe_source('orders',1,%s,1,%s,false,%s,false,%s,true)"
        tag = b"\xffJMS\x02"
        self.assertEqual(self.one(register, 1, 1, 2, tag + b"S\x05color\x03red"), 0)
        self.a.execute("""
            UPDATE amqp.schema_version SET version=60;
            DROP FUNCTION amqp.selector_headers(bytea,integer,jsonb), amqp.selector_id(bytea)
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one(register, 2, 2, 1, tag + b"=\x0bJMSPriority" + (8).to_bytes(8, "big")), 0)
        for seq, color, winner in [(1, b"blue", 2), (2, b"red", 1)]:
            entry = b"\x05colorS" + len(color).to_bytes(4, "big") + color
            props = b"\x28\0" + len(entry).to_bytes(4, "big") + entry + b"\x08"
            self.one("SELECT amqp.publish(%s,%s,%s::bigint[],'','orders',%s,'item',0)",
                     self.pub, seq, [self.q], props)
            self.assertEqual(self.one("SELECT handoff_token FROM amqp.dispatch WHERE queue_id=%s",self.q), winner)
            self.assertEqual(self.one("SELECT body FROM amqp.pull('orders',1,0,1,true,1000,4096,1,%s)", winner), b"item")

    def test_float_selector_upgrade(self):
        tag = b"\xffJMS\x02"
        register = "SELECT amqp.subscribe_source('orders',1,%s,1,%s,false,0,false,%s,true)"
        self.assertEqual(self.one(register, 1, 1, tag + b">\x01n" + bytes(8)), 0)
        self.a.execute("""
            UPDATE amqp.schema_version SET version=59;
            DROP FUNCTION amqp.selector_float(bytea)
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        expr = tag + b"D\x01nX" + struct.pack(">d", 0.5) + b"q"
        self.assertEqual(self.one(register, 2, 2, expr), 0)
        self.assertEqual(self.one("""
            SELECT count(*) FROM amqp.subscriptions
            WHERE amqp.message_matches(subject_filter,topic_program,'orders',%s)
        """, b"\x20\0\0\0\0\x07\x01nf" + struct.pack(">f", .5)), 2)

    def test_selector_float_decode(self):
        self.a.execute("SET extra_float_digits=-10")
        rng = Random(60)
        for fmt, size, mask in [(">f", 4, 0x7f800000), (">d", 8, 0x7ff0000000000000)]:
            sign = 1 << (size*8 - 1)
            for raw in [0, 1, sign, sign+1, mask-1, mask, mask+1, sign+mask,
                        sign+mask-1] + [rng.getrandbits(size*8) for _ in range(256)]:
                data = raw.to_bytes(size, "big")
                result = self.one("SELECT float8send(amqp.selector_float(%s))", data)
                if raw & mask == mask:
                    self.assertIsNone(result)
                else:
                    self.assertEqual(result, struct.pack(">d", struct.unpack(fmt, data)[0]), hex(raw))
        for bad in [bytes(7), struct.pack(">d", float("inf")), struct.pack(">d", float("nan"))]:
            with self.assertRaises(psycopg.Error):
                self.one("SELECT amqp.compile_subject(%s)", b"\xffJMS\x02D\x01aX"+bad+b"q")

    def test_selector_float_arithmetic(self):
        self.a.execute("SET extra_float_digits=-10")

        def match(ops, entry=b""):
            pattern = b"\xffJMS\x02" + ops
            headers = b"\x20\0" + len(entry).to_bytes(4, "big") + entry
            return self.one("SELECT amqp.message_matches(%s,amqp.compile_subject(%s),'work',%s)",
                            pattern, pattern, headers)

        def literal(n):
            return b"X" + struct.pack(">d", n)

        def integer(n):
            return b"N" + n.to_bytes(8, "big", signed=True)

        def f32(n):
            return struct.unpack(">f", struct.pack(">f", n))[0]

        rng = Random(60)
        for _ in range(48):
            a, b = [f32(rng.uniform(-1e6, 1e6)) for _ in range(2)]
            entry = b"\x01af" + struct.pack(">f", a) + b"\x01bf" + struct.pack(">f", b)
            for op, result in [(b"+", a+b), (b"-", a-b), (b"*", a*b), (b"/", a/b)]:
                self.assertTrue(match(b"D\x01aD\x01b" + op + literal(f32(result)) + b"q", entry))
                self.assertTrue(match(b"D\x01a" + literal(b) + op + literal(result) + b"q", entry))
        entry = b"\x01af" + struct.pack(">f", 2**24)
        self.assertTrue(match(b"D\x01a" + integer(1) + b"+" + literal(2**24) + b"q", entry))
        self.assertTrue(match(b"D\x01a" + literal(1) + b"+" + literal(2**24+1) + b"q", entry))
        self.assertTrue(match(b"=\x01a" + integer(2**24+1)[1:], entry))
        self.assertTrue(match(b"B\x01a" + integer(2**24)[1:] + integer(2**24+1)[1:], entry))
        self.assertTrue(match(b"D\x01a~" + literal(-2**24) + b"q", entry))
        # One above the midpoint of two binary32 values rounds up. Passing
        # through binary64 first would lose the low bit and round down.
        halfway = 2**62 + 2**38
        rounded = 2**62 + 2**39
        entry = b"\x01af" + struct.pack(">f", rounded)
        self.assertTrue(match(b"=\x01a" + integer(halfway+1)[1:], entry))
        self.assertFalse(match(b"=\x01a" + integer(halfway)[1:], entry))
        self.assertTrue(match(integer(halfway+1) + b"D\x01a-" + literal(0) + b"q", entry))
        self.assertTrue(match(b"D\x01a" + integer(halfway+1) + b"q", entry))
        self.assertTrue(match(literal(5e-324) + literal(0) + b"g"))
        for expr in [literal(1e308) + literal(2) + b"*", literal(1) + literal(0) + b"/",
                     literal(5e-324) + literal(.25) + b"*", b"D\x01a"]:
            for val in [float("inf"), float("-inf"), float("nan")]:
                entry = b"\x01ad" + struct.pack(">d", val)
                self.assertFalse(match(expr + literal(0) + b"q!", entry))
                self.assertTrue(match(expr + literal(0) + b"q!T|", entry))
                self.assertTrue(match(b"P\x01a", entry))

    def test_arithmetic_selector_upgrade(self):
        register = "SELECT amqp.subscribe_source('orders',1,%s,1,%s,false,0,false,%s,true)"
        tag = b"\xffJMS\x02"
        self.assertEqual(self.one(register, 1, 1, tag + b"Z\x03foo"), 0)
        self.a.execute("""
            UPDATE amqp.schema_version SET version=58;
            DROP FUNCTION amqp.numeric_predicate(jsonb,jsonb)
        """)
        self.migrate()
        self.migrate()
        one = b"N" + (1).to_bytes(8, "big")
        self.assertEqual(self.one(register, 2, 2, tag + one*2 + b"+" + one + b"g"), 0)
        self.assertEqual(self.one("""
            SELECT count(*) FROM amqp.subscriptions
            WHERE amqp.message_matches(subject_filter,topic_program,'orders',decode('0000','hex'))
        """), 2)

    def test_arithmetic_selector(self):
        tag = b"\xffJMS\x02"
        sql = "SELECT amqp.message_matches(%s,amqp.compile_subject(%s),'work',%s)"

        def match(ops, entry=b""):
            headers = b"\x20\0" + len(entry).to_bytes(4, "big") + entry
            return self.one(sql, tag + ops, tag + ops, headers)

        def literal(n):
            return b"N" + n.to_bytes(8, "big", signed=True)

        def signed(n):
            return (n + 2**63) % 2**64 - 2**63

        rng = Random(59)
        low, high = -2**63, 2**63-1
        for a, b in [(low, -1), (high, 1), (low, low), (high, high), (-7, 3), (0, -5)] + [
                (rng.randint(low, high), rng.randint(low, high)) for _ in range(50)]:
            entry = b"\x01aL" + literal(a)[1:] + b"\x01bL" + literal(b)[1:]
            pair = b"D\x01aD\x01b"
            quotient = (abs(a) // abs(b)) * (-1 if (a < 0) != (b < 0) else 1)
            for op, result in [(b"+", a+b), (b"-", a-b), (b"*", a*b), (b"/", quotient)]:
                self.assertTrue(match(pair + op + literal(signed(result)) + b"q", entry))
            self.assertTrue(match(b"D\x01a~" + literal(signed(-a)) + b"q", entry))
            for op, result in [(b"l", a < b), (b"m", a <= b), (b"g", a > b), (b"M", a >= b)]:
                self.assertEqual(match(pair + op, entry), result)
            self.assertEqual(match(pair + literal(high) + b"R", entry), a >= b)
        # Narrow operands promote to int. A long header widens the expression.
        maximum = 2**31 - 1
        for tag_byte, size, result in [(b"I", 4, -2**31), (b"L", 8, 2**31), (b"i", 4, 2**31)]:
            entry = b"\x01a" + tag_byte + maximum.to_bytes(size, "big")
            self.assertTrue(match(b"D\x01a" + literal(1) + b"+" + literal(result) + b"q", entry))
        self.assertTrue(match(literal(-2**31) + literal(-1) + b"/" + literal(-2**31) + b"q"))
        self.assertTrue(match(literal(maximum) + literal(1) + b"+" + literal(-2**31) + b"q"))
        self.assertTrue(match(literal(maximum) + literal(2**31) + b"+" + literal(2**32-1) + b"q"))
        pair = b"D\x01aD\x01bq"
        for value in [b"t\x01", b"S\0\0\0\x01x", b"I\0\0\0\x01"]:
            self.assertTrue(match(pair, b"\x01a" + value + b"\x01b" + value))
        self.assertFalse(match(pair+b"!", b"\x01at\x01\x01bI\0\0\0\x01"))
        self.assertTrue(match(pair+b"!", b"\x01at\x01\x01bt\x00"))
        for expr in [literal(1) + literal(0) + b"/", b"D\x01a"]:
            for entry in [b"", b"\x01aV", b"\x01at\x01", b"\x01aS\0\0\0\x011"]:
                self.assertFalse(match(expr + literal(3) + b"q!", entry))
                self.assertTrue(match(expr + literal(3) + b"q!T|", entry))
        for bad in [b"A", b"D", b"D\0", b"D\x02x", b"N", b"~", b"+", b"q", b"R", literal(1),
                    literal(1) + b"+", literal(1) + b"T", literal(1)*2 + b"R", literal(1)*3 + b"q"]:
            with self.assertRaises(psycopg.Error):
                self.one("SELECT amqp.compile_subject(%s)", tag + bad)

    def test_property_selector_program(self):
        tag = b"\xffJMS\x02"
        sql = "SELECT amqp.message_matches(%s,amqp.compile_subject(%s),'work',%s)"

        def match(ops, entry):
            headers = b"\x20\0" + len(entry).to_bytes(4, "big") + entry
            return self.one(sql, tag + ops, tag + ops, headers)

        rng = Random(55)
        for t, size, signed in [(b"b", 1, True), (b"B", 1, False), (b"s", 2, True), (b"u", 2, False),
                                (b"I", 4, True), (b"i", 4, False), (b"L", 8, True), (b"l", 8, False)]:
            for data in [bytes(size), b"\xff"*size, b"\x80"+bytes(size-1), rng.randbytes(size)]:
                value = int.from_bytes(data, "big", signed=signed)
                entry = b"\x01n" + t + data
                for low, high in [(-2**63, 2**63-1), (0, 0), (1, -1), (-1, 0)]:
                    arg = b"B\x01n" + low.to_bytes(8, "big", signed=True) + high.to_bytes(8, "big", signed=True)
                    self.assertEqual(match(arg, entry), low <= value <= high)
                    self.assertEqual(match(arg+b"!", entry), not low <= value <= high)
                for threshold in [-2**63, 0, min(value, 2**63 - 1)]:
                    arg = b"\x01n" + threshold.to_bytes(8, "big", signed=True)
                    for op, result in [(b"=", value == threshold), (b"L", value <= threshold),
                                       (b">", value > threshold)]:
                        self.assertEqual(match(op + arg, entry), result)
        for entry in [b"", b"\x01nV"]:
            self.assertFalse(match(b"t\x01n!", entry))
            self.assertTrue(match(b"t\x01n!T|", entry))
            self.assertTrue(match(b"Z\x01n", entry))
        self.assertTrue(match(b"S\x01n\x03a\0b", b"\x01nS\0\0\0\x03a\0b"))
        self.assertFalse(match(b"f\x01n!", b"\x01nI\0\0\0\1"))
        for bad in [b"", b"!", b"TT", b"T&", b"?\x01n", b"S\x01n\x01", b"=\x01n\0",
                    b"W\x01n\x01", b"B\x01n"+bytes(15), b"t\0", b"I\x01n\0", b"I\x01n\x01\x04", b"T"*65]:
            with self.assertRaises(psycopg.Error):
                self.one("SELECT amqp.compile_subject(%s)", tag + bad)

    def test_merge_annotations(self):
        def table(entries):
            fields = b"".join(bytes([len(k)]) + k + v for k, v in entries)
            return len(fields).to_bytes(4, "big") + fields

        def merge(original, entries):
            return self.one("SELECT amqp.merge_annotations(%s,%s)", original, b"\x20\0"+table(entries))

        rng = Random(58)
        for _ in range(120):
            values = [b"V", b"t\1", b"I"+rng.randbytes(4), b"L"+rng.randbytes(8),
                      b"S\0\0\0\x06"+rng.randbytes(6), b"x\0\0\0\x03a\0b"]
            keys = [b"x-"+str(i).encode() for i in range(30)]
            old = [(k, rng.choice(values)) for k in rng.sample(keys, rng.randrange(30))]
            old += [(b"app", b"F\0\0\0\x03\x01aV")]
            updates = [(k, rng.choice(values)) for k in rng.sample(keys, rng.randrange(1, 30))]
            retained = [(k, v) for k, v in old if k not in dict(updates)]
            prefix = b"\xe0\x80\x03abc\x03def"
            suffix = b"\x02id"
            self.assertEqual(merge(prefix+table(old)+suffix, updates),
                             prefix+table(retained+updates)+suffix)
        entries = [(b"x-"+str(i).encode(), b"V") for i in range(256)]
        full = b"\x20\0"+table(entries)
        self.assertEqual(merge(b"\0\0", entries), full)
        self.assertEqual(merge(full, entries), full)
        for props, bad in [(full, [(b"x-other", b"V")]), (b"\0\0", entries[:1]*2),
                           (b"\0\0", [(b"x-big", b"S"+(4060).to_bytes(4,"big")+bytes(4060))]),
                           (b"\x20\0\0\0\0\1", entries), (b"\0\0", [(b"x-k", b"L")]),
                           (b"\0\0", [(b"x-a", b"x\xff\xff\xff\xff")])]:
            with self.assertRaises(psycopg.Error):
                merge(props, bad)

    def remove_modified_annotations(self):
        self.a.execute("""
            DROP TRIGGER forward_annotations ON amqp.outstanding;
            DROP FUNCTION amqp.forward_annotations,amqp.merge_annotations,amqp.finish_modified;
            ALTER TABLE amqp.outstanding DROP COLUMN modified_properties;
            ALTER TABLE amqp.dead_letters DROP COLUMN modified_properties;
        """)

    def test_modified_annotation_upgrade_rollback(self):
        self.publish(1, [self.q])
        pull = "SELECT receiver,properties FROM amqp.pull('orders',1,0,1,false,4096,4096,1)"
        recv, original = self.a.execute(pull).fetchone()
        self.remove_modified_annotations()
        self.a.execute("UPDATE amqp.schema_version SET version=57")
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        patch = b"\x20\0\0\0\0\x06\x03x-at\1"
        finish = "SELECT settled FROM amqp.finish_modified(1,%s,1,false,true,8,false,NULL,%s,%s)"
        with self.assertRaisesRegex(psycopg.Error, "modified message too large"):
            self.one(finish, recv, patch, 12)
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one(finish, recv, patch, 4096), 1)
            self.assertEqual(self.one("SELECT modified_properties FROM amqp.outstanding"), patch)
        self.assertIsNone(self.one("SELECT modified_properties FROM amqp.outstanding"))
        self.assertEqual(self.one(finish, recv, patch, 4096), 1)
        recv, first = self.a.execute(pull).fetchone()
        self.assertEqual(first, patch)
        update = b"\x20\0\0\0\0\x0b\x03x-at\0\x03x-bV"
        self.assertEqual(self.one(finish, recv, update, 4096), 1)
        self.assertEqual(self.one("SELECT properties FROM amqp.messages"), original)
        self.assertEqual(self.one("SELECT properties FROM amqp.pull('orders',1,0,1,true,4096,4096,1)"), update)
        self.assertEqual(self.one("SELECT live_bytes FROM amqp.dispatch"), 0)

    def test_link_exclusion_limit(self):
        self.assertEqual(self.one("SELECT amqp.subscribe('orders',1,1,1,1,false,0)"), 0)
        self.a.execute("UPDATE amqp.subscriptions SET ready_until=clock_timestamp()+interval '60 seconds'")
        for i in range(1, 259):
            self.assertTrue(self.publish(i, [self.q], b"x"))
        pull = "SELECT receiver FROM amqp.pull('orders',1,0,1,false,1000,4096,1,1)"
        finish = "SELECT settled FROM amqp.finish_scoped(1,%s,1,false,true,8,false,1)"
        pending = self.one(pull)
        for _ in range(256):
            self.assertEqual(self.one(finish, self.one(pull)), 1)
        self.assertEqual(self.one("SELECT code FROM amqp.pull('orders',1,0,1,false,1000,4096,1,1)"), 507)
        with self.assertRaisesRegex(psycopg.Error, "link exclusion limit"):
            self.one(finish, pending)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.link_exclusions"), 256)
        self.assertEqual(self.one("SELECT leased FROM amqp.dispatch WHERE queue_id=%s", self.q), 1)
        self.assertEqual(self.one("SELECT body FROM amqp.pull('orders',1,0,1,true,1000,4096,1)"), b"x")
        self.assertEqual(self.one(finish, pending), 1)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.link_exclusions"), 256)

    def test_link_exclusions(self):
        register = "SELECT amqp.subscribe_source('orders',1,%s,1,%s,false,%s,false,%s,false)"
        self.assertEqual(self.one(register, 0, 1, 10, b"orders"), 0)
        self.assertEqual(self.one(register, 2, 2, 0, None), 0)
        self.publish(1, [self.q], b"first")
        self.publish(2, [self.q], b"second")
        pull = "SELECT receiver,body FROM amqp.pull('orders',1,0,1,false,1000,4096,1,%s)"
        finish = "SELECT settled FROM amqp.finish_scoped(1,%s,1,false,true,8,false,%s)"
        count = "SELECT count(*) FROM amqp.link_exclusions"
        recv, body = self.a.execute(pull, (0,)).fetchone()
        self.assertEqual(body, b"first")
        self.a.execute("""
            DROP TABLE amqp.link_exclusions;
            DROP FUNCTION amqp.finish_scoped;
            UPDATE amqp.schema_version SET version=56
        """)
        self.migrate()
        self.migrate()
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one(finish, recv, 0), 1)
            self.assertEqual(self.one(count), 1)
        self.assertEqual(self.one(count), 0)
        self.assertEqual(self.one(finish, recv, 0), 1)
        self.assertIsNone(self.a.execute(pull, (2,)).fetchone()[1])
        recv, body = self.a.execute(pull, (0,)).fetchone()
        self.assertEqual(body, b"second")
        self.assertEqual(self.one(finish, recv, 0), 1)
        recv, body = self.a.execute(pull, (2,)).fetchone()
        self.assertEqual(body, b"first")
        self.assertEqual(self.one(finish, recv, 2), 1)
        self.assertEqual(self.one(count), 3)
        self.a.execute("DELETE FROM amqp.subscriptions WHERE token=0")
        self.assertEqual(self.one(count), 1)
        self.assertEqual(self.one(register, 3, 1, 10, None), 0)
        self.assertEqual(self.one("SELECT body FROM amqp.pull('orders',1,0,1,true,1000,4096,1,3)"), b"first")
        self.assertEqual(self.one(count), 0)

    def test_property_selector_handoff(self):
        for token, color in [(1, b"red"), (2, b"blue")]:
            program = b"\xffJMS\x02S\x05color" + bytes([len(color)]) + color
            self.assertEqual(self.one("""SELECT amqp.subscribe_source('orders',1,%s,1,%s,
                false,%s,false,%s,true)""", token, token, 3-token, program), 0)
        props = b"\x20\0\0\0\0\x0f\x05colorS\0\0\0\x04blue"
        self.one("SELECT amqp.publish(%s,1,%s::bigint[],'','orders',%s,'item',0)",
                 self.pub, [self.q], props)
        self.assertEqual(self.one("SELECT handoff_token FROM amqp.dispatch WHERE queue_id=%s",self.q), 2)
        pull = "SELECT body FROM amqp.pull('orders',1,0,1,true,1000,4096,1,%s)"
        self.assertIsNone(self.one(pull, 1))
        self.assertEqual(self.one(pull, 2), b"item")

    def test_selector_program(self):
        rng = Random(53)
        for _ in range(60):
            values = [rng.randbytes(rng.randrange(9)) for _ in range(rng.randrange(1, 16))]
            negative = rng.choice([False, True])
            program = b"\xffJMS" + bytes([negative]) + b"".join(bytes([len(v)]) + v for v in values)
            for key in [rng.choice(values), rng.randbytes(5), b""]:
                self.assertEqual(self.one("SELECT amqp.subject_matches(NULL,amqp.compile_subject(%s),%s)",
                                          program, key), (key in values) != negative)
        for invalid in [b"", b"\x02\0", b"\x01\x05short!", b"\0\x02a", bytes(87)]:
            with self.assertRaises(psycopg.Error):
                self.one("SELECT amqp.compile_subject(%s)", b"\xffJMS" + invalid)

    def test_topic_filter_upgrade(self):
        # Reconstruct a schema-40 subscription whose literal key looks like a pattern.
        self.a.execute("""
            ALTER TABLE amqp.subscriptions DROP COLUMN topic_program, DROP COLUMN subject_topic;
            DROP FUNCTION amqp.compile_subject(bytea);
            UPDATE amqp.schema_version SET version=40
        """)
        self.assertEqual(self.one("""
            SELECT amqp.subscribe_filtered('orders',1,1,1,1,false,0,false,'a.#')
        """), 0)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        self.assertEqual(self.a.execute("""
            SELECT amqp.subject_matches(subject_filter,topic_program,'a.#'),
                   amqp.subject_matches(subject_filter,topic_program,'a.b')
            FROM amqp.subscriptions WHERE token=1
        """).fetchone(), (True, False))
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one("""
                SELECT amqp.subscribe_source('orders',1,2,1,2,false,0,false,'a.#',true)
            """), 0)
            self.assertTrue(self.one("""
                SELECT amqp.subject_matches(subject_filter,topic_program,'a.b')
                FROM amqp.subscriptions WHERE token=2
            """))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.subscriptions"), 1)
        with self.assertRaisesRegex(psycopg.Error, "topic filter too long"):
            self.one("SELECT amqp.compile_subject(%s)", b"."*256)

    def test_filter_window_and_rollback(self):
        q = self.queue("filtered", size=100000)
        epoch = self.one("SELECT amqp.acquire(%s,1,60000)", q)
        publish = "SELECT amqp.publish(%s,%s,%s::bigint[],'',%s,%s,%s)"
        for i in range(1, 258):
            key = b"end" if i == 257 else b"hit" if i == 256 else b"skip"
            self.assertTrue(self.one(publish, self.pub, i, [q], key, b"\0\0", str(i).encode()))
        select = """SELECT remaining,redelivered,body FROM amqp.claim_selected(%s,1,%s,true,%s)"""
        snapshot = "SELECT ready,ready_bytes,live_bytes,cursor_seq FROM amqp.dispatch WHERE queue_id=%s"
        before = self.a.execute(snapshot, (q,)).fetchone()
        self.assertEqual(self.a.execute(select, (q, epoch, b"end")).fetchone(), (-1, None, None))
        self.assertEqual(self.a.execute(snapshot, (q,)).fetchone(), before)
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.a.execute(select, (q, epoch, b"hit")).fetchone(), (256, False, b"256"))
            self.assertEqual(self.one("SELECT count(*) FROM amqp.outstanding WHERE unseen"), 255)
        self.assertEqual(self.a.execute(snapshot, (q,)).fetchone(), before)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.outstanding WHERE unseen"), 0)
        for key, body in [(b"hit", b"256"), (b"end", b"257")]:
            self.assertEqual(self.a.execute(select, (q, epoch, key)).fetchone()[1:], (False, body))
        for i in range(1, 256):
            row = self.claim(queue=q, auto=True, epoch=epoch)
            self.assertEqual(row[1:], (False, 255-i, str(i).encode()))
        self.assertEqual(self.a.execute(snapshot, (q,)).fetchone()[:3], (0, 0, 0))

    def test_zero_ttl_ranked_fanout(self):
        for i, quorum in enumerate((True, False), 1):
            name = "queue" + str(i)
            q = self.one("""SELECT qid FROM amqp.open_queue(%s,true,false,4096,8,1,1,
                false,false,8,p_priority=>%s,p_quorum=>%s,p_delivery_limit=>-1)""",
                         name, 0 if quorum else 7, quorum)
            self.one("SELECT amqp.subscribe_source(%s,1,%s,1,1,false,10,false,'orders',false)", name, i)
            self.one("SELECT amqp.publish(%s,%s,%s::bigint[],'','orders',%s,'first',0)",
                     self.pub, 2*i-1, [q, self.q], b"\0\0")
            self.assertEqual(self.one("SELECT amqp.expire_ready(%s)", self.q), 1)
            self.publish_ranked(q, 2*i, b"orders", 7)
            pull = "SELECT body FROM amqp.pull(%s,1,0,1,true,1000,4096,1,%s)"
            self.assertEqual(self.one(pull, name, i), b"first")
            self.assertEqual(self.one(pull, name, i), str(2*i).encode())
            self.assertEqual(self.one("SELECT live_bytes FROM amqp.dispatch WHERE queue_id=%s", q), 0)

    def test_zero_ttl_single_active_credit_loss(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('serial',true,false,4096,2,1,1,
            false,false,8,p_single=>true,p_ttl=>0,p_dlx=>'',p_dead_key=>'orders')""")
        for i in (1, 2):
            self.one("SELECT amqp.subscribe('serial',1,%s,1,1,false,%s)", i, i)
        for i in (1, 2):
            self.publish(i, [q])
            token = self.one("SELECT handoff_token FROM amqp.dispatch WHERE queue_id=%s", q)
            self.assertEqual(token, 1 if i == 1 else None)
            self.one("SELECT amqp.subscription_queue(1,1,false)")
            self.assertEqual(self.one("SELECT amqp.expire_ready(%s)", q), 1)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.dead_letters WHERE reason='expired'"), 2)

    def test_zero_ttl_upgrade(self):
        self.publish(1, [self.q])
        self.a.execute("""
            ALTER TABLE amqp.dispatch DROP COLUMN handoff_owner, DROP COLUMN handoff_token,
                DROP COLUMN handoff_seq, DROP COLUMN handoff_until;
            UPDATE amqp.schema_version SET version=46
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        self.one("SELECT amqp.subscribe('orders',1,1,1,1)")
        self.one("SELECT amqp.publish(%s,2,ARRAY[%s]::bigint[],'','orders',%s,'late',0)",
                 self.pub, self.q, b"\0\0")
        pull = "SELECT body FROM amqp.pull('orders',1,0,1,true,1000,4096,1,1)"
        self.assertEqual(self.one(pull), b"item")
        self.assertIsNone(self.one(pull))

    def test_zero_ttl_handoff_and_requeue(self):
        publish = "SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],'','orders',%s,'item',0)"
        pull = "SELECT body,ttl_left FROM amqp.pull('orders',%s,0,1,%s,1000,4096,1,%s)"
        for owner in (1, 2):
            self.one("SELECT amqp.subscribe('orders',%s,1,1,1,false,%s)", owner, owner)
        self.one(publish, self.pub, 1, self.q, b"\0\0")
        self.assertEqual(self.one("SELECT handoff_owner FROM amqp.dispatch"), 2)
        self.assertEqual(self.one("SELECT amqp.expire_ready(%s)", self.q), 0)
        self.assertIsNone(self.one(pull, 1, True, 1))
        self.assertIsNone(self.one(pull, 2, True, None))
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one(pull, 2, True, 1), b"item")
        self.assertEqual(self.a.execute(pull, (2, False, 1)).fetchone(), (b"item", 0))
        self.assertIsNone(self.one("SELECT handoff_token FROM amqp.dispatch"))
        delivery, epoch = self.a.execute("SELECT delivery,epoch FROM amqp.outstanding").fetchone()
        self.assertTrue(self.settle(delivery, requeue=True, epoch=epoch, owner=2))
        self.assertEqual(self.one("SELECT amqp.expire_ready(%s)", self.q), 1)
        self.assertEqual(self.one("SELECT live_bytes FROM amqp.dispatch"), 0)

    def test_zero_ttl_eligibility(self):
        publish = "SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],'','orders',%s,'item',0,%s)"
        self.one("SELECT amqp.subscribe_source('orders',1,1,1,1,false,10,false,'other',false)")
        self.one("SELECT amqp.subscribe('orders',2,1,1,1)")
        self.one("SELECT amqp.subscription_queue(2,1,false)")
        self.one(publish, self.pub, 1, self.q, b"\0\0", -1)
        self.assertIsNone(self.one("SELECT handoff_token FROM amqp.dispatch"))
        self.one("SELECT amqp.subscription_queue(2,1,true)")
        self.one(publish, self.pub, 2, self.q, b"\0\0", 0)
        self.assertIsNone(self.one("SELECT handoff_token FROM amqp.dispatch"))
        self.one(publish, self.pub, 3, self.q, b"\0\0", -1)
        self.assertEqual(self.one("SELECT handoff_owner FROM amqp.dispatch"), 2)
        self.one("SELECT amqp.unsubscribe(2,1,NULL,NULL,1)")
        self.one("SELECT amqp.subscribe('orders',2,2,1,1)")
        self.assertIsNone(self.one("SELECT body FROM amqp.pull('orders',2,0,1,true,1000,4096,1,2)"))
        self.a.execute("UPDATE amqp.dispatch SET handoff_until='-infinity',head_expires='-infinity'")
        self.assertEqual(self.one("SELECT amqp.sweep_expired()"), 1)
        self.assertIsNone(self.one("SELECT handoff_seq FROM amqp.dispatch"))

    def test_filtered_expiry_and_returns(self):
        q = self.q
        epoch = self.one("SELECT amqp.acquire(%s,1,60000)", q)
        for i, (key, ttl) in enumerate([(b"plain", -1), (b"hit", 0), (b"hit", 90000)], 1):
            self.assertTrue(self.one("SELECT amqp.publish(%s,%s,%s::bigint[],'',%s,%s,%s,%s)",
                                     self.pub, i, [q], key, b"\0\0", str(i).encode(), ttl))
        select = """SELECT delivery_id,prior,redelivered,body,ttl_left
                    FROM amqp.claim_selected(%s,1,%s,false,'hit')"""
        row = self.a.execute(select, (q, epoch)).fetchone()
        self.assertEqual(row[1:4], (0, False, b"3"))
        self.assertTrue(0 < row[4] <= 90000)
        self.assertTrue(self.settle(row[0], requeue=True, epoch=epoch))
        row = self.a.execute(select, (q, epoch)).fetchone()
        self.assertEqual(row[1:4], (1, True, b"3"))
        self.assertTrue(self.settle(row[0], epoch=epoch))
        self.assertEqual(self.claim(queue=q, auto=True, epoch=epoch)[1:], (False, 1, b"1"))
        self.assertIsNone(self.claim(queue=q, auto=True, epoch=epoch))
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s", q), 0)

    def test_tx_publish_rollback_all_targets(self):
        other = self.queue("full")
        self.a.execute("UPDATE amqp.dispatch SET max_length=0, reject_publish=true WHERE queue_id=%s",
                       (other,))
        publish = """SELECT amqp.tx_publish(%s::bigint[],'{}','','orders',%s,%s,-1,0,'{}')"""
        with self.assertRaises(psycopg.errors.RaiseException):
            with self.a.transaction():
                self.one(publish, [self.q], b"\x00\x00", b"first")
                self.assertEqual(self.b.execute("SELECT count(*) FROM amqp.messages").fetchone(), (0,))
                self.one(publish, [self.q, other], b"\x00\x00", b"rejected")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.messages"), 0)
        self.assertEqual(self.one("SELECT sum(ready) FROM amqp.dispatch"), 0)
        self.assertEqual(self.one(publish, [self.q], b"\x00\x00", b"accepted"), 0)
        self.assertEqual(self.one("SELECT body FROM amqp.messages"), b"accepted")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.publishers"), 1)

    def test_upgrade_v28_reply_address(self):
        self.a.execute("DROP TRIGGER count_queues ON amqp.queues")
        self.a.execute("ALTER TABLE amqp.vhosts DROP COLUMN queue_count, DROP COLUMN max_queues")
        self.a.execute("ALTER TABLE amqp.reply_slots DROP COLUMN vhost")
        self.a.execute("UPDATE amqp.schema_version SET version=28")
        address = self.one("""INSERT INTO amqp.reply_slots(owner_id,token,client,channel)
                           VALUES(1,2,3,4) RETURNING address""")
        self.migrate()
        self.assertEqual(self.one("SELECT vhost FROM amqp.reply_slots WHERE address=%s", address),
                         self.host)
        self.assertEqual(self.one("SELECT amqp.active_vhost()"), self.host)
        self.assertEqual(self.one("SELECT queue_count FROM amqp.vhosts WHERE id=%s", self.host), 1)

    def test_vhost_foreign_publisher_and_targets(self):
        blue = self.one("SELECT amqp.create_vhost('blue')")
        other = self.queue("orders", host=blue)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.exchanges WHERE vhost=%s", blue), 6)
        with self.assertRaises(psycopg.errors.RaiseException):
            self.publish(1, [self.q, other])
        self.assertEqual(self.one("SELECT sum(ready) FROM amqp.dispatch"), 0)
        self.one("SELECT set_config('amqp.vhost_id',%s,false)", str(blue))
        with self.assertRaises(psycopg.errors.NoDataFound):
            self.publish(1, [other])
        self.assertEqual(self.one("SELECT last_seq FROM amqp.publishers WHERE id=%s", self.pub), 0)
        self.assertEqual(self.b.execute("SELECT amqp.active_vhost()").fetchone(), (self.host,))
        self.assertEqual(self.one("SELECT amqp.active_vhost()"), blue)

    def test_vhost_queue_count_serializes_and_rolls_back(self):
        declare = "SELECT qid FROM amqp.open_queue(%s,false,false,1024,8,1,1,false,false,8)"
        count = "SELECT queue_count FROM amqp.vhosts WHERE id=%s"
        self.a.execute("UPDATE amqp.vhosts SET max_queues=2 WHERE id=%s", (self.host,))
        with self.a.transaction(force_rollback=True):
            self.one(declare, "rolled-back")
            self.assertEqual(self.one(count, self.host), 2)
        self.assertEqual(self.one(count, self.host), 1)
        with self.a.transaction():
            self.one(declare, "winner")
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute(declare, ("other",))
        with self.assertRaises(psycopg.Error) as full:
            self.b.execute(declare, ("other",))
        self.assertEqual(full.exception.sqlstate, "AQ506")
        self.assertEqual(self.one(count, self.host), 2)
        with self.a.transaction(force_rollback=True):
            self.one("SELECT code FROM amqp.clear_queue('winner',true,false,false)")
            self.assertEqual(self.one(count, self.host), 1)
        self.assertEqual(self.one(count, self.host), 2)

    def test_direct_reply_atomic_handoff(self):
        address = self.one("""INSERT INTO amqp.reply_slots(owner_id,token,client,channel)
                           VALUES(1,2,3,4) RETURNING address""")
        offer = "SELECT amqp.offer_replies(%s::text[],%s,%s,-1,-1)"
        take = "SELECT code,destination,payload FROM amqp.take_reply(1,2,4096,4096)"
        args = ([address, address], b"\x00\x00", b"first")
        with self.a.transaction(force_rollback=True):
            self.assertTrue(self.one(offer, *args))
            self.assertEqual(self.b.execute(take).fetchone(), (0, None, None))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.reply_log"), 0)
        self.assertTrue(self.one(offer, *args))
        self.assertTrue(self.one(offer, [address], args[1], b"busy"))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.reply_log"), 1)
        self.assertEqual(self.one("SELECT relpersistence FROM pg_class WHERE oid='amqp.replies_1'::regclass"), "u")
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.a.execute(take).fetchone(), (0, address.encode(), b"first"))
        self.assertEqual(self.a.execute(take).fetchone(), (0, address.encode(), b"first"))
        self.assertEqual(self.a.execute(take).fetchone(), (0, None, None))
        self.assertTrue(self.one(offer, *args))
        self.one("SELECT setval('amqp.message_seq',65537)")
        self.assertTrue(self.one("SELECT amqp.reclaim_segment(1)"))
        self.assertIsNone(self.one("SELECT to_regclass('amqp.replies_1')"))
        self.assertEqual(self.a.execute(take).fetchone(), (0, None, None))
        self.assertTrue(self.one(offer, *args))
        self.assertEqual(self.a.execute(take).fetchone(), (0, address.encode(), b"first"))

    def test_direct_reply_expiry_and_reuse(self):
        register = """INSERT INTO amqp.reply_slots(owner_id,token,client,channel)
                      VALUES(1,2,3,4) RETURNING address"""
        address = self.one(register)
        offer = "SELECT amqp.offer_replies(%s::text[],%s,'response',%s,%s)"
        for ttl, absolute in [(0, -1), (-1, 1)]:
            self.assertTrue(self.one(offer, [address], b"\x00\x00", ttl, absolute))
        self.assertIsNone(self.one("SELECT pending FROM amqp.reply_slots"))
        self.assertTrue(self.one(offer, [address], b"\x00\x00", -1, -1))
        self.a.execute("UPDATE amqp.reply_slots SET until_time='-infinity'")
        self.assertIsNone(self.one("SELECT payload FROM amqp.take_reply(1,2,4096,4096)"))
        self.a.execute("UPDATE amqp.reply_slots SET expires='-infinity'")
        self.assertEqual(self.one("SELECT code FROM amqp.take_reply(1,2,4096,4096)"), 404)
        self.one("SELECT amqp.unsubscribe(NULL,NULL,NULL,NULL,1)")
        self.assertNotEqual(self.one(register), address)
        self.assertTrue(self.one(offer, [address], b"\x00\x00", -1, -1))
        self.assertIsNone(self.one("SELECT pending FROM amqp.reply_slots"))
        self.one("SELECT amqp.unsubscribe(1,NULL,3,4,10)")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.reply_slots"), 0)

    def test_timeout_deadline_order_and_retirement(self):
        slow = self.one("""SELECT qid FROM amqp.open_queue('slow',true,false,4096,8,1,1,
                        false,false,8,p_timeout=>120000)""")
        fast = self.one("""SELECT qid FROM amqp.open_queue('fast',true,false,4096,8,1,1,
                        false,false,8,p_timeout=>100)""")
        self.publish(1, [slow, fast, self.q])
        pull = "SELECT receiver,timeout_ms FROM amqp.pull(%s,1,%s,%s,false,4096,4096,%s,NULL,5000)"
        receiver, ms = self.a.execute(pull, ("slow", 0, 1, 100)).fetchone()
        self.assertEqual(ms, 120000)
        self.assertEqual(self.a.execute(pull, ("fast", receiver, 2, 200)).fetchone(), (receiver, 100))
        self.assertEqual(self.a.execute(pull, ("orders", receiver, 3, 300)).fetchone(), (receiver, 5000))
        finish = "SELECT * FROM amqp.finish_deliveries(1,%s,%s,false,false,8)"
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.a.execute(finish, (receiver, 3)).fetchone(), (1, 100000200, 2))
        self.assertEqual(self.one("SELECT code FROM amqp.clear_queue('fast',true,false,false)"), 0)
        self.assertEqual(self.a.execute(finish, (receiver, 3)).fetchone(), (1, 100000200, 2))
        self.assertEqual(self.a.execute(finish, (receiver, 2)).fetchone(), (1, 120000000100, 1))
        self.assertEqual(self.a.execute(finish, (receiver, 1)).fetchone(), (1, None, None))

    def test_timeout_renew_dispatch(self):
        self.publish(1, [self.q])
        self.one("SELECT receiver FROM amqp.pull('orders',1,0,1,false,4096,4096,1,NULL,120000)")
        self.a.execute("UPDATE amqp.dispatch SET lease_until=clock_timestamp()+interval '10 seconds'")
        self.assertEqual(self.one("SELECT amqp.renew_dispatch(2)"), 0)
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one("SELECT amqp.renew_dispatch(1)"), 1)
        self.assertEqual(self.one("SELECT amqp.renew_dispatch(1)"), 1)
        self.assertEqual(self.one("SELECT amqp.renew_dispatch(1)"), 0)
        self.assertIsNone(self.one("SELECT amqp.acquire(%s,2,60000)", self.q))
        self.a.execute("UPDATE amqp.dispatch SET lease_until='-infinity'")
        self.assertEqual(self.one("SELECT amqp.renew_dispatch(1)"), 0)
        self.assertEqual(self.one("SELECT body FROM amqp.pull('orders',2,0,1,true,4096,4096,2)"), b"item")

    def test_dlx_reservation_upgrade(self):
        self.a.execute("""
            ALTER TABLE amqp.dead_letters DROP COLUMN staged;
            DROP FUNCTION amqp.finish_and_reserve;
            UPDATE amqp.schema_version SET version=51
        """)
        q = self.one("""SELECT qid FROM amqp.open_queue('src',true,false,4096,8,1,1,
                     false,false,8,p_dlx=>'',p_dead_key=>'orders',p_length=>0)""")
        self.publish(1, [q])
        item = self.one("SELECT seq FROM amqp.dead_letters")
        self.migrate()
        self.migrate()
        self.assertIsNone(self.one("SELECT staged::text FROM amqp.dead_letters"))
        self.publish(2, [q])
        self.assertEqual(self.one("SELECT count(staged) FROM amqp.dead_letters"), 1)
        self.assertEqual(self.one("SELECT seq FROM amqp.claim_letter(0)"), item)

    def test_dlx_claim_seeks_past_full_partition(self):
        self.a.execute("""INSERT INTO amqp.messages
            (seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body)
            SELECT i,%s,%s,i,'','', 'head','body' FROM generate_series(1,65536) i""",
            (self.q, self.pub))
        self.one("SELECT setval('amqp.message_seq',65536)")
        src = self.one("""SELECT qid FROM amqp.open_queue('src',true,false,4096,8,1,1,
                       false,false,8,p_dlx=>'',p_dead_key=>'orders',p_length=>0)""")
        self.publish(1, [src])
        item = self.one("SELECT seq FROM amqp.dead_letters")
        self.assertGreater(item, 65536)
        self.assertEqual(self.one("SELECT prorows FROM pg_proc WHERE oid='amqp.claim_letter(bigint)'::regprocedure"), 1)
        self.a.execute("ANALYZE amqp.messages")
        fetch = (Path(__file__).resolve().parents[1] / "crates/runtime/src/fetch_letter.sql").read_text()
        fetch = fetch.replace("$1::bigint", "%s::bigint")
        self.assertEqual(self.one(fetch, item), item)
        self.a.execute("UPDATE amqp.dead_letters SET due=statement_timestamp()")
        plan = self.one("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + fetch, 0)[0]["Plan"]
        self.assertLessEqual(plan["Shared Hit Blocks"] + plan["Shared Read Blocks"], 256)
        self.assertEqual(self.one(fetch, 0), 0)

    def test_dlx_pending_age_upgrade(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('src',true,false,4096,8,1,1,
                     false,false,8,p_dlx=>'',p_dead_key=>'missing',p_length=>0)""")
        self.publish(1, [q])
        before = self.a.execute("SELECT seq,died,due FROM amqp.dead_letters").fetchone()
        self.a.execute("""
            DROP INDEX amqp.dead_origin_age;
            CREATE INDEX dead_origin ON amqp.dead_letters(queue_id);
            UPDATE amqp.schema_version SET version=63
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(before, self.a.execute("SELECT seq,died,due FROM amqp.dead_letters").fetchone())
        self.assertEqual(self.one("SELECT pending FROM amqp.dead_sources WHERE queue_id=%s", q), 1)
        self.assertIn("(queue_id, died)", self.one("SELECT pg_get_indexdef('amqp.dead_origin_age'::regclass)"))

    def test_dlx_batch_reservation(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('src',true,false,4096,8,1,1,
                     false,false,8,p_dlx=>'',p_dead_key=>'orders')""")
        receiver = 0
        for tag in range(1, 5):
            self.publish(tag, [q])
            receiver = self.one("SELECT receiver FROM amqp.pull('src',1,%s,%s,false,4096,4096,100,NULL,5000)",
                                receiver, tag)
        seq = [r[0] for r in self.a.execute("SELECT seq FROM amqp.outstanding ORDER BY seq")]
        self.assertEqual(self.one("SELECT settled FROM amqp.finish_deliveries(1,%s,1,false,false,8,true)", receiver), 1)
        reserve = "SELECT settled,items FROM amqp.finish_and_reserve(1,%s,0,true,false,8,true,2)"
        expected = (3, b"".join(n.to_bytes(8, "big") for n in seq[1:3]))
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.a.execute(reserve, (receiver,)).fetchone(), expected)
            self.assertEqual(self.b.execute("SELECT count(*) FROM amqp.dead_letters").fetchone(), (1,))
        self.assertEqual(self.a.execute(reserve, (receiver,)).fetchone(), expected)
        self.assertEqual(self.one("SELECT seq FROM amqp.claim_letter(0)"), seq[0])
        self.assertEqual(self.one("SELECT seq FROM amqp.claim_letter(0)"), seq[3])
        self.assertEqual(self.one("SELECT count(*) FROM amqp.claim_letter(0)"), 0)
        self.a.execute("UPDATE amqp.dead_letters SET due='-infinity' WHERE seq=%s", (seq[1],))
        self.assertEqual(self.one("SELECT seq FROM amqp.claim_letter(0)"), seq[1])

    def test_dlx_reject_reservation_and_takeover(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('src',true,false,4096,4,1,1,
                     false,false,8,p_dlx=>'',p_dead_key=>'orders')""")
        self.publish(1, [q])
        receiver = self.one("SELECT receiver FROM amqp.pull('src',1,0,1,false,4096,4096,100,NULL,5000)")
        item = self.one("SELECT seq FROM amqp.outstanding WHERE receiver=%s", receiver)
        reject = "SELECT item FROM amqp.reject_one(1,%s,1,8)"
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one(reject, receiver), item)
            self.assertEqual(self.b.execute("SELECT count(*) FROM amqp.dead_letters").fetchone(), (0,))
        self.assertEqual(self.one("SELECT pending FROM amqp.dead_sources"), 0)
        self.assertEqual(self.one(reject, receiver), item)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.claim_letter(0)"), 0)
        with self.a.transaction():
            self.assertEqual(self.one("SELECT seq FROM amqp.claim_letter(%s)", item), item)
            self.assertEqual(self.b.execute("SELECT count(*) FROM amqp.claim_letter(%s)", (item,)).fetchone(), (0,))
        self.a.execute("UPDATE amqp.dead_letters SET due='-infinity'")
        self.assertEqual(self.one("SELECT seq FROM amqp.claim_letter(0)"), item)
        self.assertEqual(self.one("SELECT amqp.forward_letter(%s,NULL,NULL,ARRAY['orders'],%s,0,4096)",
                                  item, b"\x00\x00"), 1)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.claim_letter(%s)", item), 0)

    def test_dlx_idle_claim_sweeps_due_head(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('src',true,false,4096,4,1,1,
                     false,false,8,p_ttl=>0,p_dlx=>'',p_dead_key=>'orders')""")
        self.publish(1, [q])
        self.assertEqual(self.one("SELECT count(*) FROM amqp.dead_letters"), 0)
        self.assertEqual(self.one("SELECT reason FROM amqp.claim_letter(0)"), "expired")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.claim_letter(0)"), 0)

    def test_dlx_atomic_forward_and_replay(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('src',true,false,4096,1,1,1,
                     false,false,8,p_length=>0,p_dlx=>'amq.topic')""")
        self.publish(1, [q])
        item = self.one("SELECT seq FROM amqp.dead_letters")
        with self.assertRaisesRegex(psycopg.Error, "capacity exhausted"):
            self.publish(2, [q])
        self.assertEqual(self.one("SELECT last_seq FROM amqp.publishers WHERE id=%s", self.pub), 1)
        self.one("SELECT setval('amqp.message_seq',65537)")
        self.assertFalse(self.one("SELECT amqp.reclaim_segment(1)"))
        exchange, revision = self.a.execute(
            "SELECT id,revision FROM amqp.exchanges WHERE name='amq.topic'").fetchone()
        self.one("SELECT amqp.topology('bind','amq.topic','','orders','#',0,100,100)")
        forward = """SELECT amqp.forward_letter(%s,ARRAY[%s]::bigint[],ARRAY[%s,%s]::bigint[],
                     NULL,%s,0,4096)"""
        args = (item, self.q, exchange, revision + 1, b"\x00\x00")
        self.assertEqual(self.one(forward, item, self.q, exchange, revision, args[-1]), 0)
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one(forward, *args), 1)
            self.assertEqual(self.one("SELECT pending FROM amqp.dead_sources"), 0)
        self.assertEqual(self.one("SELECT pending FROM amqp.dead_sources"), 1)
        self.assertEqual(self.one(forward, *args), 1)
        self.assertEqual(self.one(forward, *args), 0)
        self.assertTrue(self.one("SELECT amqp.reclaim_segment(1)"))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.messages WHERE queue_id=%s", self.q), 1)
        self.publish(2, [q])

    def test_dlx_expiry_cycle(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('loop',true,false,4096,2,1,1,
                     false,false,8,p_ttl=>0,p_dlx=>'',p_dead_key=>'loop')""")
        self.publish(1, [q])
        self.one("SELECT amqp.expire_ready(%s)", q)
        item, reason = self.a.execute("SELECT seq,reason FROM amqp.dead_letters").fetchone()
        self.assertEqual(reason, "expired")
        forward = "SELECT amqp.forward_letter(%s,NULL,NULL,ARRAY['loop','orders'],%s,0,4096)"
        self.assertEqual(self.one(forward, item, b"\x00\x00"), 1)
        self.assertEqual(self.one("SELECT pending FROM amqp.dead_sources"), 0)
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s", q), 0)
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s", self.q), 1)

    def test_dlx_takeover_and_cycle(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('src',true,false,4096,1,1,1,
                     false,false,8,p_delivery_limit=>0,p_dlx=>'',p_dead_key=>'src')""")
        self.publish(1, [q])
        self.one("SELECT amqp.acquire(%s,1,60000)", q)
        self.assertEqual(self.claim(queue=q)[3], b"item")
        self.a.execute("UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=%s", (q,))
        self.one("SELECT amqp.acquire(%s,2,60000)", q)
        item, reason = self.a.execute("SELECT seq,reason FROM amqp.dead_letters").fetchone()
        self.assertEqual(reason, "delivery_limit")
        forward = "SELECT amqp.forward_letter(%s,NULL,NULL,ARRAY['src'],%s,0,4096)"
        self.assertEqual(self.one(forward, item, b"\x00\x00"), 1)
        self.assertEqual(self.one("SELECT pending FROM amqp.dead_sources"), 0)
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s", q), 0)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.messages"), 1)

    def test_dlx_unavailable_destination(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('src',true,false,4096,1,1,1,
                     false,false,8,p_length=>0,p_dlx=>'',p_dead_key=>'sink')""")
        self.publish(1, [q])
        item = self.one("SELECT seq FROM amqp.dead_letters")
        forward = "SELECT amqp.forward_letter(%s,NULL,NULL,ARRAY['sink'],%s,0,4096)"
        self.assertEqual(self.one(forward, item, b"\x00\x00"), 0)
        self.one("""SELECT qid FROM amqp.open_queue('sink',true,false,4096,1,1,1,
                     false,false,8,p_length=>0,p_overflow=>1)""")
        with self.assertRaisesRegex(psycopg.Error, "destination rejected"):
            self.one(forward, item, b"\x00\x00")
        self.assertEqual(self.one("SELECT pending FROM amqp.dead_sources"), 1)
        self.a.execute("DELETE FROM amqp.queues WHERE id=%s", (q,))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.dead_letters"), 0)

    def test_single_active_order_and_expiry(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('serial',true,false,4096,8,1,1,
                     false,false,8,p_single=>true)""")
        for owner in (3, 1, 2):
            self.assertEqual(self.one("SELECT amqp.subscribe('serial',%s,1,1,1,false,%s)",
                                      owner, -owner), 0)
        for seq in range(1, 4):
            self.publish(seq, [q], bytes([seq]))
        pull = "SELECT body FROM amqp.pull('serial',%s,0,1,true,1000,4096,1,1)"
        self.assertEqual(self.one(pull, 3), b"\x01")
        self.assertEqual(self.one("SELECT amqp.subscription_queue(3,1,false)"), q)
        for owner in (1, 2, 3):
            self.assertIsNone(self.one(pull, owner))
        with self.a.transaction(force_rollback=True):
            self.one("SELECT amqp.unsubscribe(3,1,NULL,NULL,1)")
            self.assertEqual(self.one(pull, 1), b"\x02")
        self.assertIsNone(self.one(pull, 1))
        self.one("SELECT amqp.subscription_queue(3,1,true)")
        self.assertEqual(self.one(pull, 3), b"\x02")
        self.a.execute("UPDATE amqp.subscriptions SET expires='-infinity' WHERE owner_id=3")
        self.assertIsNone(self.one(pull, 3))
        self.assertIsNone(self.one(pull, 2))
        self.assertEqual(self.one(pull, 1), b"\x03")

    def test_retry_limit_rollback_and_saturation(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('retry',true,false,4096,8,1,1,
                     false,false,8,p_delivery_limit=>1)""")
        self.publish(1,[q])
        epoch = self.one("SELECT amqp.acquire(%s,1,60000)",q)
        claim = "SELECT delivery_id,prior,failed_count FROM amqp.claim(%s,1,%s,false)"
        settle = "SELECT amqp.settle(%s,1,%s,%s,true,true)"
        tag, prior, failed = self.a.execute(claim,(q,epoch)).fetchone()
        self.assertEqual((prior,failed),(0,0))
        with self.a.transaction(force_rollback=True):
            self.assertTrue(self.one(settle,q,epoch,tag))
            self.assertEqual(self.a.execute(claim,(q,epoch)).fetchone()[1:],(1,1))
        self.assertTrue(self.one(settle,q,epoch,tag))
        self.a.execute("UPDATE amqp.outstanding SET returns=4294967295 WHERE queue_id=%s",(q,))
        tag = self.one(claim,q,epoch)
        self.assertTrue(self.one("SELECT amqp.settle(%s,1,%s,%s,true,false)",q,epoch,tag))
        tag, prior, failed = self.a.execute(claim,(q,epoch)).fetchone()
        self.assertEqual((prior,failed),(4294967295,1))
        with self.a.transaction(force_rollback=True):
            self.assertTrue(self.one(settle,q,epoch,tag))
            self.assertEqual(self.one("SELECT live_bytes FROM amqp.dispatch WHERE queue_id=%s",q),0)
        self.assertTrue(self.one(settle,q,epoch,tag))
        self.assertIsNone(self.one("SELECT max(seq) FROM amqp.outstanding WHERE queue_id=%s",q))
        self.assertIsNone(self.claim(queue=q, auto=True))

    def test_retry_limit_mixed_takeover(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('retry',true,false,4096,8,1,1,
                     false,false,8,p_bytes=>100,p_delivery_limit=>1,p_priority=>4)""")
        self.publish(1,[q], b"bad")
        self.publish(2,[q], b"good")
        self.one("SELECT amqp.acquire(%s,1,60000)", q)
        tag = self.claim(queue=q)[0]
        self.assertTrue(self.one("SELECT amqp.settle(%s,1,1,%s,true)", q,tag))
        for expected in [b"bad",b"good"]:
            self.assertEqual(self.claim(queue=q)[3],expected)
        self.a.execute("UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=%s",(q,))
        epoch = self.one("SELECT amqp.acquire(%s,2,60000)", q)
        counts = "SELECT live_bytes,ready,ready_bytes,leased FROM amqp.dispatch WHERE queue_id=%s"
        self.assertEqual(self.a.execute(counts,(q,)).fetchone(),(6,1,4,0))
        self.assertEqual(self.a.execute("""SELECT body,prior,failed_count FROM amqp.claim(%s,2,%s,false)""",
                                       (q,epoch)).fetchone(),(b"good",1,1))
        self.a.execute("UPDATE amqp.outstanding SET expires='-infinity' WHERE queue_id=%s",(q,))
        self.assertIsNone(self.one("SELECT body FROM amqp.pull('retry',2,0,1,true,4096,4096,0)"))
        self.assertEqual(self.a.execute(counts,(q,)).fetchone(),(0,0,0,0))
        self.one("SELECT setval('amqp.message_seq',65537)")
        self.assertTrue(self.one("SELECT amqp.reclaim_segment(1)"))

    def test_retry_limit_frame_budget(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('retry',true,false,4096,8,1,1,
                     false,false,8,p_delivery_limit=>0)""")
        self.publish(1,[q])
        pull = "SELECT body FROM amqp.pull('retry',1,0,1,true,4096,%s,0)"
        with self.assertRaisesRegex(psycopg.Error, "negotiated limits"):
            self.one(pull,77)
        self.assertEqual(self.one(pull,78),b"item")

    def filtered_queue(self, quorum):
        q = self.one("""SELECT qid FROM amqp.open_queue('filtered',true,false,100000,1000,1,1,
                      false,false,8,p_priority=>%s,p_quorum=>%s,p_delivery_limit=>-1)""",
                     0 if quorum else 7, quorum)
        return q, self.one("SELECT amqp.acquire(%s,1,60000)", q)

    def publish_ranked(self, q, seq, key, level):
        self.assertTrue(self.one("""SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],
            '',%s,%s,%s,p_priority=>%s)""", self.pub, seq, q, key,
            bytes([8, 0, level]), str(seq).encode(), level))

    def test_ranked_filter_model(self):
        self.filtered_model(False)

    def test_quorum_filter_model(self):
        self.filtered_model(True)

    def filtered_model(self, quorum):
        q, epoch = self.filtered_queue(quorum)
        rng = Random(42)
        keys = [b"red", b"green", b"blue"]
        ready, returned, pending, entries = set(), [], {}, {}
        cutoff = seq = 0
        for step in range(240):
            if quorum:
                order = returned + sorted(ready.difference(returned), key=lambda i: (-entries[i][0], i))
            else:
                order = sorted(ready, key=lambda i: (i > cutoff, -entries[i][0], i))
            if step % 5 == 0:
                rows = self.a.execute("""SELECT m.body FROM amqp.filter_window(%s,0)
                    WITH ORDINALITY w JOIN amqp.messages m ON m.queue_id=%s AND m.seq=w.id
                    ORDER BY w.ordinality""", (q, q))
                self.assertEqual([int(row[0]) for row in rows], order)
            action = rng.randrange(6)
            if action < 2:
                seq += 1
                level, key = rng.choice([0, 1, 4, 7, 31, 255]), rng.choice(keys)
                self.publish_ranked(q, seq, key, level)
                entries[seq] = (min(level, 31 if quorum else 7), key)
                ready.add(seq)
            elif action == 2 and pending:
                tag = rng.choice(list(pending))
                requeue = bool(rng.randrange(2))
                self.assertTrue(self.one("SELECT amqp.settle(%s,1,%s,%s,%s)", q, epoch, tag, requeue))
                item = pending.pop(tag)
                if requeue:
                    ready.add(item)
                    returned.append(item)
            else:
                wanted = rng.choice(keys + [None])
                expected = next((i for i in order if wanted is None or entries[i][1] == wanted), None)
                rollback, auto = rng.randrange(5) == 0, rng.randrange(3) == 0
                with self.a.transaction(force_rollback=rollback):
                    row = self.a.execute("""SELECT delivery_id,redelivered,body
                        FROM amqp.claim_selected(%s,1,%s,%s,%s)""", (q, epoch, auto, wanted)).fetchone()
                    if expected is None:
                        self.assertIsNone(row)
                    else:
                        tag, again, body = row
                        self.assertEqual((int(body), again), (expected, expected in returned))
                if expected is not None and not rollback:
                    if min(ready) > cutoff:
                        cutoff = seq
                    ready.remove(expected)
                    if not ready:
                        cutoff = 0
                    if expected in returned:
                        returned.remove(expected)
                    if not auto:
                        pending[tag] = expected
            size = sum(len(str(i)) for i in ready)
            self.assertEqual(self.a.execute("""SELECT ready,leased,ready_bytes,amqp.initial_ready_bytes(d)
                FROM amqp.dispatch d WHERE queue_id=%s""", (q,)).fetchone(),
                (len(ready), len(pending), size, size))

    def test_quorum_filter_upgrade_and_trim(self):
        q, epoch = self.filtered_queue(True)
        self.publish_ranked(q, 1, b"returned", 1)
        tag = self.claim(queue=q, epoch=epoch)[0]
        self.assertTrue(self.one("SELECT amqp.settle(%s,1,%s,%s,true)", q, epoch, tag))
        for i, key in enumerate([b"red", b"blue", b"green"], 2):
            self.publish_ranked(q, i, key, 7)
        self.a.execute("""
            DROP INDEX amqp.skipped_priority;
            DROP FUNCTION amqp.filter_sequences(bigint,bigint);
            UPDATE amqp.schema_version SET version=41
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT body FROM amqp.claim_selected(%s,1,%s,true,'blue')", q, epoch), b"3")
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.claim(queue=q, epoch=epoch, auto=True)[1:], (True, 2, b"1"))
        # Evict the real return and then the unseen head of the fresh level.
        self.a.execute("UPDATE amqp.dispatch SET max_length=1,ready=ready WHERE queue_id=%s", (q,))
        self.assertEqual(self.claim(queue=q, epoch=epoch, auto=True)[1:], (False, 0, b"4"))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.outstanding WHERE queue_id=%s", q), 0)

    def test_quorum_filter_takeover(self):
        q, epoch = self.filtered_queue(True)
        self.publish_ranked(q, 1, b"red", 5)
        self.publish_ranked(q, 2, b"blue", 5)
        self.assertEqual(self.one("SELECT body FROM amqp.claim_selected(%s,1,%s,false,'blue')", q, epoch), b"2")
        self.publish_ranked(q, 3, b"green", 7)
        self.a.execute("UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=%s", (q,))
        fence = self.one("SELECT amqp.acquire(%s,2,60000)", q)
        self.assertGreater(fence, epoch)
        for expected in [(True, 2, b"2"), (False, 1, b"3"), (False, 0, b"1")]:
            self.assertEqual(self.claim(queue=q, owner=2, epoch=fence, auto=True)[1:], expected)

    def test_quorum_filter_expiry(self):
        q, epoch = self.filtered_queue(True)
        for i, key in enumerate([b"red", b"blue", b"green"], 1):
            self.publish_ranked(q, i, key, 6)
        self.assertEqual(self.one("SELECT body FROM amqp.claim_selected(%s,1,%s,true,'blue')", q, epoch), b"2")
        self.a.execute("UPDATE amqp.messages SET expires_at='-infinity' WHERE queue_id=%s AND body='3'", (q,))
        self.assertEqual(self.one("SELECT amqp.expire_ready(%s)", q), 0)
        self.assertEqual(self.claim(queue=q, epoch=epoch, auto=True)[1:], (False, 1, b"1"))
        self.assertEqual(self.one("SELECT amqp.expire_ready(%s)", q), 1)

    def test_quorum_filter_skip_limit(self):
        q, epoch = self.filtered_queue(True)
        select = "SELECT remaining,body FROM amqp.claim_selected(%s,1,%s,true,'blue')"
        with self.a.transaction():
            for i in range(1, 256):
                self.publish_ranked(q, i, b"red", 1)
            self.publish_ranked(q, 256, b"blue", 1)
        self.assertEqual(self.a.execute(select, (q, epoch)).fetchone(), (255, b"256"))
        self.publish_ranked(q, 257, b"red", 7)
        self.publish_ranked(q, 258, b"blue", 7)
        self.assertEqual(self.a.execute(select, (q, epoch)).fetchone(), (-1, None))
        self.assertEqual(self.claim(queue=q, epoch=epoch, auto=True)[1:], (False, 256, b"257"))
        self.assertEqual(self.a.execute(select, (q, epoch)).fetchone(), (255, b"258"))

    def test_quorum_priority_model(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('quorum',true,false,100000,1000,1,1,
                      false,false,8,p_quorum=>true,p_delivery_limit=>-1)""")
        epoch = self.one("SELECT amqp.acquire(%s,1,60000)", q)
        rng = Random(3243)
        fresh, pending, returned = [], {}, []
        seq = 0
        for _ in range(240):
            action = rng.randrange(5)
            if action <= 1:
                seq += 1
                rank = rng.choice([None, 0, 3, 4, 5, 31, 255])
                props = b"\x00\x00" if rank is None else bytes([8, 0, rank])
                self.assertTrue(self.one("""SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],
                    '','quorum',%s,%s,-1,-1,%s)""", self.pub, seq, q, props,
                    str(seq).encode(), rank or 0))
                fresh.append((-(4 if rank is None else min(rank, 31)), seq))
            elif action == 2 and pending:
                tag = rng.choice(list(pending))
                requeue = bool(rng.randrange(2))
                self.assertTrue(self.one("SELECT amqp.settle(%s,1,%s,%s,%s)", q, epoch, tag, requeue))
                item = pending.pop(tag)
                if requeue:
                    returned.append(item)
            elif fresh or returned:
                rollback = rng.randrange(4) == 0
                expected = returned[0] if returned else min(fresh)[1]
                with self.a.transaction(force_rollback=rollback):
                    tag, again, _, body = self.claim(queue=q, epoch=epoch)
                    self.assertEqual((int(body), again), (expected, bool(returned)))
                if not rollback:
                    pending[tag] = expected
                    if returned:
                        returned.pop(0)
                    else:
                        fresh.remove(min(fresh))
            expected_bytes = sum(len(str(i)) for _, i in fresh) + sum(len(str(i)) for i in returned)
            self.assertEqual(self.a.execute("""SELECT ready,leased,ready_bytes,amqp.initial_ready_bytes(d)
                FROM amqp.dispatch d WHERE queue_id=%s""", (q,)).fetchone(),
                (len(fresh)+len(returned), len(pending), expected_bytes, expected_bytes))

    def test_quorum_return_order_across_takeover(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('quorum',true,false,4096,8,1,1,
                      false,false,8,p_quorum=>true)""")
        epoch = self.one("SELECT amqp.acquire(%s,1,60000)", q)
        for i, level in enumerate([8, 1, 31], 1):
            self.assertTrue(self.one("""SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],'','',
                                    %s,%s,p_priority=>%s)""",
                                    self.pub, i, q, bytes([8, 0, level]), bytes([level]), level))
            if i < 3:
                tag, _, _, body = self.claim(queue=q, epoch=epoch)
                self.assertEqual(body, bytes([level]))
        # Return the second claim explicitly, then lose the first on takeover.
        self.assertTrue(self.one("SELECT amqp.settle(%s,1,%s,%s,true)", q, epoch, tag))
        self.a.execute("UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=%s", (q,))
        for rollback in [True, False]:
            with self.a.transaction(force_rollback=rollback):
                new_epoch = self.one("SELECT amqp.acquire(%s,2,60000)", q)
                for level in [1, 8, 31]:
                    row = self.claim(queue=q, owner=2, epoch=new_epoch, auto=True)
                    self.assertEqual((row[1], row[3]), (level != 31, bytes([level])))
                self.assertIsNone(self.claim(queue=q, owner=2, epoch=new_epoch, auto=True))

    def test_quorum_expiry_all_levels_and_delivery_ttl(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('quorum',true,false,100000,100,1,1,
                      false,false,8,p_quorum=>true)""")
        for seq, (priority, ttl) in enumerate([(31, 120000), (0, 60000), (2, 60000)], 1):
            self.one("""SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],'','q',%s,%s,%s,-1,%s)""",
                     self.pub, seq, q, bytes([8,0,priority]), bytes([priority]), ttl, priority)
        epoch = self.one("SELECT amqp.acquire(%s,1,60000)", q)
        with self.a.transaction(force_rollback=True):
            self.assertGreater(self.one("SELECT ttl_left FROM amqp.claim(%s,1,%s,true)", q, epoch), 90000)
        self.a.execute("""UPDATE amqp.messages SET expires_at='-infinity'
            WHERE queue_id=%s AND priority<31""", (q,))
        self.assertEqual(self.one("SELECT amqp.expire_ready(%s)", q), 2)
        self.assertEqual(self.claim(queue=q, epoch=epoch, auto=True)[3], bytes([31]))
        self.assertIsNone(self.claim(queue=q, epoch=epoch, auto=True))

    def test_ranked_cycle_model(self):
        random = Random(1701)
        q = self.one("""SELECT qid FROM amqp.open_queue('ranked',true,false,100000,8,1,1,
                     false,false,8,p_priority=>7)""")
        publish = "SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],'','','',%s,p_priority=>%s)"
        self.one("SELECT amqp.acquire(%s,1,60000)", q)
        pending = []
        current = []
        seq = 0
        for step in range(512):
            if step < 300 and (not (pending or current) or random.randrange(10) < 6):
                level = random.choice([0,1,2,3,4,5,6,7,8,255])
                seq += 1
                body = seq.to_bytes(2, "big")
                self.assertTrue(self.one(publish, self.pub, seq, q, body, level))
                pending.append((min(level,7), body))
            elif current or pending:
                if not current:
                    current = sorted(pending, key=lambda x: -x[0])
                    pending = []
                _, expected = current.pop(0)
                _, again, left, actual = self.claim(queue=q, auto=True)
                self.assertEqual((again,left,actual), (False,len(current)+len(pending),expected))
            else:
                break
        self.assertEqual(current+pending, [])
        self.assertIsNone(self.claim(queue=q, auto=True))

    def test_ranked_order_and_takeover(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('ranked',true,false,4096,8,1,1,
                     false,false,8,p_priority=>3)""")
        publish = "SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],'','',%s,%s,p_priority=>%s)"
        for i, level in enumerate([0, 3, 1, 255, 2, 1], 1):
            self.assertTrue(self.one(publish, self.pub, i, q, b"\x08\x00"+bytes([level]), bytes([i]), level))
        self.one("SELECT amqp.acquire(%s,1,60000)", q)
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.claim(queue=q, auto=True)[3], b"\x02")
        tag, again, remaining, body = self.claim(queue=q)
        self.assertEqual((again, remaining, body), (False, 5, b"\x02"))
        self.assertTrue(self.one("SELECT amqp.settle(%s,1,1,%s,true)", q, tag))
        self.assertEqual(self.claim(queue=q)[1:], (True, 5, b"\x02"))
        self.assertEqual(self.claim(queue=q, auto=True)[3], b"\x04")
        self.a.execute("UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=%s", (q,))
        epoch = self.one("SELECT amqp.acquire(%s,2,60000)", q)
        for i in [2, 5, 3, 6, 1]:
            row = self.claim(queue=q, owner=2, epoch=epoch, auto=True)
            self.assertEqual((row[1],row[3]), (i==2, bytes([i])))
        self.assertIsNone(self.claim(queue=q, owner=2, epoch=epoch, auto=True))
        self.assertEqual(self.one("SELECT live_bytes FROM amqp.dispatch WHERE queue_id=%s", q), 0)

    def test_ranked_cycle_survives_takeover(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('ranked',true,false,4096,8,1,1,
                     false,false,8,p_priority=>4)""")
        publish = "SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],'','','',%s,p_priority=>%s)"
        for i, level in enumerate([1, 4, 2], 1):
            self.one(publish,self.pub,i,q,bytes([i]),level)
        self.one("SELECT amqp.acquire(%s,1,60000)", q)
        self.assertEqual(self.claim(queue=q, auto=True)[3], b"\x02")
        self.one(publish,self.pub,4,q,b"new high",4)
        self.a.execute("UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=%s", (q,))
        epoch = self.one("SELECT amqp.acquire(%s,2,60000)", q)
        for expected in [b"\x03", b"\x01", b"new high"]:
            self.assertEqual(self.claim(queue=q, owner=2, epoch=epoch, auto=True)[3], expected)

    def test_ranked_reclaim(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('ranked',true,false,4096,8,1,1,
                     false,false,8,p_priority=>255)""")
        self.publish(1, [q], b"low")
        self.one("SELECT setval('amqp.message_seq',65536)")
        self.one("SELECT amqp.publish(%s,2,ARRAY[%s]::bigint[],'','','','high',p_priority=>255)", self.pub, q)
        self.one("SELECT amqp.acquire(%s,1,60000)", q)
        self.assertEqual(self.claim(queue=q,auto=True)[3], b"high")
        self.assertFalse(self.one("SELECT amqp.reclaim_segment(1)"))
        tag = self.claim(queue=q)[0]
        self.assertFalse(self.one("SELECT amqp.reclaim_segment(1)"))
        self.assertTrue(self.one("SELECT amqp.settle(%s,1,1,%s,false)", q, tag))
        self.assertTrue(self.one("SELECT amqp.reclaim_segment(1)"))
        self.one("SELECT amqp.prepare_segment()")
        self.assertTrue(self.one("""SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname='amqp'
                             AND tablename='messages_131073' AND indexdef LIKE '%priority, seq)%')"""))

    def test_ranked_expiry_and_limits(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('ranked',true,false,4096,8,1,1,
                     false,false,8,p_priority=>5,p_bytes=>5)""")
        publish = "SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],'','','',%s,p_ttl=>%s,p_priority=>%s)"
        for i, (body, ttl, level) in enumerate([(b"lo", -1, 1), (b"xx", 0, 4), (b"hi", -1, 3)], 1):
            self.one(publish, self.pub, i, q, body, ttl, level)
        self.assertEqual(self.one("SELECT ready_bytes FROM amqp.dispatch WHERE queue_id=%s", q), 4)
        self.one(publish,self.pub,4,q,b"mid",-1,2)
        self.one("SELECT amqp.acquire(%s,1,60000)", q)
        self.assertEqual(self.claim(queue=q,auto=True)[3], b"mid")
        self.assertEqual(self.claim(queue=q,auto=True)[3], b"lo")
        self.assertIsNone(self.claim(queue=q,auto=True))

    def test_priority_eligibility_and_rollback(self):
        subscribe = "SELECT amqp.subscribe('orders',%s,%s,1,1,false,%s)"
        for owner, token, priority in [(1, 1, -3), (2, 1, 7), (2, 2, 7)]:
            self.assertEqual(self.one(subscribe, owner, token, priority), 0)
        for seq in range(1, 5):
            self.publish(seq, [self.q], bytes([seq]))
        pull = "SELECT body FROM amqp.pull('orders',%s,0,1,true,1000,4096,1,%s)"
        self.assertIsNone(self.one(pull, 1, 1))
        self.assertIsNone(self.one(pull, 2, 2))
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one(pull, 2, 1), b"\x01")
        self.assertEqual(self.one(pull, 2, 1), b"\x01")
        self.assertIsNone(self.one(pull, 2, 1))
        self.assertEqual(self.one(pull, 2, 2), b"\x02")
        self.assertEqual(self.one("SELECT amqp.subscription_queue(2,1,false)"), self.q)
        self.a.execute("UPDATE amqp.subscriptions SET ready_until='-infinity' WHERE owner_id=2 AND token=2")
        self.assertEqual(self.one(pull, 1, 1), b"\x03")
        self.assertEqual(self.one("SELECT amqp.subscription_queue(2,1,true)"), self.q)
        self.assertIsNone(self.one(pull, 1, 1))
        self.a.execute("UPDATE amqp.subscriptions SET expires='-infinity' WHERE owner_id=2")
        self.assertEqual(self.one("SELECT amqp.subscription_queue(2,1,true)"), 0)
        self.assertEqual(self.one(pull, 1, 1), b"\x04")

    def test_priority_dispatch_lease(self):
        self.one("SELECT amqp.subscribe('orders',1,1,1,1,false,0)")
        for seq in range(1, 4):
            self.publish(seq, [self.q], bytes([seq]))
        lease = "SELECT receiver,body FROM amqp.pull('orders',1,0,1,false,1000,4096,1,1)"
        receiver, body = self.a.execute(lease).fetchone()
        self.assertEqual(body, b"\x01")
        self.one("SELECT amqp.subscribe('orders',2,1,1,1,false,10)")
        pull = "SELECT body FROM amqp.pull('orders',%s,0,1,true,1000,4096,1,1)"
        self.assertIsNone(self.one(pull, 2))
        self.assertEqual(self.one(pull, 1), b"\x02")
        self.assertEqual(self.one("SELECT settled FROM amqp.finish_deliveries(1,%s,1,false,false,8)", receiver), 1)
        self.assertIsNone(self.one(pull, 1))
        self.assertEqual(self.one(pull, 2), b"\x03")

    def test_absolute_timestamp_and_rollback(self):
        publish = "SELECT amqp.publish(%s,1,ARRAY[%s]::bigint[],'','',%s,'body',-1,%s)"
        for invalid in (-2, 1 << 53):
            with self.assertRaisesRegex(psycopg.Error, "invalid absolute expiration"):
                self.one(publish, self.pub, self.q, bytes(2), invalid)
        self.a.execute("SET TIME ZONE 'America/New_York'")
        for ms in (0, 1741503600123, (1 << 53)-1):
            with self.a.transaction(force_rollback=True):
                self.assertTrue(self.one(publish, self.pub, self.q, bytes(2), ms))
                self.assertEqual(self.a.execute("""
                    SELECT absolute_ms,(extract(epoch FROM expires_at)*1000)::bigint FROM amqp.messages
                """).fetchone(), (ms, ms))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.messages"), 0)
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch"), 0)

    def test_idle_renewal_race_and_batch(self):
        declare = "SELECT qid FROM amqp.open_queue(%s,true,false,4096,8,1,1,false,false,8,p_expires=>60000)"
        q = self.one(declare, "timed")
        other = self.one(declare, "other")
        self.a.execute("UPDATE amqp.queues SET idle_until=statement_timestamp() WHERE idle_ms IS NOT NULL")
        sweep = "SELECT amqp.expire_queue()"
        with self.a.transaction():
            self.one("SELECT amqp.queue_access('timed',1,1,'get')")
            # A locked head does not block the next eligible queue.
            self.assertEqual(self.b.execute(sweep).fetchone(), (other,))
        self.assertEqual(self.one(sweep), 0)
        self.a.execute("UPDATE amqp.queues SET idle_until=statement_timestamp() WHERE id=%s", (q,))
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one(sweep), q)
        self.assertEqual(self.one(sweep), q)
        self.assertNotEqual(self.one(declare, "timed"), q)
        self.assertEqual(self.one(sweep), 0)

    def test_idle_candidate_limit(self):
        ids = [row[0] for row in self.a.execute("""
            SELECT qid FROM generate_series(1,65) AS n
            CROSS JOIN LATERAL amqp.open_queue('idle-'||n,true,false,4096,8,1,1,false,false,80,p_expires=>60000)
        """)]
        self.assertEqual(len(ids), 65)
        self.a.execute("UPDATE amqp.queues SET idle_until=statement_timestamp() WHERE idle_ms IS NOT NULL")
        with self.a.transaction():
            self.a.execute("SELECT id FROM amqp.queues WHERE idle_ms IS NOT NULL ORDER BY id LIMIT 64 FOR UPDATE")
            # The 65th candidate is free, but outside this sweep's budget.
            self.assertEqual(self.b.execute("SELECT amqp.expire_queue()").fetchone(), (0,))
        self.assertEqual(self.one("SELECT amqp.expire_queue()"), min(ids))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.queues WHERE idle_ms IS NOT NULL"), 64)

    def test_idle_auto_delete_precedence(self):
        self.one("SELECT qid FROM amqp.open_queue('timed',true,true,4096,8,1,1,false,false,8,p_expires=>60000)")
        self.assertEqual(self.one("SELECT amqp.subscribe('timed',1,1,1,1)"), 0)
        self.one("SELECT amqp.unsubscribe(1,1,NULL,NULL,1)")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.queues WHERE name='timed'"), 0)

    def test_idle_registration_recovery(self):
        q = self.one("SELECT qid FROM amqp.open_queue('timed',true,false,4096,8,1,1,false,false,8,p_expires=>60000)")
        for token in (1, 2):
            self.assertEqual(self.one("SELECT amqp.subscribe('timed',1,%s,1,1)", token), 0)
        self.a.execute("UPDATE amqp.subscriptions SET expires=statement_timestamp()")
        self.one("SELECT amqp.unsubscribe(NULL,NULL,NULL,NULL,1)")
        self.assertIsNone(self.one("SELECT idle_until FROM amqp.queues WHERE id=%s", q))
        self.one("SELECT amqp.unsubscribe(NULL,NULL,NULL,NULL,1)")
        self.assertTrue(self.one("SELECT idle_until>clock_timestamp()+interval '59 seconds' FROM amqp.queues WHERE id=%s", q))
        self.a.execute("UPDATE amqp.queues SET idle_until=statement_timestamp() WHERE id=%s", (q,))
        with self.a.transaction():
            self.assertEqual(self.one("SELECT amqp.subscribe('timed',1,3,1,1)"), 0)
            self.assertEqual(self.b.execute("SELECT amqp.expire_queue()").fetchone(), (0,))
        self.assertEqual(self.one("SELECT amqp.expire_queue()"), 0)
        self.assertIsNone(self.one("SELECT idle_until FROM amqp.queues WHERE id=%s", q))

    def test_expiry_head_budget_and_rollback(self):
        q = self.one("SELECT qid FROM amqp.open_queue('timed',true,false,4096,8,1,1,false,false,8,-1,1024,0)")
        counts = "SELECT ready,ready_bytes,live_bytes,head_expires IS NOT NULL FROM amqp.dispatch WHERE queue_id=%s"
        self.publish(1, [q], b"head")
        with self.a.transaction():
            for seq in range(2, 67):
                self.one("SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],'','timed','','x',0)", self.pub, seq, q)
        self.publish(67, [q], b"tail")
        self.assertEqual(self.one("SELECT amqp.sweep_expired()"), 0)
        self.assertEqual(self.one("SELECT body FROM amqp.pull('timed',1,0,1,true,1000,4096,1)"), b"head")
        self.assertEqual(self.a.execute(counts, (q,)).fetchone(), (66, 69, 71, True))
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one("SELECT amqp.sweep_expired()"), 64)
            self.assertEqual(self.b.execute("SELECT amqp.sweep_expired()").fetchone(), (0,))
            self.assertEqual(self.a.execute(counts, (q,)).fetchone(), (2, 5, 7, True))
        self.assertEqual(self.a.execute(counts, (q,)).fetchone(), (66, 69, 71, True))
        self.assertIsNone(self.one("SELECT body FROM amqp.pull('timed',1,0,1,true,1000,4096,1)"))
        self.assertEqual(self.a.execute(counts, (q,)).fetchone(), (2, 5, 7, True))
        self.assertEqual(self.one("SELECT body FROM amqp.pull('timed',1,0,1,true,1000,4096,1)"), b"tail")
        self.assertEqual(self.a.execute(counts, (q,)).fetchone(), (0, 0, 0, False))

    def test_expiry_queue_clock_and_takeover(self):
        q = self.one("SELECT qid FROM amqp.open_queue('timed',true,false,4096,8,1,1,false,false,8,-1,1024,0,30000)")
        publish = "SELECT amqp.publish(%s,%s,ARRAY[%s]::bigint[],'','timed','','x',%s)"
        for seq, ttl in [(1, 120000), (2, 15000)]:
            self.one(publish, self.pub, seq, q, ttl)
        delta = self.one("""SELECT extract(epoch FROM max(expires_at)-min(expires_at))
                         FROM amqp.messages WHERE queue_id=%s""", q)
        self.assertTrue(10 < delta <= 15)
        self.one("SELECT body FROM amqp.pull('timed',1,0,1,false,1000,4096,1)")
        self.a.execute("UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=%s", (q,))
        self.assertEqual(self.b.execute("SELECT amqp.acquire(%s,2,30000)", (q,)).fetchone(), (2,))
        self.assertTrue(self.one("""SELECT head_expires=(SELECT max(expires_at) FROM amqp.messages WHERE queue_id=%s)
                                 FROM amqp.dispatch WHERE queue_id=%s""", q, q))
        with self.assertRaisesRegex(psycopg.Error, "invalid expiration"):
            self.one(publish, self.pub, 3, q, 9007199254740992)

    def test_limit_recovery_and_eviction(self):
        q = self.one("SELECT qid FROM amqp.open_queue('bounded',true,false,1000,8,1,1,false,false,8,2,6,0)")
        counts = "SELECT ready,ready_bytes,leased,live_bytes FROM amqp.dispatch WHERE queue_id=%s"
        pull = "SELECT body,again FROM amqp.pull('bounded',%s,0,1,false,1000,4096,1)"
        for i, body in enumerate([b"abc", b"de"], 1):
            self.publish(i, [q], body)
        self.assertEqual(self.a.execute(pull, (1,)).fetchone(), (b"abc", False))
        self.assertEqual(self.a.execute(counts, (q,)).fetchone(), (1, 2, 1, 9))
        self.publish(3, [q], b"fghi")
        self.a.execute("UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=%s", (q,))
        self.assertEqual(self.b.execute(pull, (2,)).fetchone(), (b"de", False))
        self.assertEqual(self.a.execute(counts, (q,)).fetchone(), (1, 4, 1, 10))
        self.a.execute("UPDATE amqp.outstanding SET expires='-infinity' WHERE queue_id=%s", (q,))
        self.assertEqual(self.b.execute(pull, (2,)).fetchone(), (b"de", True))
        self.assertEqual(self.a.execute(counts, (q,)).fetchone(), (1, 4, 1, 10))
        self.one("SELECT removed FROM amqp.clear_queue('bounded',false,false,false)")
        self.assertEqual(self.a.execute(counts, (q,)).fetchone(), (0, 0, 1, 4))
        self.a.execute("UPDATE amqp.dispatch SET lease_until='-infinity' WHERE queue_id=%s", (q,))
        self.one("SELECT amqp.acquire(%s,3,30000)", q)
        self.assertEqual(self.a.execute(counts, (q,)).fetchone(), (1, 2, 0, 4))

    def test_limit_eviction_budget_rolls_back(self):
        q = self.one("SELECT qid FROM amqp.open_queue('bounded',true,false,4096,8,1,1,false,false,8,-1,257,0)")
        # A publish needing 257 evictions must not commit a partial trim.
        with self.a.transaction():
            for seq in range(1, 258):
                self.assertTrue(self.publish(seq, [q], b"x"))
        with self.assertRaises(psycopg.Error) as failure:
            self.publish(258, [q], b"y"*257)
        self.assertEqual(failure.exception.sqlstate, "AQ506")
        state = "SELECT ready,ready_bytes,live_bytes FROM amqp.dispatch WHERE queue_id=%s"
        self.assertEqual(self.a.execute(state, (q,)).fetchone(), (257, 257, 771))
        self.assertEqual(self.one("SELECT last_seq FROM amqp.publishers WHERE id=%s", self.pub), 257)
        self.assertEqual(self.one("SELECT body FROM amqp.pull('bounded',1,0,1,true,1000,4096,0)"), b"x")
        self.assertTrue(self.publish(258, [q], b"y"*257))
        self.assertEqual(self.a.execute(state, (q,)).fetchone(), (1, 257, 259))
        self.assertEqual(self.one("SELECT body FROM amqp.pull('bounded',1,0,1,true,1000,4096,0)"), b"y"*257)

    def test_limit_serializes_last_slot(self):
        q = self.one("SELECT qid FROM amqp.open_queue('bounded',true,false,1000,8,1,1,false,false,8,1,-1,1)")
        other = self.one("INSERT INTO amqp.publishers(vhost) VALUES(%s) RETURNING id", self.host)
        publish = "SELECT amqp.publish(%s,1,ARRAY[%s]::bigint[],'','bounded','','second')"
        with self.a.transaction():
            self.assertTrue(self.publish(1, [q]))
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute(publish, (other, q))
        self.assertFalse(self.b.execute(publish, (other, q)).fetchone()[0])
        self.assertEqual(self.one("SELECT last_seq FROM amqp.publishers WHERE id=%s", other), 1)
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s", q), 1)

    def test_clear_serializes_with_publish_and_reclaims(self):
        with self.a.transaction():
            self.publish(1, [self.q])
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute("SELECT * FROM amqp.clear_queue('orders',false,false,false)")
        self.assertEqual(self.b.execute(
            "SELECT * FROM amqp.clear_queue('orders',false,false,false)").fetchone(), (0, 1))
        self.publish(2, [self.q])
        self.assertEqual(self.one("SELECT body FROM amqp.pull('orders',1,0,1,false,1000,4096,1)"),
                         b"item")
        self.one("SELECT setval('amqp.message_seq',65536)")
        self.publish(3, [self.q])
        self.assertFalse(self.one("SELECT amqp.reclaim_segment(1)"))
        self.assertEqual(self.a.execute(
            "SELECT * FROM amqp.clear_queue('orders',true,false,false)").fetchone(), (0, 1))
        self.assertTrue(self.one("SELECT amqp.reclaim_segment(1)"))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.retired"), 1)
        self.assertEqual(self.one("SELECT settled FROM amqp.finish_deliveries(1,1,1,false,true,8)"), 1)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.retired"), 0)

    def test_clear_registration_lease_and_delete_race(self):
        with self.a.transaction():
            self.assertEqual(self.one("SELECT amqp.subscribe('orders',1,1,1,1)"), 0)
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute("SELECT * FROM amqp.clear_queue('orders',true,true,false)")
        self.assertEqual(self.one("SELECT code FROM amqp.clear_queue('orders',true,true,false)"), 406)
        self.a.execute("UPDATE amqp.subscriptions SET expires=clock_timestamp()+interval '2 seconds'")
        self.assertEqual(self.one("SELECT amqp.subscription_queue(1,1)"), self.q)
        self.assertTrue(self.one(
            "SELECT expires>clock_timestamp()+interval '30 seconds' FROM amqp.subscriptions"))
        self.a.execute("UPDATE amqp.subscriptions SET expires='-infinity'")
        self.assertEqual(self.one("SELECT amqp.subscription_queue(1,1)"), 0)
        self.assertEqual(self.one("SELECT code FROM amqp.clear_queue('orders',true,true,false)"), 0)
        self.assertNotEqual(self.queue("orders"), self.q)
        self.assertEqual(self.one("SELECT amqp.subscription_queue(1,1)"), 0)

    def test_delivery_expiry_under_renewed_dispatch(self):
        self.publish(1, [self.q])
        pull = "SELECT receiver,again,body FROM amqp.pull('orders',%s,%s,%s,false,1000,4096,%s)"
        owner = self.one("SELECT nextval('amqp.instance_id')")
        receiver, again, body = self.a.execute(pull, (owner, 0, 1, 25)).fetchone()
        self.assertEqual((again, body), (False, b"item"))
        self.assertEqual(self.one(
            "SELECT code FROM amqp.pull('orders',%s,0,1,false,1000,4096,25)", owner + 99), 506)
        self.a.execute("UPDATE amqp.outstanding SET expires='-infinity'")
        new_receiver, again, body = self.b.execute(pull, (owner, 0, 1, 75)).fetchone()
        self.assertNotEqual(receiver, new_receiver)
        self.assertEqual((again, body), (True, b"item"))
        settle = "SELECT settled,oldest FROM amqp.finish_deliveries(%s,%s,1,false,false,8)"
        with self.assertRaisesRegex(psycopg.Error, "unknown delivery"):
            self.a.execute(settle, (owner, receiver))
        self.assertEqual(self.b.execute(settle, (owner, new_receiver)).fetchone(), (1, None))
        self.assertEqual(self.one("SELECT live_bytes FROM amqp.dispatch"), 0)

    def test_migration_lock_retry(self):
        # Hold the migration lock beyond the first 500 ms statement lock
        # timeout. The next attempt must send the complete transaction again.
        with self.a.transaction():
            self.one("SELECT pg_advisory_xact_lock(1634562416, 1)")
            child = subprocess.Popen([binary, "migrate"], stdout=subprocess.PIPE,
                                     stderr=subprocess.PIPE, env=dict(os.environ, PGDATABASE=self.name))
            self.addCleanup(child.wait, timeout=5)
            self.addCleanup(child.kill)
            self.one("SELECT pg_sleep(0.85)")
        _, error = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 0, error)

    def remove_queue_type_columns(self):
        self.a.execute("""
            DROP TRIGGER record_return ON amqp.outstanding;
            DROP FUNCTION amqp.record_return, amqp.quorum_deadline;
            DROP SEQUENCE amqp.return_order;
            ALTER TABLE amqp.dispatch DROP COLUMN quorum;
            ALTER TABLE amqp.outstanding DROP COLUMN return_order;
        """)

    def test_queue_policy_delivery_limit_model(self):
        # Exercise all suffix layouts, including explicit unlimited and
        # omission on both classic and quorum queues.
        rng = Random(39)
        queues = {}
        for i in range(24):
            quorum = i >= 16
            explicit = [-2, -1, 0, 7][(i//4)%4]
            q = self.one("""SELECT qid FROM amqp.open_queue(%s,true,false,4096,8,1,1,false,false,64,
                p_length=>%s,p_ttl=>%s,p_expires=>%s,p_single=>%s,p_priority=>%s,p_delivery_limit=>%s,
                p_quorum=>%s)""", f"q{i}", 10 if i%2 else -1, 100 if i%3 else -1,
                60000 if i%5 else -1, bool(i&1), 5 if i&2 else 0, explicit, quorum)
            queues[q] = (None if explicit == -2 else explicit, quorum)
        rules = [None, None]
        for _ in range(48):
            op = rng.randrange(2)
            limit = rng.choice([None, -1, 0, 1, 4, 30, 2147483647])
            if limit is None and rules[op] is not None:
                self.one("SELECT amqp.change_queue_policy('/',%s,'r')",bool(op))
            elif limit is not None:
                self.one("""SELECT amqp.change_queue_policy('/',%s,'r','.*',decode('01','hex'),
                          0,retries=>%s)""",bool(op),limit)
            rules[op] = limit
            for q, actual in self.a.execute("SELECT queue_id,delivery_limit FROM amqp.dispatch"):
                explicit, quorum = queues.get(q, (None,False))
                supplied = [x for x in [explicit,*rules] if x is not None]
                expected = min((x for x in supplied if x>=0), default=-1 if supplied else 20 if quorum else None)
                self.assertEqual(actual, expected)

    def test_queue_policy_delivery_lease_and_capacity(self):
        q = self.one("SELECT qid FROM amqp.open_queue('src',true,false,4096,1,1,1,false,false,8)")
        change = """SELECT amqp.change_queue_policy('/',false,'r','.*',decode('01','hex'),
                    0,retries=>0,target=>%s,target_key=>%s)"""
        self.publish(1, [q])
        self.publish(2, [q])
        self.one("SELECT amqp.acquire(%s,1,60000)", q)
        self.claim(queue=q)
        self.one(change, "missing", "first")
        recover = "SELECT amqp.recover_leases(%s,NULL)"
        with self.a.transaction(force_rollback=True):
            self.one(recover, q)
            self.assertEqual(self.one("SELECT count(*) FROM amqp.dead_letters"), 1)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.dead_letters"), 0)
        self.one(recover, q)
        self.one(change, "replacement", None)
        tag = self.claim(queue=q)[0]
        with self.assertRaisesRegex(psycopg.Error, "capacity exhausted"):
            self.one("SELECT amqp.settle(%s,1,1,%s,true)", q,tag)
        self.assertEqual(self.one("SELECT delivery FROM amqp.outstanding WHERE queue_id=%s",q),tag)
        self.one("SELECT amqp.change_queue_policy('/',false,'r')")
        self.assertEqual(self.a.execute("SELECT target,target_key,reason FROM amqp.dead_letters").fetchone(),
                         ("missing",b"first","delivery_limit"))
        self.assertTrue(self.one("SELECT amqp.settle(%s,1,1,%s,true)", q,tag))
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s",q),1)

    def test_queue_policy_delivery_lock_and_trim(self):
        self.publish(1,[self.q])
        change = """SELECT amqp.change_queue_policy('/',true,'r','.*',decode('01','hex'),
                    0,cap=>0,target=>'archive')"""
        with self.a.transaction():
            self.one("SELECT queue_id FROM amqp.dispatch WHERE queue_id=%s FOR UPDATE", self.q)
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute(change)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.queue_policies"),0)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.dead_sources"),0)
        self.one(change)
        self.assertEqual(self.a.execute("SELECT target,target_key,reason FROM amqp.dead_letters").fetchone(),
                         ("archive",None,"maxlen"))

    def test_queue_policy_byte_initialization(self):
        ranked = self.one("""SELECT qid FROM amqp.open_queue('ranked',true,false,100000,8,1,1,
                           false,false,8,p_priority=>5)""")
        pending = []
        for q in (self.q, ranked):
            self.one("SELECT amqp.acquire(%s,1,60000)", q)
        for seq, (body, level) in enumerate([(b"ab",1), (b"ccccc",3), (b"ddd",0)], 1):
            self.assertTrue(self.one("""SELECT amqp.publish(%s,%s,%s::bigint[],'','',%s,%s,
                                      p_priority=>%s)""", self.pub, seq, [self.q,ranked],
                                      bytes([8,0,level]), body, level))
        for q in (self.q, ranked):
            first = self.claim(queue=q)[0]
            pending.append(self.claim(queue=q)[0])
            self.one("SELECT amqp.settle(%s,1,1,%s,true)", q,first)
        self.assertTrue(self.one("SELECT amqp.publish(%s,4,%s::bigint[],'','','','1234',p_priority=>5)",
                                 self.pub, [self.q,ranked]))
        # Simulate pre-38 queues with no byte limit and a pre-10 FIFO claim.
        self.a.execute("UPDATE amqp.dispatch SET ready_bytes=NULL")
        self.a.execute("UPDATE amqp.outstanding SET body_bytes=0 WHERE queue_id=%s", (self.q,))
        change = """SELECT amqp.change_queue_policy('/',false,'bytes','.*',decode('01','hex'),
                    0,NULL,true,NULL,NULL,12)"""
        snapshot = "SELECT ready,ready_bytes,max_bytes,leased FROM amqp.dispatch ORDER BY queue_id"
        with self.a.transaction(force_rollback=True):
            self.one(change)
            self.assertEqual(self.a.execute(snapshot).fetchall(), [(3,9,12,1), (3,12,12,1)])
        self.assertEqual(self.a.execute(snapshot).fetchall(), [(3,None,None,1)]*2)
        self.one(change)
        self.assertFalse(self.publish(5, [self.q,ranked], b"a"))
        self.assertEqual(self.a.execute(snapshot).fetchall(), [(4,10,12,1), (3,12,12,1)])
        for q, tag in zip((self.q,ranked), pending):
            self.one("SELECT amqp.settle(%s,1,1,%s,true)", q,tag)
        self.assertEqual(self.a.execute(snapshot).fetchall(), [(5,15,12,0), (4,14,12,0)])
        self.one("SELECT amqp.change_queue_policy('/',false,'bytes')")
        self.assertEqual(self.a.execute(snapshot).fetchall(), [(5,15,None,0), (4,14,None,0)])
        for name in ("orders", "ranked"):
            self.one("SELECT code FROM amqp.clear_queue(%s,false,false,false)", name)
        self.assertEqual(self.a.execute(snapshot).fetchall(), [(0,0,None,0)]*2)

    def test_queue_policy_byte_budget(self):
        change = """SELECT amqp.change_queue_policy('/',false,'bytes','.*',decode('01','hex'),
                    0,NULL,false,NULL,NULL,%s)"""
        with self.a.transaction(force_rollback=True):
            # Two log partitions. Force an unknown pre-38 counter and
            # verify the largest supported initialization exactly.
            self.a.execute("""INSERT INTO amqp.messages
                (seq,queue_id,publisher,publish_seq,exchange_name,routing_key,properties,body)
                SELECT i,%s,%s,i,'','', 'head','body' FROM generate_series(3,65538) i""",
                (self.q,self.pub))
            self.a.execute("""UPDATE amqp.dispatch SET byte_limit=1048576,
                           ready_bytes=NULL,ready=65536,live_bytes=524288""")
            self.one(change, 262144)
            self.assertEqual(self.one("SELECT ready_bytes FROM amqp.dispatch"), 262144)
        with self.a.transaction(force_rollback=True):
            self.a.execute("UPDATE amqp.dispatch SET ready=65537,ready_bytes=NULL")
            with self.assertRaisesRegex(psycopg.Error, "initialization budget"):
                with self.a.transaction():
                    self.one(change, 500)
        other = self.queue("large",size=5000)
        self.publish(1, [self.q], b"keep")
        with self.a.transaction():
            for seq in range(2, 259):
                self.publish(seq, [other], b"x")
        with self.assertRaisesRegex(psycopg.Error, "eviction budget"):
            self.one(change, 0)
        snapshot = "SELECT ready,ready_bytes,max_bytes FROM amqp.dispatch ORDER BY queue_id"
        self.assertEqual(self.a.execute(snapshot).fetchall(), [(1,4,None), (257,257,None)])
        self.assertEqual(self.one("SELECT count(*) FROM amqp.queue_policies"), 0)
        self.one(change, 1)
        self.assertEqual(self.a.execute(snapshot).fetchall(), [(0,0,1), (1,1,1)])

    def test_queue_policy_byte_model(self):
        rng = Random(38)
        q = self.queue("model",size=100000,leased=256)
        self.one("SELECT amqp.acquire(%s,1,60000)", q)
        change = """SELECT amqp.change_queue_policy('/',true,'bytes','.*',decode('01','hex'),
                    0,NULL,%s,NULL,NULL,%s)"""
        ready, leased = {}, {}
        limit, reject, seq = None, False, 0
        for _ in range(300):
            action = rng.randrange(6)
            if action == 0:
                limit, reject = rng.randrange(80), bool(rng.randrange(2))
                self.one(change, reject, limit)
            elif action == 1 and limit is not None:
                self.one("SELECT amqp.change_queue_policy('/',true,'bytes')")
                limit, reject = None, False
            elif action == 2 and ready:
                key = min(ready)
                tag, _, _, actual = self.claim(queue=q)
                self.assertEqual(actual, ready.pop(key))
                leased[tag] = (key, actual)
            elif action == 3 and leased:
                tag = rng.choice(list(leased))
                key, body = leased.pop(tag)
                requeue = bool(rng.randrange(2))
                self.one("SELECT amqp.settle(%s,1,1,%s,%s)", q,tag,requeue)
                if requeue:
                    ready[key] = body
            else:
                seq += 1
                body = rng.randbytes(rng.randrange(20))
                accepted = not reject or sum(map(len, ready.values()))+len(body) <= limit
                self.assertEqual(self.publish(seq, [q], body), accepted)
                if accepted:
                    ready[seq] = body
            if limit is not None and not reject:
                while ready and sum(map(len, ready.values())) > limit:
                    ready.pop(min(ready))
            self.assertEqual(self.a.execute("""SELECT ready,ready_bytes,leased,max_bytes
                FROM amqp.dispatch WHERE queue_id=%s""", (q,)).fetchone(),
                (len(ready),sum(map(len,ready.values())),len(leased),limit))

    def test_queue_policy_idle_periods(self):
        declare = """SELECT qid FROM amqp.open_queue('idle',true,false,4096,8,1,1,false,false,8,
                     p_expires=>90000,p_priority=>2,p_single=>true,p_delivery_limit=>3)"""
        q = self.one(declare)
        change = """SELECT amqp.change_queue_policy('/',false,'time','.*',decode('01','hex'),
                    0,NULL,NULL,%s,%s)"""
        read = "SELECT idle_ms,idle_until,policy_timeout FROM amqp.queues WHERE id=%s"
        def state():
            return self.a.execute(read, (q,)).fetchone()
        _, start, _ = state()
        self.one(change, 30000, 50)
        length, first, timeout = state()
        self.assertEqual((length, (start-first).total_seconds(), timeout), (30000, 60, 50))
        self.one(change, 30000, 60)
        self.assertEqual(state(), (30000, first, 60))
        with self.a.transaction(force_rollback=True):
            self.one(change, 5000, None)
            self.assertEqual((first-state()[1]).total_seconds(), 25)
        self.assertEqual(state(), (30000, first, 60))
        self.assertEqual(self.one(declare), q)
        self.assertGreater(state()[1], first)
        self.assertEqual(state()[0], 30000)
        self.assertEqual(self.one("SELECT amqp.subscribe('idle',1,1,1,1)"), 0)
        self.one(change, 20000, None)
        self.assertEqual(state(), (20000, None, None))
        self.one("SELECT amqp.change_queue_policy('/',false,'time')")
        self.assertEqual(state(), (90000, None, None))
        self.one("SELECT amqp.unsubscribe(1,1,NULL,NULL,1)")
        self.assertIsNotNone(state()[1])
        self.assertEqual(self.one("SELECT count(*) FROM amqp.queues WHERE idle_until IS NOT NULL"), 1)

    def test_queue_policy_timeout_per_claim(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('explicit',true,false,4096,8,1,1,
                      false,false,8,p_timeout=>3000)""")
        for seq in range(1, 5):
            self.publish(seq, [q, self.q])
        change = """SELECT amqp.change_queue_policy('/',%s,'time','.*',decode('01','hex'),
                    0,NULL,NULL,NULL,%s)"""
        pull = "SELECT receiver,timeout_ms FROM amqp.pull(%s,1,%s,%s,false,4096,4096,99,NULL,5000)"
        self.one(change, False, 120000)
        receiver, ms = self.a.execute(pull, ("orders", 0, 1)).fetchone()
        self.assertEqual(ms, 120000)
        self.assertEqual(self.a.execute(pull, ("explicit", receiver, 2)).fetchone(), (receiver, 3000))
        self.one(change, True, 200)
        self.assertEqual(self.a.execute(pull, ("explicit", receiver, 3)).fetchone(), (receiver, 200))
        self.one("SELECT amqp.change_queue_policy('/',true,'time')")
        self.one("SELECT amqp.change_queue_policy('/',false,'time')")
        self.assertEqual(self.a.execute(pull, ("orders", receiver, 4)).fetchone(), (receiver, 5000))
        self.assertEqual(self.a.execute("""
            SELECT tag,deadline_ns FROM amqp.outstanding ORDER BY tag
        """).fetchall(), [(1,120000000099),(2,3000000099),(3,200000099),(4,5000000099)])
        self.assertEqual(self.a.execute("SELECT * FROM amqp.finish_deliveries(1,%s,1,false,false,8)",
                                        (receiver,)).fetchone(), (1, 200000099, 3))

    def test_queue_policy_timer_limits(self):
        change = """SELECT amqp.change_queue_policy('/',false,'time','.*',decode('01','hex'),
                    0,NULL,NULL,%s,%s)"""
        for expiry, timeout in [(None,None), (0,None), (1<<53,None), (None,0), (None,1<<32)]:
            with self.assertRaises(psycopg.errors.CheckViolation):
                self.one(change, expiry, timeout)
        self.one(change, (1<<53)-1, (1<<32)-1)
        self.assertEqual(self.one("SELECT idle_ms FROM amqp.queues"), (1<<53)-1)
        self.one(change, None, (1<<32)-1)
        self.assertIsNone(self.one("SELECT idle_until FROM amqp.queues"))
        with self.a.transaction():
            self.assertEqual(self.one("SELECT amqp.subscribe('orders',1,1,1,1)"), 0)
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute(change, (1000, None))
        self.one(change, 1000, None)
        self.assertIsNone(self.one("SELECT idle_until FROM amqp.queues"))
        self.one("SELECT amqp.unsubscribe(1,1,NULL,NULL,1)")
        self.assertIsNotNone(self.one("SELECT idle_until FROM amqp.queues"))

    def test_queue_policy_upgrade_and_serialization(self):
        q = self.one("""SELECT qid FROM amqp.open_queue('prior',true,false,4096,8,1,1,
                      false,false,8,p_length=>4,p_overflow=>1)""")
        self.publish(1, [q])
        self.a.execute("""
            DROP TABLE amqp.queue_policies CASCADE;
            UPDATE amqp.schema_version SET version=34
        """)
        self.migrate()
        self.migrate()
        statement = """SELECT amqp.change_queue_policy('/',false,'first','.*',
                       decode('01','hex'),1,2,false)"""
        with self.a.transaction():
            self.one(statement)
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute("""SELECT * FROM amqp.open_queue('race',true,false,4096,8,1,1,
                               false,false,8)""")
        info = "SELECT max_length,reject_publish,ready FROM amqp.dispatch WHERE queue_id=%s"
        self.assertEqual(self.a.execute(info, (q,)).fetchone(), (2, True, 1))
        self.one("SELECT amqp.change_queue_policy('/',false,'first')")
        self.assertEqual(self.a.execute(info, (q,)).fetchone(), (4, True, 1))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.queues WHERE name='race'"), 0)

    def test_queue_policy_bounds(self):
        self.a.execute("""SELECT amqp.change_queue_policy('/',false,i::text,'.*',
                          decode('01','hex'),i,i,false) FROM generate_series(1,64) i""")
        with self.assertRaisesRegex(psycopg.Error, "policy limit"):
            self.one("""SELECT amqp.change_queue_policy('/',true,'65','.*',
                        decode('01','hex'),1,0,true)""")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.queue_policies"), 64)
        self.assertEqual(self.one("SELECT max_length FROM amqp.dispatch WHERE queue_id=%s",self.q), 64)
        self.one("""SELECT amqp.change_queue_policy('/',false,'64','.*',
                    decode('01','hex'),-1,0,true)""")
        self.assertEqual(self.one("SELECT max_length FROM amqp.dispatch WHERE queue_id=%s",self.q), 63)

    def test_queue_policy_matcher(self):
        import re
        rng = Random(35)
        subjects = ["", "a"*255, "a"*254+"b", "orders", "π.42", "𐍈", "é"]
        subjects.extend("".join(rng.choices("πéa.0123bx", k=rng.randrange(90))) for _ in range(256))
        for pattern in [".*", "^orders$", "^π[.][0-9]+$", "(a|aa)+b$", "é|𐍈", "^a.*a$", "b", "[0-3]+$"]:
            subprocess.run([binary, "set-policy", "/", "pattern", pattern, "1", "3", "-"],
                           check=True, capture_output=True, timeout=15, env=dict(os.environ, PGDATABASE=self.name))
            program = self.one("SELECT program FROM amqp.queue_policies")
            matched = self.a.execute("""SELECT amqp.policy_matches(%s,convert_to(n,'UTF8'))
                                        FROM unnest(%s::text[]) n""", (program, subjects)).fetchall()
            # Bound the independent backtracking oracle on the adversarial case.
            reference = "a+b$" if pattern == "(a|aa)+b$" else pattern
            self.assertEqual([x[0] for x in matched], [bool(re.search(reference, n)) for n in subjects])
        damaged = [b"", b"\x02", b"\x03", b"\x02\x00"+bytes(258), bytes(4097)]
        for _ in range(512):
            data = bytearray(program)
            data[rng.randrange(len(data))] ^= rng.randrange(1, 256)
            damaged.extend([bytes(data), rng.randbytes(rng.randrange(4097))])
        for (valid, result) in self.a.execute("""
            SELECT amqp.valid_policy(p),
                CASE WHEN amqp.valid_policy(p) THEN amqp.policy_matches(p, %s) END
            FROM unnest(%s::bytea[]) p
        """, (bytes(range(255)), damaged)):
            self.assertEqual(valid, result is not None)
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.a.execute("UPDATE amqp.queue_policies SET program='invalid'")
        with self.assertRaisesRegex(psycopg.Error, "too large"):
            self.one("SELECT amqp.policy_matches(%s,%s)", program, bytes(256))

    def test_queue_metadata_upgrade_and_rollback(self):
        self.publish(1, [self.q])
        self.a.execute("""
            ALTER TABLE amqp.queues DROP COLUMN metadata;
            ALTER TABLE amqp.schema_version DROP COLUMN broker_id;
            UPDATE amqp.schema_version SET version=33
        """)
        self.migrate()
        identity = self.one("SELECT broker_id FROM amqp.schema_version")
        self.migrate()
        self.assertEqual(identity, self.one("SELECT broker_id FROM amqp.schema_version"))
        self.assertEqual(self.one("SELECT metadata FROM amqp.queues WHERE id=%s", self.q), b"")
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s", self.q), 1)
        statement = """SELECT qid FROM amqp.open_queue('meta',true,false,4096,8,1,1,
                       false,false,8,p_metadata=>%s)"""
        with self.assertRaisesRegex(psycopg.Error, "invalid queue metadata"):
            self.one(statement, b"a"*257)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.queues WHERE name='meta'"), 0)
        qid = self.one(statement, b"\x01kt\x01")
        with self.assertRaisesRegex(psycopg.Error, "queue declaration mismatch"):
            self.one(statement, b"\x01kt\x00")
        self.assertEqual(self.one("SELECT metadata FROM amqp.queues WHERE id=%s", qid), b"\x01kt\x01")

    def test_route_snapshot_direct_keys_before_limit(self):
        source = self.one("SELECT id FROM amqp.exchanges WHERE name='amq.direct'")
        self.a.execute("""
            INSERT INTO amqp.bindings(vhost,source,target_queue,routing_key)
            SELECT %s,%s,%s,int4send(i) FROM generate_series(1,16384) i
        """, (self.host, source, self.q))
        self.a.execute("ANALYZE amqp.bindings")
        # A nonempty predicate on an unrelated key must not poison this route.
        self.a.execute("""UPDATE amqp.bindings SET arguments='x'
            WHERE source=%s AND routing_key=int4send(5)""", (source,))

        def edges(keys, cap):
            return self.one("SELECT edges FROM amqp.route_snapshot('amq.direct',%s::bytea[],%s,0)",
                            [i.to_bytes(4, "big") for i in keys], cap)

        prefix = self.q.to_bytes(8, "big") + b"\x00\x04"
        for keys in ([], [0], [1], [16384], [2, 2, 16385], list(range(16368, 16385))):
            data = edges(keys, 17)
            actual = sorted(data[i:i+14] for i in range(0, len(data), 14))
            expected = [prefix + i.to_bytes(4, "big") for i in sorted(set(keys)) if 1 <= i <= 16384]
            self.assertEqual(actual, expected)
        # Warm plan. Count buffer accesses so a scan over all 16,384
        # unrelated bindings is visible even on a fast PostgreSQL server.
        plan = self.one("""EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
            SELECT * FROM amqp.route_snapshot('amq.direct',ARRAY[int4send(16384)],17,0)""")[0]["Plan"]
        self.assertLessEqual(plan["Shared Hit Blocks"] + plan["Shared Read Blocks"], 96)
        self.assertEqual(edges([5], 1), bytes(10))
        self.assertEqual(len(edges([1, 2, 3, 4], 2)), 3 * 14)
        with self.assertRaises(psycopg.errors.RaiseException):
            edges([1], -1)

    def test_route_snapshot_upgrade(self):
        self.one("SELECT amqp.topology('declare','main','direct','','',2,100,100,'backup')")
        self.one("SELECT amqp.topology('bind','main','','orders','k',0,100,100)")
        self.a.execute("""
            DROP FUNCTION amqp.route_snapshot;
            UPDATE amqp.schema_version SET version=64;
            ALTER TABLE amqp.schema_version ADD CONSTRAINT stop_upgrade CHECK (version<65)
        """)
        self.assertIn(b"stop_upgrade", self.migrate(success=False))
        self.assertIsNone(self.one("SELECT to_regproc('amqp.route_snapshot')"))
        self.a.execute("ALTER TABLE amqp.schema_version DROP CONSTRAINT stop_upgrade")
        self.migrate()
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)

        def lookup(name="main", keys=(b"k",), downstream=0):
            return self.a.execute("SELECT * FROM amqp.route_snapshot(%s,%s::bytea[],100,%s)",
                                  (name, list(keys), downstream)).fetchone()

        edge = self.q.to_bytes(8, "big") + b"\x00\x01k"
        root, rev, kind, internal, alt, data = lookup()
        self.assertEqual((kind, internal, alt, data), ("direct", False, 0, edge))
        self.assertEqual(lookup(keys=(b"other",))[-1], b"")
        self.assertEqual(lookup("missing", (b"other", b"k"), root)[-1], edge)
        self.assertEqual(lookup("missing"), (0, 0, "", False, 0, b""))
        self.assertEqual(self.b.execute(
            "SELECT amqp.topology('declare','backup','fanout','','',2,100,100)").fetchone(), (0,))
        backup = lookup("backup")[0]
        self.assertGreater(backup, 0)
        self.assertEqual(lookup()[4], backup)
        with self.b.transaction():
            self.b.execute("SELECT amqp.topology('unbind','main','','orders','k',0,100,100)")
            self.assertEqual(lookup()[-1], edge)
        self.assertGreater(lookup()[1], rev)
        self.assertEqual(lookup()[-1], b"")
        self.one("SELECT set_config('amqp.vhost_id',amqp.create_vhost('other')::text,false)")
        self.assertEqual(lookup()[0], 0)
        self.assertEqual(lookup(downstream=root)[0], 0)
        self.assertEqual(lookup("amq.direct")[2], "direct")

    def test_exchange_upgrade_preserves_alternate_and_bindings(self):
        declare = "SELECT amqp.topology('declare','main','direct','','',2,100,100,'backup')"
        self.assertEqual(self.one(declare), 0)
        self.assertEqual(self.one("SELECT amqp.topology('bind','main','','orders','k',0,100,100)"), 0)
        before = self.a.execute("SELECT id, revision FROM amqp.exchanges WHERE name='main'").fetchone()
        self.a.execute("""
            ALTER TABLE amqp.exchanges DROP COLUMN metadata;
            UPDATE amqp.schema_version SET version=32
        """)
        self.migrate()
        self.migrate()
        self.assertEqual(self.one(declare), 0)
        self.assertEqual(self.a.execute("""
            SELECT e.id, e.revision, e.arguments, e.metadata, b.target_queue
            FROM amqp.exchanges e JOIN amqp.bindings b ON b.source=e.id
            WHERE e.name='main' AND b.routing_key='k'
        """).fetchone(), (*before, b"backup", b"", self.q))
        self.assertEqual(self.one("SELECT amqp.topology('declare','rpc','x-local-random','','',2,100,100)"), 0)

    def test_quorum_upgrade_preserves_classic_returns(self):
        # A classic queue can have exactly the same number of levels as quorum.
        q = self.one("""SELECT qid FROM amqp.open_queue('ranked',true,false,4096,8,1,1,
                      false,false,8,p_priority=>31)""")
        self.publish(1, [q])
        epoch = self.one("SELECT amqp.acquire(%s,1,60000)", q)
        tag = self.claim(queue=q, epoch=epoch)[0]
        self.assertTrue(self.one("SELECT amqp.settle(%s,1,%s,%s,true)", q, epoch, tag))
        self.remove_queue_type_columns()
        self.a.execute("UPDATE amqp.schema_version SET version=31")
        self.migrate()
        self.assertFalse(self.one("SELECT quorum FROM amqp.dispatch WHERE queue_id=%s", q))
        self.assertEqual(self.claim(queue=q, epoch=epoch, auto=True)[1:], (True, 0, b"item"))
        with self.assertRaisesRegex(psycopg.Error, "queue type mismatch"):
            self.one("""SELECT qid FROM amqp.open_queue('ranked',true,false,4096,8,1,1,
                      false,false,8,p_quorum=>true)""")

    def test_upgrade_v1_with_pending_message(self):
        self.publish(1, [self.q])
        # Restore the v1 shape in this isolated test database.
        self.remove_modified_annotations()
        self.a.execute("DROP TABLE amqp.link_exclusions; DROP FUNCTION amqp.finish_scoped")
        self.remove_queue_type_columns()
        self.a.execute("""
            DROP TABLE amqp.durable_sources, amqp.durable_targets;
            DROP FUNCTION amqp.tx_publish;
            DROP TRIGGER reply_segment ON amqp.segments;
            DROP FUNCTION amqp.reply_segment, amqp.offer_replies, amqp.take_reply, amqp.unsubscribe_queue;
            DROP TABLE amqp.reply_slots, amqp.reply_log;
            DROP FUNCTION amqp.renew_dispatch;
            DROP INDEX amqp.renewal_order;
            ALTER TABLE amqp.queues DROP COLUMN consumer_timeout;
            ALTER TABLE amqp.outstanding DROP COLUMN deadline_ns;
            DROP FUNCTION amqp.forward_letter, amqp.stage_letter;
            DROP FUNCTION amqp.claim_letter;
            DROP TABLE amqp.dead_letters, amqp.dead_sources;
            ALTER TABLE amqp.dispatch DROP COLUMN has_dlx, DROP COLUMN reject_dlx;
            ALTER TABLE amqp.messages DROP COLUMN death_path;
            DROP FUNCTION amqp.recover_leases, amqp.settle;
            ALTER TABLE amqp.dispatch DROP COLUMN delivery_limit;
            ALTER TABLE amqp.outstanding DROP COLUMN returns, DROP COLUMN failures;
            DROP TRIGGER priority_append ON amqp.dispatch;
            DROP FUNCTION amqp.priority_append, amqp.priority_head, amqp.advance_priority;
            ALTER TABLE amqp.dispatch DROP COLUMN priority_heads, DROP COLUMN priority_cutoff;
            ALTER TABLE amqp.messages DROP COLUMN priority;
            ALTER TABLE amqp.outstanding DROP COLUMN priority;
            DROP INDEX amqp.alternate_sources;
            DROP SEQUENCE amqp.consumer_turn;
            DROP FUNCTION amqp.expire_queue;
            ALTER TABLE amqp.queues DROP COLUMN single_active, DROP COLUMN idle_until, DROP COLUMN idle_ms;
            DROP TRIGGER update_stream_expiry ON amqp.dispatch;
            DROP TABLE amqp.stream_policies;
            DROP TRIGGER update_head_expiry ON amqp.dispatch;
            DROP FUNCTION amqp.update_head_expiry, amqp.expire_ready, amqp.sweep_expired, amqp.publish, amqp.claim;
            ALTER TABLE amqp.dispatch DROP COLUMN message_ttl, DROP COLUMN has_expiry, DROP COLUMN head_expires;
            ALTER TABLE amqp.messages DROP COLUMN expires_at, DROP COLUMN absolute_ms;
            DROP TRIGGER trim_ready ON amqp.dispatch;
            DROP FUNCTION amqp.trim_ready;
            ALTER TABLE amqp.dispatch DROP COLUMN max_length, DROP COLUMN max_bytes,
                DROP COLUMN ready_bytes, DROP COLUMN reject_publish;
            ALTER TABLE amqp.outstanding DROP COLUMN body_bytes;
            ALTER TABLE amqp.bindings DROP CONSTRAINT binding_arguments_size;
            DROP FUNCTION amqp.publish_graph;
            DROP INDEX amqp.binding_destination;
            DROP FUNCTION amqp.release_exclusive, amqp.open_queue, amqp.queue_access;
            ALTER TABLE amqp.queues DROP COLUMN exclusive_owner, DROP COLUMN exclusive_client, DROP COLUMN exclusive_until;
            DROP FUNCTION amqp.unsubscribe;
            DROP FUNCTION amqp.maintain_segments;
            DROP INDEX amqp.segments_end;
            DROP FUNCTION amqp.clear_queue;
            DROP FUNCTION amqp.subscription_queue;
            DROP FUNCTION amqp.subscribe;
            DROP TABLE amqp.subscriptions, amqp.retired;
            DROP INDEX amqp.bindings_queue;
            DROP FUNCTION amqp.topology;
            DROP FUNCTION amqp.publish_named;
            DROP INDEX amqp.binding_source;
            ALTER TABLE amqp.exchanges DROP COLUMN revision;
            DROP FUNCTION amqp.pull;
            DROP FUNCTION amqp.reject_one;
            DROP FUNCTION amqp.finish_deliveries(bigint,bigint,bigint,boolean,boolean,bigint,boolean),
                amqp.finish_deliveries(bigint,bigint,bigint,boolean,boolean,bigint,boolean,bigint[]);
            ALTER TABLE amqp.outstanding DROP COLUMN receiver, DROP COLUMN tag,
                DROP COLUMN issued_ns, DROP COLUMN expires;
            DROP TABLE amqp.vhost_access, amqp.users;
            DROP FUNCTION amqp.valid_user_tags(text[]);
            DROP FUNCTION amqp.topic_program(jsonb);
            DROP FUNCTION amqp.rotate_permissions();
            DROP FUNCTION amqp.rotate_grants();
            UPDATE amqp.schema_version SET version=1
        """)
        self.migrate()
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 76)
        self.assertEqual(self.one(
            "SELECT body FROM amqp.pull('orders',1,0,1,true,1000,4096,0)"), b"item")

    def test_graph_downstream_revision_and_recreation(self):
        for name in ("root", "branch"):
            self.assertEqual(self.one("SELECT amqp.topology('declare',%s,'fanout','','',0,100,100)", name), 0)
        self.assertEqual(self.one("SELECT amqp.topology('link','root','','branch','',0,100,100)"), 0)
        def snapshot():
            return [value for row in self.a.execute("""
                SELECT id,revision FROM amqp.exchanges WHERE name IN ('root','branch') ORDER BY id
            """) for value in row]
        before = snapshot()
        self.b.execute("SELECT amqp.topology('bind','branch','','orders','',0,100,100)")
        after = snapshot()
        self.assertEqual(before[:2], after[:2])
        statement = """SELECT amqp.publish_graph(%s,1,ARRAY[%s,%s]::bigint[],%s::bigint[],
                       'root','job','', 'payload')"""
        with self.assertRaisesRegex(psycopg.Error, "stale routing snapshot"):
            self.one(statement, self.pub, self.q, self.q, before)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.messages"), 0)
        self.assertTrue(self.one(statement, self.pub, self.q, self.q, after))
        self.assertEqual(self.one("SELECT count(*) FROM amqp.messages"), 1)
        self.b.execute("SELECT amqp.topology('delete','branch','','','',0,100,100)")
        self.b.execute("SELECT amqp.topology('declare','branch','fanout','','',0,100,100)")
        self.assertNotEqual(snapshot()[1], after[1])
        self.assertNotEqual(snapshot()[2], after[2])
        with self.assertRaisesRegex(psycopg.Error, "stale routing snapshot"):
            self.one(statement, self.pub, self.q, self.q, after)

    def test_exchange_policy_snapshot(self):
        declare = "SELECT amqp.topology('declare',%s,'direct','','',2,100,100)"
        self.assertEqual(self.one(declare, "events"), 0)
        source, rev = self.a.execute("SELECT id,revision FROM amqp.exchanges WHERE name='events'").fetchone()
        apply = """SELECT amqp.change_exchange_policy('/',false,'base','.*',decode('01','hex'),1,%s)"""
        snapshot = "SELECT amqp.publish_graph(%s,1,'{}',%s::bigint[],'events','job','','msg')"
        with self.a.transaction():
            self.one(apply, "late")
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute(declare, ("late",))
        with self.assertRaisesRegex(psycopg.Error, "stale routing snapshot"):
            self.one(snapshot, self.pub, [source, rev])
        self.assertIsNone(self.one("SELECT policy_alternate FROM amqp.exchanges WHERE name=''"))
        self.one(apply, "late")
        revision = "SELECT revision FROM amqp.exchanges WHERE id=%s"
        self.assertEqual(self.one(revision, source), rev+1)
        self.assertEqual(self.one(declare, "late"), 0)
        self.assertEqual(self.one(revision, source), rev+2)
        with self.assertRaisesRegex(psycopg.Error, "stale routing snapshot"):
            self.one(snapshot, self.pub, [source, rev+1])
        self.one("SELECT amqp.change_exchange_policy('/',false,'base')")
        with self.assertRaisesRegex(psycopg.Error, "stale routing snapshot"):
            self.one(snapshot, self.pub, [source, rev+2])
        self.assertTrue(self.one(snapshot, self.pub, [source, rev+3]))

    def test_exchange_policy_capacity_and_atomicity(self):
        self.a.execute("""SELECT amqp.change_exchange_policy('/',false,i::text,'.*',
                          decode('01','hex'),i,'target'||i) FROM generate_series(1,64) i""")
        with self.assertRaisesRegex(psycopg.Error, "exchange policy limit"):
            self.one("""SELECT amqp.change_exchange_policy('/',true,'65','.*',
                        decode('01','hex'),1,'extra')""")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.exchange_policies"), 64)
        self.assertEqual(self.one("SELECT policy_alternate FROM amqp.exchanges WHERE name='amq.topic'"),
                         b"target64")
        self.a.execute("UPDATE amqp.exchanges SET revision=9223372036854775807 WHERE name='amq.topic'")
        with self.assertRaises(psycopg.errors.NumericValueOutOfRange):
            self.one("SELECT amqp.change_exchange_policy('/',false,'64')")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.exchange_policies"), 64)
        self.assertEqual(self.one("SELECT DISTINCT policy_alternate FROM amqp.exchanges WHERE name<>''"),
                         b"target64")
        self.assertEqual(self.one("SELECT count(DISTINCT policy_alternate) FROM amqp.exchanges"), 1)

    def test_alternate_stale_snapshot(self):
        self.assertEqual(self.one("SELECT amqp.topology('declare','main','direct','','',2,100,100,'backup')"), 0)
        source, rev = self.a.execute("SELECT id, revision FROM amqp.exchanges WHERE name='main'").fetchone()
        self.assertEqual(self.b.execute(
            "SELECT amqp.topology('declare','backup','fanout','','',2,100,100)").fetchone(), (0,))
        statement = """SELECT amqp.publish_graph(%s,1,'{}',%s::bigint[],'main','job','','msg')"""
        with self.assertRaisesRegex(psycopg.Error, "stale routing snapshot"):
            self.one(statement, self.pub, [source, rev])
        dest, version = self.a.execute("SELECT id,revision FROM amqp.exchanges WHERE name='backup'").fetchone()
        self.assertEqual(self.one("SELECT revision FROM amqp.exchanges WHERE id=%s", source), rev+1)
        self.b.execute("SELECT amqp.topology('delete','backup','','','',0,100,100)")
        with self.assertRaisesRegex(psycopg.Error, "stale routing snapshot"):
            self.one(statement, self.pub, [source, rev+1, dest, version])
        self.assertTrue(self.one(statement, self.pub, [source, rev+1]))

    def test_route_revision_fences_stale_snapshot(self):
        source, revision = self.a.execute(
            "SELECT id,revision FROM amqp.exchanges WHERE name='amq.topic'").fetchone()
        self.assertEqual(self.b.execute(
            "SELECT amqp.topology('bind','amq.topic','','orders','#',0,100,100)"
        ).fetchone(), (0,))
        statement = """SELECT amqp.publish_named(%s,1,ARRAY[%s]::bigint[],%s,%s,
                       'amq.topic','job','', 'payload')"""
        with self.assertRaisesRegex(psycopg.Error, "stale routing snapshot"):
            self.one(statement, self.pub, self.q, source, revision)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.messages"), 0)
        self.assertTrue(self.one(statement, self.pub, self.q, source, revision + 1))

    def connection_account(self):
        uid = self.one("""INSERT INTO amqp.users(username,salt,verifier)
            VALUES ('lease',decode(repeat('00',16),'hex'),decode(repeat('ab',32),'hex'))
            RETURNING id""")
        rev = self.one("""INSERT INTO amqp.vhost_access(account,vhost)
            VALUES(%s,%s) RETURNING revision""", uid, self.host)
        return uid, rev

    def test_vhost_channel_limit_upgrade_and_expiry(self):
        uid, rev = self.connection_account()
        for token in (1, 2):
            self.assertTrue(self.one("SELECT amqp.admit_connection(1,%s,%s,%s)", token, uid, rev))
            for _ in range(token):
                self.assertEqual(self.one("SELECT amqp.change_channels(1,%s,true)", token), 1)
        self.a.execute("""
            UPDATE amqp.connection_leases SET expires='-infinity' WHERE client=2;
            ALTER TABLE amqp.vhosts DROP COLUMN channel_count,DROP COLUMN max_channels;
            UPDATE amqp.schema_version SET version=65;
            ALTER TABLE amqp.schema_version ADD CONSTRAINT stop_upgrade CHECK (version<66)
        """)
        self.assertIn(b"stop_upgrade", self.migrate(success=False))
        self.assertEqual(self.one("SELECT version FROM amqp.schema_version"), 65)
        with self.assertRaises(psycopg.errors.UndefinedColumn):
            self.one("SELECT channel_count FROM amqp.vhosts")
        self.a.execute("ALTER TABLE amqp.schema_version DROP CONSTRAINT stop_upgrade")
        self.migrate()
        self.migrate()
        self.assertEqual(self.a.execute("SELECT channel_count,max_channels FROM amqp.vhosts").fetchone(),
                         (3, None))
        self.a.execute("UPDATE amqp.vhosts SET max_channels=2")
        self.assertEqual(self.one("SELECT amqp.change_channels(1,1,true)"), 0)
        self.assertEqual(self.one("SELECT amqp.release_connections(NULL,NULL)"), 1)
        self.assertEqual(self.one("SELECT channel_count FROM amqp.vhosts"), 1)
        self.assertEqual(self.one("SELECT amqp.change_channels(1,1,true)"), 1)
        self.assertEqual(self.one("SELECT amqp.release_connections(1,1)"), 1)
        self.assertEqual(self.one("SELECT amqp.release_connections(1,1)"), 0)
        self.assertEqual(self.one("SELECT channel_count FROM amqp.vhosts"), 0)
        self.assertEqual(self.one("SELECT channel_count FROM amqp.users"), 0)

    def test_vhost_channel_limit_contention(self):
        uid, rev = self.connection_account()
        other = self.one("""INSERT INTO amqp.users(username,salt,verifier)
            SELECT 'other',salt,verifier FROM amqp.users RETURNING id""")
        revision = self.one("INSERT INTO amqp.vhost_access(account,vhost) VALUES(%s,%s) RETURNING revision",
                            other, self.host)
        self.assertTrue(self.one("SELECT amqp.admit_connection(1,1,%s,%s)", uid, rev))
        self.assertTrue(self.one("SELECT amqp.admit_connection(2,1,%s,%s)", other, revision))
        self.a.execute("UPDATE amqp.vhosts SET max_channels=1")
        with self.a.transaction():
            self.assertEqual(self.one("SELECT amqp.change_channels(1,1,true)"), 1)
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute("SELECT amqp.change_channels(2,1,true)")
        self.assertEqual(self.b.execute("SELECT amqp.change_channels(2,1,true)").fetchone(), (0,))
        self.assertEqual(self.one("SELECT channel_count FROM amqp.users WHERE id=%s", other), 0)
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one("SELECT amqp.change_channels(1,1,false)"), 1)
            self.assertEqual(self.one("SELECT amqp.change_channels(2,1,true)"), 1)
        self.assertEqual(self.one("SELECT channels FROM amqp.connection_leases WHERE owner_id=1"), 1)
        self.assertEqual(self.one("SELECT channel_count FROM amqp.vhosts"), 1)
        self.assertEqual(self.one("SELECT amqp.release_connections(1,1)"), 1)
        self.assertEqual(self.one("SELECT amqp.change_channels(2,1,true)"), 1)

    def test_channel_limit_upgrade_and_contention(self):
        uid, rev = self.connection_account()
        self.assertTrue(self.one("SELECT amqp.admit_connection(1,0,%s,%s)", uid, rev))
        self.a.execute("""
            ALTER TABLE amqp.connection_leases DROP COLUMN channels;
            ALTER TABLE amqp.users DROP COLUMN channel_count,DROP COLUMN max_channels;
            DROP FUNCTION amqp.change_channels;
            UPDATE amqp.schema_version SET version=30
        """)
        self.migrate()
        self.assertEqual(self.one("SELECT channels FROM amqp.connection_leases"), 0)
        self.assertEqual(self.a.execute("SELECT channel_count,max_channels FROM amqp.users")
                         .fetchone(), (0, None))
        self.assertTrue(self.one("SELECT amqp.admit_connection(2,0,%s,%s)", uid, rev))
        self.a.execute("UPDATE amqp.users SET max_channels=1")
        change = "SELECT amqp.change_channels(%s,0,%s)"
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one(change, 1, True), 1)
        self.assertEqual(self.one("SELECT channel_count FROM amqp.users"), 0)
        with self.a.transaction():
            self.assertEqual(self.one(change, 1, True), 1)
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute(change, (2, True))
        self.assertEqual(self.one(change, 2, True), 0)
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.one(change, 2, False)
        self.assertEqual(self.one("SELECT channel_count FROM amqp.users"), 1)
        self.assertEqual(self.one(change, 1, False), 1)
        self.assertEqual(self.one(change, 2, True), 1)
        self.a.execute("UPDATE amqp.connection_leases SET expires='-infinity' WHERE owner_id=2")
        with self.assertRaises(psycopg.errors.NoDataFound):
            self.one(change, 2, True)
        self.assertEqual(self.one("SELECT amqp.release_connections(NULL,NULL)"), 1)
        self.assertEqual(self.one("SELECT channel_count FROM amqp.users"), 0)
        self.a.execute("DELETE FROM amqp.vhost_access")
        with self.assertRaises(psycopg.errors.RaiseException):
            self.one(change, 1, True)
        self.assertEqual(self.one("SELECT channel_count FROM amqp.users"), 0)

    def test_channel_limit_model(self):
        uid, rev = self.connection_account()
        rng = Random(31091)
        counts = {}
        limit = host_limit = None
        for _ in range(160):
            key = (rng.randrange(1, 4), rng.randrange(3))
            if key not in counts:
                self.assertTrue(self.one("SELECT amqp.admit_connection(%s,%s,%s,%s)", *key, uid, rev))
                counts[key] = 0
            action = rng.randrange(8)
            if action == 0:
                limit = rng.choice([None, 0, 1, 4, 10])
                self.a.execute("UPDATE amqp.users SET max_channels=%s", (limit,))
            elif action == 2:
                host_limit = rng.choice([None, 0, 1, 3, 10])
                self.a.execute("UPDATE amqp.vhosts SET max_channels=%s", (host_limit,))
            elif action == 1:
                self.assertEqual(self.one("SELECT amqp.release_connections(%s,%s)", *key), 1)
                del counts[key]
            else:
                opening = action > 3 or counts[key] == 0
                expected = not opening or all(n is None or sum(counts.values()) < n for n in (limit, host_limit))
                rollback = rng.randrange(4) == 0
                with self.a.transaction(force_rollback=rollback):
                    self.assertEqual(self.one("SELECT amqp.change_channels(%s,%s,%s)", *key, opening),
                                     int(expected))
                if expected and not rollback:
                    counts[key] += 1 if opening else -1
            rows = self.a.execute("SELECT owner_id,client,channels FROM amqp.connection_leases")
            self.assertEqual({(owner, client): n for owner, client, n in rows}, counts)
            self.assertEqual(self.one("SELECT channel_count FROM amqp.users"), sum(counts.values()))
            self.assertEqual(self.one("SELECT channel_count FROM amqp.vhosts"), sum(counts.values()))

    def test_connection_limits_upgrade_rollback_and_contention(self):
        uid, rev = self.connection_account()
        self.a.execute("""
            DROP TABLE amqp.connection_leases;
            ALTER TABLE amqp.users DROP COLUMN connection_count, DROP COLUMN max_connections;
            ALTER TABLE amqp.vhosts DROP COLUMN connection_count, DROP COLUMN max_connections;
            UPDATE amqp.schema_version SET version=29
        """)
        self.migrate()
        self.assertEqual(self.a.execute("SELECT connection_count,max_connections FROM amqp.users")
                         .fetchone(), (0, None))
        self.a.execute("UPDATE amqp.users SET max_connections=1")
        self.a.execute("UPDATE amqp.vhosts SET max_connections=1")
        admit = "SELECT amqp.admit_connection(%s,0,%s,%s)"
        counts = """SELECT u.connection_count,v.connection_count FROM amqp.users u,amqp.vhosts v"""
        self.assertFalse(self.one(admit, 1, uid, rev + 1))
        with self.a.transaction(force_rollback=True):
            self.assertTrue(self.one(admit, 1, uid, rev))
            self.assertEqual(self.a.execute(counts).fetchone(), (1, 1))
            self.assertEqual(self.b.execute(counts).fetchone(), (0, 0))
        self.assertEqual(self.a.execute(counts).fetchone(), (0, 0))
        with self.a.transaction():
            self.assertTrue(self.one(admit, 1, uid, rev))
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute(admit, (2, uid, rev))
        self.assertFalse(self.one(admit, 2, uid, rev))
        release = "SELECT amqp.release_connections(1,0)"
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one(release), 1)
        self.assertEqual(self.a.execute(counts).fetchone(), (1, 1))
        self.assertEqual(self.one(release), 1)
        self.assertEqual(self.one(release), 0)
        self.assertTrue(self.one(admit, 2, uid, rev))
        self.assertEqual(self.one(release), 0)
        self.assertEqual(self.a.execute(counts).fetchone(), (1, 1))

    def test_connection_limit_model(self):
        uid, rev = self.connection_account()
        rng = Random(4108)
        leases = set()
        user_limit = host_limit = None
        for _ in range(160):
            key = (rng.randrange(1, 4), rng.randrange(5))
            action = rng.randrange(8)
            if action == 0:
                host_limit = rng.choice([None, 0, 1, 4, 10])
                self.a.execute("UPDATE amqp.vhosts SET max_connections=%s", (host_limit,))
            elif action == 1:
                user_limit = rng.choice([None, 0, 1, 4, 10])
                self.a.execute("UPDATE amqp.users SET max_connections=%s", (user_limit,))
            elif action == 2:
                self.a.execute("""UPDATE amqp.connection_leases SET expires='-infinity'
                    WHERE owner_id=%s AND client=%s""", key)
                self.assertEqual(self.one("SELECT amqp.release_connections(NULL,NULL)"),
                                 int(key in leases))
                leases.discard(key)
            elif action <= 4 or key in leases:
                self.assertEqual(self.one("SELECT amqp.release_connections(%s,%s)", *key),
                                 int(key in leases))
                leases.discard(key)
            else:
                eligible = all(cap is None or len(leases) < cap for cap in (host_limit, user_limit))
                rollback = rng.choice([True, False])
                with self.a.transaction(force_rollback=rollback):
                    self.assertEqual(self.one("SELECT amqp.admit_connection(%s,%s,%s,%s)",
                                              *key, uid, rev), eligible)
                if eligible and not rollback:
                    leases.add(key)
            counts = self.a.execute("""SELECT u.connection_count,v.connection_count,
                (SELECT count(*) FROM amqp.connection_leases) FROM amqp.users u,amqp.vhosts v""")
            self.assertEqual(counts.fetchone(), (len(leases),) * 3)

    def test_connection_lease_batch_expiry_and_deletion(self):
        uid, rev = self.connection_account()
        self.assertEqual(self.one("""SELECT count(*) FROM generate_series(0,64) token
            WHERE amqp.admit_connection(1,token,%s,%s)""", uid, rev), 65)
        self.assertEqual(self.one("SELECT sum(amqp.change_channels(1,token,true)) FROM generate_series(0,64) token"), 65)
        review = "SELECT amqp.review_connections(1,%s::bigint[])"
        batch = [value for token in range(63) for value in (token, rev)]
        self.assertEqual(self.one(review, batch), (1 << 63) - 1)
        with self.assertRaises(psycopg.errors.RaiseException):
            self.one(review, batch + [63, rev])
        self.a.execute("UPDATE amqp.connection_leases SET expires='-infinity' WHERE client=0")
        self.assertEqual(self.one(review, [0, rev, 1, rev, 2, rev + 1]), 2)
        self.a.execute("DELETE FROM amqp.users")
        self.assertEqual(self.one(review, batch), 0)
        replacement, _ = self.connection_account()
        self.assertNotEqual(uid, replacement)
        self.a.execute("UPDATE amqp.connection_leases SET expires='-infinity'")
        sweep = "SELECT amqp.release_connections(NULL,NULL)"
        self.assertEqual(self.one(sweep), 64)
        self.assertEqual(self.one("SELECT connection_count FROM amqp.vhosts"), 1)
        self.assertEqual(self.one("SELECT channel_count FROM amqp.vhosts"), 1)
        self.assertEqual(self.one(sweep), 1)
        self.assertEqual(self.one(sweep), 0)
        self.assertEqual(self.one("SELECT channel_count FROM amqp.vhosts"), 0)
        self.assertEqual(self.one("SELECT connection_count FROM amqp.users"), 0)
        self.assertEqual(self.one("SELECT connection_count FROM amqp.vhosts"), 0)

    def test_user_tag_upgrade_and_rollback(self):
        self.a.execute("""
            ALTER TABLE amqp.users DROP COLUMN tags;
            DROP FUNCTION amqp.valid_user_tags(text[]);
            UPDATE amqp.schema_version SET version=27;
            INSERT INTO amqp.users(username,salt,verifier)
            VALUES ('legacy',decode(repeat('00',16),'hex'),decode(repeat('ab',32),'hex'));
            INSERT INTO amqp.vhost_access(account,vhost)
            SELECT id,(SELECT id FROM amqp.vhosts WHERE name='/') FROM amqp.users;
        """)
        revision = self.one("SELECT revision FROM amqp.vhost_access")
        self.migrate()
        self.assertEqual(self.one("SELECT tags FROM amqp.users"), [])
        with self.a.transaction(force_rollback=True):
            self.a.execute("UPDATE amqp.users SET tags=ARRAY['admin','monitoring']")
            self.assertEqual(self.one("SELECT tags FROM amqp.users"), ["admin", "monitoring"])
            self.assertEqual(self.b.execute("SELECT tags FROM amqp.users").fetchone(), ([],))
        self.assertEqual(self.one("SELECT tags FROM amqp.users"), [])
        for bad in [[""], [None], ["duplicate"]*2, ["b", "a"], [["a"], ["b"]], ["λ"*33],
                    ["\u0085"], ["bad\nname"], [f"t{i:02}" for i in range(33)]]:
            with self.assertRaises(psycopg.errors.CheckViolation):
                self.a.execute("UPDATE amqp.users SET tags=%s::text[]", (bad,))
        tags = [f"t{i:02}" for i in range(32)]
        self.a.execute("UPDATE amqp.users SET tags=%s::text[]", (tags,))
        self.migrate()
        self.assertEqual(self.one("SELECT tags FROM amqp.users"), tags)
        self.assertEqual(self.one("SELECT revision FROM amqp.vhost_access"), revision)

    def test_topic_permission_upgrade_and_rollback(self):
        self.a.execute("""
            ALTER TABLE amqp.users DROP COLUMN tags;
            DROP FUNCTION amqp.valid_user_tags(text[]);
            DROP TRIGGER rotate_permissions ON amqp.vhost_access;
            ALTER TABLE amqp.vhost_access DROP COLUMN topic_policy,DROP COLUMN topic_rules;
            DROP FUNCTION amqp.topic_program(jsonb);
            CREATE TRIGGER rotate_permissions AFTER UPDATE OF permissions ON amqp.vhost_access
                FOR EACH ROW WHEN (OLD.permissions IS DISTINCT FROM NEW.permissions)
                EXECUTE FUNCTION amqp.rotate_permissions();
            UPDATE amqp.schema_version SET version=26;
            INSERT INTO amqp.users(username,salt,verifier)
            VALUES ('legacy',decode(repeat('00',16),'hex'),decode(repeat('ab',32),'hex'));
            INSERT INTO amqp.vhost_access(account,vhost,permissions)
            SELECT id,(SELECT id FROM amqp.vhosts WHERE name='/'),decode('000100000101000100','hex')
              FROM amqp.users;
        """)
        before = self.a.execute("SELECT revision,permissions FROM amqp.vhost_access").fetchone()
        self.migrate()
        query = "SELECT revision,permissions,topic_policy FROM amqp.vhost_access"
        self.assertEqual(self.a.execute(query).fetchone(), before + (b"\x00\x00",))
        change = """UPDATE amqp.vhost_access SET topic_rules=
                    '{"z":["",".*","000100000101"],"a":[".*","","000101000100"]}'"""
        with self.a.transaction(force_rollback=True):
            self.a.execute(change)
            current = self.a.execute(query).fetchone()
            self.assertNotEqual(current[0], before[0])
            self.assertEqual(current[2], bytes.fromhex("0002 0001 61 000101 000100 0001 7a 000100 000101"))
            self.assertEqual(self.b.execute(query).fetchone(), before + (b"\x00\x00",))
        self.assertEqual(self.a.execute(query).fetchone(), before + (b"\x00\x00",))
        self.a.execute(change)
        current = self.a.execute(query).fetchone()
        with self.assertRaisesRegex(psycopg.Error, "topic policy too large"):
            self.a.execute("""UPDATE amqp.vhost_access SET topic_rules=jsonb_build_object(
                'a',jsonb_build_array('','',repeat('00',8192)),
                'b',jsonb_build_array('','',repeat('00',8192)))""")
        self.assertEqual(self.a.execute(query).fetchone(), current)

    def test_permission_upgrade_and_rollback(self):
        self.a.execute("""
            ALTER TABLE amqp.users DROP COLUMN tags;
            DROP FUNCTION amqp.valid_user_tags(text[]);
            DROP TRIGGER rotate_permissions ON amqp.vhost_access;
            ALTER TABLE amqp.vhost_access DROP COLUMN topic_policy,DROP COLUMN topic_rules;
            DROP FUNCTION amqp.topic_program(jsonb);
            DROP FUNCTION amqp.rotate_permissions();
            ALTER TABLE amqp.vhost_access DROP COLUMN permissions,
                DROP COLUMN configure_pattern, DROP COLUMN write_pattern, DROP COLUMN read_pattern;
            UPDATE amqp.schema_version SET version=25;
            INSERT INTO amqp.users(username,salt,verifier)
            VALUES ('legacy',decode(repeat('00',16),'hex'),decode(repeat('ab',32),'hex'));
            INSERT INTO amqp.vhost_access(account,vhost)
            SELECT id,(SELECT id FROM amqp.vhosts WHERE name='/') FROM amqp.users;
        """)
        revision = self.one("SELECT revision FROM amqp.vhost_access")
        self.migrate()
        query = "SELECT revision,permissions,configure_pattern,write_pattern,read_pattern FROM amqp.vhost_access"
        expected = (revision, b"\x00\x01\x01"*3, ".*", ".*", ".*")
        self.assertEqual(self.a.execute(query).fetchone(), expected)
        with self.a.transaction(force_rollback=True):
            self.a.execute("UPDATE amqp.vhost_access SET permissions=decode('000100000100000100','hex')")
            self.assertNotEqual(self.a.execute(query).fetchone()[0], revision)
            self.assertEqual(self.b.execute(query).fetchone(), expected)
        self.assertEqual(self.a.execute(query).fetchone(), expected)
        for size in (0, 1, 8, 12295):
            with self.assertRaises(psycopg.errors.CheckViolation):
                self.a.execute("UPDATE amqp.vhost_access SET permissions=decode(repeat('01',%s),'hex')", (size,))

    def test_grant_revision_upgrade_and_rollback(self):
        self.a.execute("""
            ALTER TABLE amqp.users DROP COLUMN tags;
            DROP FUNCTION amqp.valid_user_tags(text[]);
            DROP TRIGGER rotate_permissions ON amqp.vhost_access;
            ALTER TABLE amqp.vhost_access DROP COLUMN topic_policy,DROP COLUMN topic_rules;
            DROP FUNCTION amqp.topic_program(jsonb);
            DROP FUNCTION amqp.rotate_permissions();
            ALTER TABLE amqp.vhost_access DROP COLUMN permissions,
                DROP COLUMN configure_pattern, DROP COLUMN write_pattern, DROP COLUMN read_pattern;
            DROP TRIGGER rotate_grants ON amqp.users;
            DROP FUNCTION amqp.rotate_grants();
            ALTER TABLE amqp.vhost_access DROP COLUMN revision;
            UPDATE amqp.schema_version SET version=24;
            INSERT INTO amqp.users(username,salt,verifier)
            SELECT n,decode(repeat('00',16),'hex'),decode(repeat('ab',32),'hex')
            FROM (VALUES ('a'),('b')) AS t(n);
            INSERT INTO amqp.vhost_access SELECT id, (SELECT id FROM amqp.vhosts WHERE name='/')
            FROM amqp.users
        """)
        self.migrate()
        query = "SELECT revision FROM amqp.vhost_access ORDER BY account"
        previous = self.a.execute(query).fetchall()
        self.assertEqual(len(set(previous)), 2)
        self.assertGreater(min(previous)[0], 0)
        self.migrate()
        self.assertEqual(self.a.execute(query).fetchall(), previous)
        rotate = "UPDATE amqp.users SET salt=decode(repeat('01',16),'hex') WHERE username='a'"
        with self.a.transaction(force_rollback=True):
            self.a.execute(rotate)
            self.assertNotEqual(self.a.execute(query).fetchall()[0], previous[0])
            self.assertEqual(self.b.execute(query).fetchall(), previous)
        self.assertEqual(self.a.execute(query).fetchall(), previous)
        self.a.execute(rotate)
        current = self.a.execute(query).fetchall()
        self.assertNotEqual(current[0], previous[0])
        self.assertEqual(current[1], previous[1])

    def test_dynamic_upgrade_preserves_owner(self):
        n = "amq.dyn-" + "0" * 32
        q = self.one("SELECT amqp.open_dynamic(%s,1,2,1,1000,8,2)", n)
        self.a.execute("""
            DROP TRIGGER dynamic_drained ON amqp.dispatch;
            ALTER TABLE amqp.dispatch DROP COLUMN watch_empty;
            DROP TABLE amqp.dynamic_links;
            ALTER TABLE amqp.dynamic_nodes DROP COLUMN policy, ALTER COLUMN owner_id SET NOT NULL;
            UPDATE amqp.schema_version SET version=45
        """)
        self.migrate()
        self.assertEqual(self.a.execute("SELECT queue_id,owner_id,policy FROM amqp.dynamic_nodes").fetchone(),
                         (q, 1, 43))
        self.one("SELECT amqp.release_dynamic(1,2,1,2)")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.dynamic_nodes"), 0)

    def test_dynamic_lifetime_leases(self):
        n = "amq.dyn-" + "0" * 32
        attach = "SELECT amqp.attach_dynamic(%s,%s,2,%s,1000,8,2,%s)"
        for lifetime in range(43, 47):
            q = self.one(attach, n, 1, 1, lifetime)
            for slot in (1, 2):
                self.assertEqual(self.one(attach, n, 3, slot, 0), q)
            self.a.execute("UPDATE amqp.dynamic_nodes SET expires=statement_timestamp()")
            sweep = "SELECT amqp.release_dynamic(NULL,NULL,NULL,1)"
            self.one(sweep)
            links = lifetime in (44, 46)
            self.assertEqual(self.one("SELECT count(*) FROM amqp.dynamic_nodes"), int(links))
            if links:
                self.a.execute("UPDATE amqp.dynamic_links SET expires=statement_timestamp()")
                self.one(sweep)
                self.assertEqual(self.one("SELECT count(*) FROM amqp.dynamic_links"), 1)
                self.one(sweep)
                self.assertEqual(self.one("SELECT count(*) FROM amqp.dynamic_nodes"), 0)
            self.assertEqual(self.one(attach, n, 3, 1, 0), 0)

    def test_dynamic_drain_commit(self):
        n = "amq.dyn-" + "a" * 32
        q = self.one("SELECT amqp.attach_dynamic(%s,1,2,1,1000,8,3,46)", n)
        self.publish(1, [q])
        self.one("SELECT amqp.release_dynamic(1,2,1,3)")
        purge = "SELECT removed FROM amqp.clear_queue(%s,false,false,false)"
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.one(purge, n), 1)
            self.a.execute("SET CONSTRAINTS ALL IMMEDIATE")
            self.assertEqual(self.one("SELECT count(*) FROM amqp.dynamic_nodes"), 0)
        with self.a.transaction():
            self.assertEqual(self.one(purge, n), 1)
            self.publish(2, [q])
        self.assertEqual(self.one("SELECT ready FROM amqp.dispatch WHERE queue_id=%s", q), 1)
        self.assertEqual(self.one(purge, n), 1)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.dynamic_nodes"), 0)

    def test_dynamic_queue_lifetime_and_upgrade(self):
        self.a.execute("""DROP TABLE amqp.dynamic_nodes;
                        DROP FUNCTION amqp.open_dynamic_source,amqp.open_dynamic,amqp.release_dynamic;
                        UPDATE amqp.schema_version SET version=44""")
        self.migrate()
        self.migrate()
        n = "amq.dyn-" + "0" * 32
        m = "amq.dyn-" + "1" * 32
        create = "SELECT amqp.open_dynamic(%s,1,2,%s,1000,8,3)"
        with self.assertRaises(psycopg.Error):
            self.one("SELECT amqp.open_dynamic(%s,1,2,1,1000,8,1)", n)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.dynamic_nodes"), 0)
        first = self.one(create, n, 3)
        with self.assertRaises(psycopg.Error):
            self.one(create, n, 4)
        second = self.one(create, m, 4)
        self.assertEqual(self.one("SELECT amqp.release_dynamic(1,2,3,3)"), 0)
        self.assertEqual(self.one("SELECT queue_id FROM amqp.dynamic_nodes"), second)
        replacement = self.queue(n)
        self.assertNotEqual(first, replacement)
        self.a.execute("UPDATE amqp.dynamic_nodes SET expires=clock_timestamp()-interval '1 second'")
        self.assertEqual(self.one("SELECT amqp.release_dynamic(NULL,NULL,NULL,1)"), 0)
        self.assertEqual(self.one("SELECT amqp.release_dynamic(1,2,0,3)"), 0)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.dynamic_nodes"), 0)
        self.assertEqual(self.one("SELECT id FROM amqp.queues WHERE name=%s", n), replacement)
        self.assertEqual(self.one("SELECT queue_count FROM amqp.vhosts WHERE id=%s", self.host), 2)

    def test_plain_queue_limits_and_upgrade(self):
        self.a.execute("""
            DROP FUNCTION amqp.ensure_queue;
            UPDATE amqp.schema_version SET version=43
        """)
        self.migrate()
        ensure = "SELECT amqp.ensure_queue(%s,1000,8,2)"
        self.assertEqual(self.one(ensure, "orders"), self.q)
        with self.a.transaction(force_rollback=True):
            self.one(ensure, "work")
            self.assertEqual(self.b.execute("SELECT count(*) FROM amqp.queues").fetchone(), (1,))
        q = self.one(ensure, "work")
        self.assertEqual(self.one(ensure, "work"), q)
        with self.assertRaises(psycopg.Error) as full:
            self.one(ensure, "other")
        self.assertEqual(full.exception.sqlstate, "AQ506")
        self.assertEqual(self.one("SELECT queue_count FROM amqp.vhosts WHERE id=%s", self.host), 2)
        for invalid in ("", "amq.reserved", "a/b", "a"*256):
            with self.assertRaises(psycopg.Error) as bad:
                self.one(ensure, invalid)
            self.assertEqual(bad.exception.sqlstate, "AQ403")

    def test_exchange_pruning_model(self):
        rng = Random(43)
        for case in range(32):
            with self.subTest(case=case), self.a.transaction(force_rollback=True):
                names = {f"node{i}" for i in range(10)}
                auto = {name for name in sorted(names) if rng.randrange(5)}
                edges = {(a, b) for a in sorted(names) for b in sorted(names)
                         if rng.randrange(10) == 0}
                for name in sorted(names):
                    code = self.one("SELECT amqp.topology('declare',%s,'fanout','','',%s,100,200)",
                                    name, 4 if name in auto else 0)
                    self.assertEqual(code, 0)
                for a, b in sorted(edges):
                    self.assertEqual(self.one("SELECT amqp.topology('link',%s,'',%s,'',0,100,200)", a, b), 0)
                root = rng.choice(sorted(names))
                self.assertEqual(self.one("SELECT amqp.topology('delete',%s,'','','',0,100,200)", root), 0)
                # Recompute the fixed point from the original edges.
                used = {a for a, _ in edges}
                live = names - {root}
                for _ in range(len(names)):
                    live -= (auto & used) - {a for a, b in edges if b in live}
                self.assertEqual(set(self.one("SELECT ARRAY(SELECT name FROM amqp.exchanges WHERE name LIKE 'node%')")), live)
                actual = self.a.execute("""
                    SELECT a.name,b.name FROM amqp.bindings e JOIN amqp.exchanges a ON a.id=e.source
                    JOIN amqp.exchanges b ON b.id=e.target_exchange
                """).fetchall()
                self.assertEqual(set(actual), {(a, b) for a, b in edges if a in live and b in live})

    def test_l12_version_and_topology(self):
        self.migrate()
        self.assertEqual(self.queue("orders"), self.q)
        with self.assertRaisesRegex(psycopg.Error, "mismatch"):
            self.one("SELECT amqp.declare_queue(%s,'orders',false,false,'',1000,8)", self.host)
        other = self.one("SELECT amqp.create_vhost('other')")
        self.assertEqual(self.one("SELECT count(*) FROM amqp.exchanges"), 12)
        other_q = self.queue("orders", host=other)
        exchange = self.one("SELECT id FROM amqp.exchanges WHERE vhost=%s AND name='amq.direct'",
                            self.host)
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):
            self.a.execute("INSERT INTO amqp.bindings(vhost,source,target_queue,routing_key) "
                           "VALUES(%s,%s,%s,'orders')", (self.host, exchange, other_q))
        with self.assertRaises(psycopg.Error):
            self.publish(1, [self.q, other_q])
        self.assertEqual(self.one("SELECT count(*) FROM amqp.messages"), 0)
        self.a.execute("UPDATE amqp.schema_version SET version=999")
        self.assertIn(b"incompatible broker schema", self.migrate(False))

    def test_p3_p16_p17_atomic_fanout(self):
        other = self.queue("second")
        with self.a.transaction(force_rollback=True):
            self.assertTrue(self.publish(1, [self.q, other]))
            xid = self.one("SELECT pg_current_xact_id()")
            self.assertEqual(self.b.execute("SELECT count(*) FROM amqp.messages").fetchone(), (0,))
        self.assertEqual(self.one("SELECT pg_xact_status(%s::xid8)", xid), "aborted")
        with self.a.transaction():
            self.assertTrue(self.publish(1, [self.q, other, self.q]))
            xid = self.one("SELECT pg_current_xact_id()")
        self.assertEqual(self.one("SELECT pg_xact_status(%s::xid8)", xid), "committed")
        self.assertFalse(self.publish(1, [self.q, other]))
        self.assertEqual(self.b.execute("SELECT count(*) FROM amqp.messages").fetchone(), (2,))
        with self.assertRaisesRegex(psycopg.Error, "gap"):
            self.publish(3, [self.q])
        small = self.queue("small", size=5)
        with self.assertRaisesRegex(psycopg.Error, "full"):
            self.publish(2, [self.q, small])
        self.assertEqual(self.one("SELECT sum(ready) FROM amqp.dispatch"), 2)
        self.assertTrue(self.publish(2, [self.q, small], body=b"abc"))

    def test_p4_p5_f9_dispatch(self):
        self.assertEqual(self.one("SELECT amqp.acquire(%s,1,60000)", self.q), 1)
        self.assertEqual(self.one("SELECT amqp.acquire(%s,1,60000)", self.q), 1)
        self.assertIsNone(self.b.execute("SELECT amqp.acquire(%s,2,60000)", (self.q,)).fetchone()[0])
        for seq in range(1, 4):
            self.publish(seq, [self.q], bytes([seq]))
        first, second = self.claim(), self.claim()
        self.assertEqual(first[1:], (False, 2, b"\x01"))
        self.assertEqual(second[1:], (False, 1, b"\x02"))
        self.assertTrue(self.settle(second[0], True))
        self.assertFalse(self.settle(second[0]))
        self.a.execute("UPDATE amqp.dispatch SET lease_until=clock_timestamp() WHERE queue_id=%s",
                       (self.q,))
        self.assertEqual(self.b.execute("SELECT amqp.acquire(%s,2,60000)", (self.q,)).fetchone(), (2,))
        with self.assertRaisesRegex(psycopg.Error, "stale"):
            self.settle(first[0])
        rebound = self.claim(2, 2)
        self.assertEqual(rebound[1:], (True, 2, b"\x01"))
        self.assertNotEqual(first[0], rebound[0])
        self.assertTrue(self.settle(rebound[0], epoch=2, owner=2))
        self.assertEqual(self.claim(2, 2, True), (None, True, 1, b"\x02"))
        self.assertEqual(self.claim(2, 2, True), (None, False, 0, b"\x03"))
        self.assertIsNone(self.claim(2, 2))
        self.assertEqual(self.a.execute("SELECT ready,leased,live_bytes FROM amqp.dispatch").fetchone(),
                         (0, 0, 0))

    def test_auto_delete_serializes_subscribe_and_cancel(self):
        self.a.execute("UPDATE amqp.queues SET auto_delete=true WHERE id=%s", (self.q,))
        self.assertEqual(self.one("SELECT amqp.subscribe('orders',1,10,20,1)"), 0)
        cancel = "SELECT amqp.unsubscribe(1,10,NULL,NULL,1)"
        with self.b.transaction():
            self.b.execute("SELECT amqp.subscribe('orders',2,11,30,1)")
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.one(cancel)
        self.assertEqual(self.one(cancel), 0)
        self.assertEqual(self.one("SELECT id FROM amqp.queues"), self.q)
        with self.b.transaction(force_rollback=True):
            self.b.execute("SELECT amqp.unsubscribe(2,11,NULL,NULL,1)")
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.one("SELECT amqp.subscribe('orders',3,12,40,1)")
        self.assertEqual(self.one("SELECT token FROM amqp.subscriptions"), 11)
        self.assertEqual(self.one("SELECT amqp.unsubscribe(2,11,NULL,NULL,1)"), 0)
        replacement = self.queue("orders")
        self.assertEqual(self.one(cancel), 0)
        self.assertEqual(self.one("SELECT id FROM amqp.queues"), replacement)

    def test_auto_delete_expiry_batch(self):
        self.a.execute("UPDATE amqp.queues SET auto_delete=true WHERE id=%s", (self.q,))
        self.a.execute("SELECT amqp.subscribe('orders',1,n,1,1) FROM generate_series(1,66) n")
        self.a.execute("UPDATE amqp.subscriptions SET expires='-infinity' WHERE token<66")
        sweep = "SELECT amqp.unsubscribe(NULL,NULL,NULL,NULL,64)"
        self.assertEqual(self.one(sweep), 0)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.subscriptions"), 2)
        self.assertEqual(self.one(sweep), 0)
        self.assertEqual(self.one("SELECT token FROM amqp.subscriptions"), 66)
        self.a.execute("SELECT amqp.subscribe('orders',1,n,1,1) FROM generate_series(1,64) n")
        self.a.execute("UPDATE amqp.subscriptions SET expires='-infinity'")
        self.assertEqual(self.one(sweep), 0)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.subscriptions"), 1)
        self.assertEqual(self.one("SELECT amqp.subscribe('orders',2,1,1,1)"), 404)
        self.assertEqual(self.one(sweep), 0)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.queues"), 0)

    def test_exclusive_queue_identity_and_capacity(self):
        declare = "SELECT qid FROM amqp.open_queue(%s,false,false,1024,8,1,%s,true,false,2)"
        original = self.one(declare, "private", 23)
        self.assertEqual(self.one(declare, "private", 23), original)
        with self.assertRaises(psycopg.Error) as full:
            self.one(declare, "other", 24)
        self.assertEqual(full.exception.sqlstate, "AQ506")
        self.one("SELECT amqp.release_exclusive(2,23,2)")
        self.one("SELECT amqp.release_exclusive(1,24,2)")
        self.assertEqual(self.one("SELECT id FROM amqp.queues WHERE name='private'"), original)
        self.one("SELECT amqp.release_exclusive(1,23,2)")
        replacement = self.one(declare, "private", 24)
        self.assertNotEqual(replacement, original)
        self.one("SELECT amqp.release_exclusive(1,23,2)")
        self.assertEqual(self.one("SELECT id FROM amqp.queues WHERE name='private'"), replacement)

    def test_incremental_maintenance(self):
        step = "SELECT amqp.maintain_segments(0)"
        frontier = "SELECT max(end_seq) FROM amqp.segments"
        self.one("SELECT setval('amqp.message_seq',131073)")
        with self.b.transaction(force_rollback=True):
            self.assertEqual(self.b.execute(step).fetchone()[0], 0)
            self.assertEqual(self.b.execute(frontier).fetchone()[0], 196609)
            self.assertEqual(self.one(step), -1)
        self.assertEqual(self.one(frontier), 131073)
        for end in (196609, 262145):
            self.assertEqual(self.one(step), 0)
            self.assertEqual(self.one(frontier), end)
        # Replaying after an unknown outcome cannot extend the reserve again.
        self.assertEqual(self.one(step), 1)
        self.assertEqual(self.one(frontier), 262145)
        self.assertEqual(self.one(step), 65537)
        self.assertEqual(self.one(step), 0)
        self.assertEqual(self.one("SELECT count(*) FROM amqp.segments"), 2)

    def test_p1_p2_reclamation(self):
        self.publish(1, [self.q])
        # Advance to the next range without filling the cluster with test data.
        self.one("SELECT setval('amqp.message_seq',65536)")
        self.publish(2, [self.q])
        self.assertFalse(self.one("SELECT amqp.reclaim_segment(1)"))
        self.one("SELECT amqp.acquire(%s,1,60000)", self.q)
        delivery = self.claim()[0]
        self.assertFalse(self.one("SELECT amqp.reclaim_segment(1)"))
        self.assertTrue(self.settle(delivery, True))
        self.assertFalse(self.one("SELECT amqp.reclaim_segment(1)"))
        self.assertTrue(self.settle(self.claim()[0]))
        with self.b.transaction():
            self.b.execute("SELECT seq FROM amqp.messages LIMIT 1")
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.one("SELECT amqp.reclaim_segment(1)")
        self.assertTrue(self.one("SELECT amqp.reclaim_segment(1)"))
        self.assertIsNone(self.one("SELECT to_regclass('amqp.messages_1')"))
        self.assertEqual(self.one("SELECT amqp.prepare_segment()"), 131073)
        self.assertEqual(self.claim(auto=True), (None, False, 0, b"item"))

    def test_p7_p8_layout(self):
        self.assertEqual(self.one("""
            SELECT count(*) FROM information_schema.columns
            WHERE table_schema='amqp' AND data_type IN ('integer','smallint')
        """), 0)
        self.assertEqual(self.one("""
            SELECT count(*) FROM pg_sequences WHERE schemaname='amqp'
            AND (cycle OR data_type <> 'bigint'::regtype)
        """), 0)
        self.assertEqual(self.one("""
            SELECT count(*) FROM pg_constraint c
            JOIN pg_class r ON r.oid=c.conrelid
            WHERE r.relnamespace='amqp'::regnamespace AND c.contype='f'
              AND (r.relname LIKE 'messages%' OR r.relname IN ('outstanding','dispatch','publishers'))
        """), 0)

    def test_p4_concurrent_publish_does_not_skip_uncommitted_head(self):
        other = self.one("INSERT INTO amqp.publishers(vhost) VALUES(%s) RETURNING id", self.host)
        publish = "SELECT amqp.publish(%s,1,ARRAY[%s]::bigint[],'','orders','','second')"
        with self.a.transaction():
            self.publish(1, [self.q], body=b"first")
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.b.execute(publish, (other, self.q))
        self.assertTrue(self.b.execute(publish, (other, self.q)).fetchone()[0])
        self.one("SELECT amqp.acquire(%s,1,60000)", self.q)
        self.assertEqual(self.claim(auto=True)[3], b"first")
        self.assertEqual(self.claim(auto=True)[3], b"second")

    def test_p21_delivery_limit_and_rollback(self):
        q = self.queue("bounded", leased=1)
        self.one("SELECT amqp.acquire(%s,1,60000)", q)
        self.publish(1, [q])
        self.publish(2, [q])
        with self.a.transaction(force_rollback=True):
            self.assertEqual(self.claim(queue=q)[1:], (False, 1, b"item"))
        self.assertEqual(self.claim(queue=q)[1:], (False, 1, b"item"))
        with self.assertRaisesRegex(psycopg.Error, "delivery limit"):
            self.claim(queue=q)
        self.assertEqual(self.claim(auto=True, queue=q), (None, False, 0, b"item"))


if __name__ == "__main__":
    binary = sys.argv.pop(1)
    unittest.main()
