"""Differential fuzzing and cost measurements for PostgreSQL subject filters."""

import random
import sys
import unittest

import postgres_storage as storage


def reference(pattern, subject):
    """Match positions independently of the server's compiled bit masks."""
    words = subject.split(b".") if subject else []
    positions = {0}
    for token in pattern.split(b".") if pattern else ():
        if not positions:
            return False
        if token == b"#":
            positions = set(range(min(positions), len(words) + 1))
        else:
            positions = {i+1 for i in positions if i < len(words)
                         and (token == b"*" or token == words[i])}
    return len(words) in positions


class SubjectMatcher(unittest.TestCase):
    def setUp(self):
        self.fixture = storage.Storage()
        self.addCleanup(self.fixture.doCleanups)
        self.fixture.setUp()

    def compare(self, pairs):
        patterns, subjects = zip(*pairs)
        rows = self.fixture.a.execute("""
            SELECT amqp.subject_matches(p,amqp.compile_subject(p),s),
                   amqp.subject_matches(p,NULL,s)
            FROM unnest(%s::bytea[],%s::bytea[]) WITH ORDINALITY t(p,s,i) ORDER BY i
        """, (list(patterns), list(subjects))).fetchall()
        self.assertEqual(len(rows), len(pairs))
        for actual, (pattern, subject) in zip(rows, pairs):
            self.assertEqual(actual, (reference(pattern, subject), pattern == subject),
                             (pattern, subject))

    def test_model(self):
        tokens = [b"", b"#", b"*", b"x", b"y", b"**", b"x#", b"end", b"\\",
                  b"\x00", b"\\000", b"\xff", "é".encode()]
        self.compare([(pattern, subject)
                      for pattern in tokens + [b".", b"."*255, b"#.#.*.#", b"#.end",
                                               b"#."*127+b"#", b"*."*127+b"*", b".#.."]
                      for subject in tokens + [b".", b"."*255, b"."*127, b"."*4093+b"end"]])
        rng = random.Random(41)
        for _ in range(32):
            pairs = []
            for _ in range(128):
                parts = [rng.choice(tokens) for _ in range(rng.randrange(35))]
                pattern = b".".join(parts)
                if rng.randrange(2):
                    subject = b".".join(rng.choice(tokens) if p in (b"*", b"#") else p for p in parts)
                else:
                    subject = b".".join(rng.choice(tokens) for _ in range(rng.randrange(35)))
                pairs.append((pattern, subject))
            self.compare(pairs)

    def test_ranked_topic_dispatch(self):
        f = self.fixture
        rng = random.Random(4201)
        words = [b"", b"eu", b"uk", b"order", b"\0", b"\xff", b"paid"]
        tokens = words + [b"*", b"#"]
        for quorum in (False, True):
            with f.a.transaction(force_rollback=True):
                q, epoch = f.filtered_queue(quorum)
                entries = []
                for i in range(1, 97):
                    level = rng.randrange(32)
                    key = b".".join(rng.choices(words, k=rng.randrange(1, 5)))
                    f.publish_ranked(q, i, key, level)
                    entries.append((-min(level, 31 if quorum else 7), i, key))
                entries.sort()
                for step in range(96):
                    pattern = b".".join(rng.choices(tokens, k=rng.randrange(1, 5)))
                    if step % 4 == 0:
                        pattern = rng.choice(entries)[2]
                    expected = next((e for e in entries if reference(pattern, e[2])), None)
                    result = f.a.execute("""SELECT body,prior FROM amqp.claim_source(
                        %s,1,%s,true,%s,amqp.compile_subject(%s))""",
                        (q, epoch, pattern, pattern)).fetchone()
                    if expected is None:
                        self.assertIsNone(result)
                    else:
                        self.assertEqual(result, (str(expected[1]).encode(), 0))
                        entries.remove(expected)
                for _, i, _ in entries:
                    self.assertEqual(f.claim(queue=q, epoch=epoch, auto=True)[1::2],
                                     (False, str(i).encode()))
                self.assertIsNone(f.claim(queue=q, epoch=epoch, auto=True))

    def test_ranked_window_cost(self):
        f = self.fixture
        q = f.one("""SELECT qid FROM amqp.open_queue('ranked',true,false,100000,8,1,1,
                     false,false,8,p_priority=>255)""")
        with f.a.transaction():
            for level in range(256):
                f.publish_ranked(q, level+1, str(level).encode(), level)
        subjects = f.one("""SELECT array_agg(subject ORDER BY ordinality)
            FROM amqp.filter_window(%s,0) WITH ORDINALITY""", q)
        self.assertEqual(subjects, [str(i).encode() for i in reversed(range(256))])
        plan = f.one("""EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF)
            SELECT * FROM amqp.filter_window(%s,0)""", q)
        self.assertEqual(plan[0]["Plan"]["Actual Rows"], 256)
        print(f"256 classic priority levels in {plan[0]['Execution Time']} ms")

    def test_cost(self):
        for pattern, subject in [(b"orders.*.#", b"orders.eu.complete"),
                                 (b"#.a."*63+b"end", b"a."*127+b"b"),
                                 (b"#.end", b"."*4093+b"end")]:
            plan = self.fixture.one("""
                EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF)
                WITH program AS MATERIALIZED (SELECT amqp.compile_subject(%s) AS mask)
                SELECT count(*) FILTER (WHERE amqp.subject_matches(NULL,mask,%s))
                FROM program CROSS JOIN generate_series(1,256)
            """, pattern, subject)
            print(f"{len(pattern)} pattern bytes and {len(subject)} input bytes, "
                  f"256 matches in {plan[0]['Execution Time']} ms")


if __name__ == "__main__":
    storage.binary = sys.argv.pop(1)
    unittest.main()
