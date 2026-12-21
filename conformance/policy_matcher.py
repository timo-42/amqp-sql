"""Fuzz and measure the PostgreSQL policy DFA in a disposable storage fixture."""

import os
import random
import subprocess
import sys
import unittest

import postgres_storage as storage


def reference(program, text):
    """Independent row-oriented interpreter. None denotes a malformed table."""
    if program in (b"\x00", b"\x01"):
        return bool(program[0])
    if not 260 <= len(program) <= 4096 or program[0] != 2:
        return None
    cols, classes, data = program[1], program[2:258], program[258:]
    if max(classes) >= cols or len(data) % (cols + 1):
        return None
    rows = [data[i:i+cols+1] for i in range(0, len(data), cols+1)]
    if not 1 <= len(rows) <= 255:
        return None
    for row in rows:
        if row[0] > 1 or any(n != 255 and n >= len(rows) for n in row[1:]):
            return None
    state = 0
    for b in text:
        state = rows[state][1+classes[b]]
        if state == 255:
            return True
    return bool(rows[state][0])


class PolicyMatcher(unittest.TestCase):
    def test_matcher(self):
        fixture = storage.Storage()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        rng = random.Random(35)
        for pattern, subject in [("^orders", b"orders.new"), ("(a|aa)+b$", b"a"*255)]:
            subprocess.run([storage.binary, "set-policy", "/", "bench", pattern, "0", "1", "-"],
                           env=dict(os.environ, PGDATABASE=fixture.name), timeout=15, check=True)
            program = fixture.one("SELECT program FROM amqp.queue_policies")
            for _ in range(16):
                batch = []
                for i in range(128):
                    candidate = bytearray(program)
                    if i % 4 == 0:
                        candidate = rng.randbytes(rng.randrange(4098))
                    else:
                        for _ in range(rng.randrange(5)):
                            candidate[rng.randrange(len(candidate))] ^= rng.randrange(1, 256)
                    batch.append(bytes(candidate))
                text = rng.randbytes(rng.randrange(256))
                results = fixture.a.execute("""
                    SELECT CASE WHEN amqp.valid_policy(p) THEN amqp.policy_matches(p,%s) END
                    FROM unnest(%s::bytea[]) p
                """, (text, batch))
                self.assertEqual([r[0] for r in results], [reference(p, text) for p in batch])
            plan = fixture.one("""
                EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF)
                SELECT count(*) FILTER (WHERE amqp.policy_matches(p.program,%s))
                FROM amqp.queue_policies p CROSS JOIN generate_series(1,10000)
            """, subject)
            print(f"{pattern} on {len(subject)} bytes, 10000 matches in {plan[0]['Execution Time']} ms")


if __name__ == "__main__":
    storage.binary = sys.argv.pop(1)
    unittest.main()
