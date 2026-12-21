"""Test startup in private child cgroups under a delegated cgroup v2 directory."""

import contextlib
import os
from pathlib import Path
import selectors
import socket
import subprocess
import sys
import unittest
import uuid


@contextlib.contextmanager
def child(parent):
    path = parent / ("amqp-sql-test-" + uuid.uuid4().hex)
    path.mkdir()
    try:
        yield path
    finally:
        path.rmdir()


class Memory(unittest.TestCase):
    def test_visible_limits(self):
        args = [binary, "serve", "--test-mode", "--max-connections", "8", "--metrics", "off"]
        report = subprocess.run([*args, "--memory-plan"], timeout=5, capture_output=True, check=True)
        estimate = int(report.stderr.strip().split()[-1])
        page = os.sysconf("SC_PAGE_SIZE")
        high = ((estimate + page - 1) // page) * page
        low = high - page
        with child(delegated) as parent:
            with child(parent) as leaf:
                def join_leaf():
                    (leaf / "cgroup.procs").write_text("0")

                for outer, inner in [(low, None), (low, "max"), (high, low), (low, high)]:
                    with self.subTest(outer=outer, inner=inner), socket.socket() as busy:
                        (parent / "memory.max").write_text(str(outer))
                        if inner is None:
                            self.assertFalse((leaf / "memory.max").exists())
                        else:
                            (parent / "cgroup.subtree_control").write_text("+memory")
                            (leaf / "memory.max").write_text(str(inner))
                        busy.bind(("127.0.0.1", 0))
                        busy.listen()
                        # Memory rejection must precede even a bind failure.
                        address = f"127.0.0.1:{busy.getsockname()[1]}"
                        p = subprocess.run([*args, "--listen", address], preexec_fn=join_leaf,
                                           capture_output=True, timeout=5)
                        self.assertEqual(p.returncode, 1, p.stderr)
                        self.assertIn(f"estimated {estimate} bytes, cgroup memory.max is {low}".encode(), p.stderr)
                (parent / "memory.max").write_text(str(high))
                (leaf / "memory.max").write_text("max")
                proc = subprocess.Popen([*args, "--listen", "127.0.0.1:0"], preexec_fn=join_leaf,
                                        stderr=subprocess.PIPE, text=True)
                try:
                    with selectors.DefaultSelector() as selector:
                        selector.register(proc.stderr, selectors.EVENT_READ)
                        self.assertTrue(selector.select(timeout=5))
                        line = proc.stderr.readline()
                    self.assertIn("listening on", line)
                    self.assertIn(f"estimated bytes {estimate},", line)
                    status = Path(f"/proc/{proc.pid}/status").read_text()
                    self.assertRegex(status, r"THP_enabled:\s+0\b")
                finally:
                    proc.terminate()
                    try:
                        proc.wait(timeout=4)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=2)
                    proc.stderr.close()
                self.assertEqual(proc.returncode, 0)


if __name__ == "__main__":
    binary = sys.argv.pop(1)
    delegated = Path(sys.argv.pop(1))
    unittest.main()
