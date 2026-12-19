#!/usr/bin/env python3
"""Runs omq scenarios and writes JUnit XML (ADR 0004).

omq exits 0 even when messages are lost, and retries a dead connection
forever, so each scenario runs under a hard timeout and passes only if:

- omq exited 0 within the timeout,
- every message was confirmed and consumed (``N`` each),
- no gap or out-of-order message was detected.

Usage: omq_scenarios.py <omq-binary> <junit-out.xml> [--uri URI] [-n N]
"""

from __future__ import annotations

import argparse
import re
import subprocess
import time
import xml.etree.ElementTree as ET

# (name, omq subcommand). omq: "amqp" = AMQP 1.0, "amqp091" = AMQP 0-9-1.
SCENARIOS = [
    ("amqp091-to-amqp091", "amqp091"),
    ("amqp10-to-amqp10", "amqp"),
    ("amqp091-to-amqp10", "amqp091-amqp"),
    ("amqp10-to-amqp091", "amqp-amqp091"),
]
QUEUE_TYPES = ["classic", "quorum"]

CONSUMED = re.compile(r"TOTAL CONSUMED messages=(\d+)")
CONFIRMED = re.compile(r"TOTAL PUBLISHED .*confirmed=(\d+)")


def run(omq: str, uri: str, n: int, cmd: str, queue_type: str, queue: str, timeout: int):
    args = [
        omq, cmd, "--uri", uri, "-x", "1", "-y", "1", "-C", str(n), "-D", str(n),
        "-c", "10", "--publisher-start-window", "0",
        "--detect-gaps-in-messages", "--detect-out-of-order-messages",
        "--queues", queue_type, "--cleanup-queues",
        "-t", f"/queues/{queue}", "-T", f"/queues/{queue}",
    ]
    start = time.monotonic()
    try:
        proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
        rc, log = proc.returncode, proc.stderr + proc.stdout
    except subprocess.TimeoutExpired as exc:
        rc = None
        log = (exc.stderr or b"").decode(errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
    elapsed = time.monotonic() - start

    problems = []
    if rc is None:
        problems.append(f"timed out after {timeout}s (no connection, unsupported /management, or stuck delivery)")
    elif rc != 0:
        problems.append(f"omq exited {rc}")
    consumed = int(m.group(1)) if (m := CONSUMED.search(log)) else 0
    confirmed = int(m.group(1)) if (m := CONFIRMED.search(log)) else 0
    if consumed != n:
        problems.append(f"consumed {consumed}/{n}")
    if confirmed != n:
        problems.append(f"confirmed {confirmed}/{n}")
    if gaps := log.count("gap in sequence"):
        problems.append(f"{gaps} gap(s)")
    if ooo := log.count("out-of-order message"):
        problems.append(f"{ooo} out-of-order message(s)")
    return problems, log, elapsed


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("omq")
    ap.add_argument("junit")
    ap.add_argument("--uri", default="amqp://guest:guest@localhost:5672/")
    ap.add_argument("-n", type=int, default=1000)
    ap.add_argument("--timeout", type=int, default=60)
    args = ap.parse_args()

    suite = ET.Element("testsuite", name="omq")
    failures = 0
    for name, cmd in SCENARIOS:
        for qt in QUEUE_TYPES:
            queue = f"omq-{name}-{qt}"
            problems, log, elapsed = run(args.omq, args.uri, args.n, cmd, qt, queue, args.timeout)
            case = ET.SubElement(suite, "testcase", classname=f"omq.{qt}", name=name, time=f"{elapsed:.2f}")
            status = "PASS" if not problems else "FAIL"
            print(f"{status} {qt}/{name} ({elapsed:.1f}s){': ' + '; '.join(problems) if problems else ''}", flush=True)
            if problems:
                failures += 1
                fail = ET.SubElement(case, "failure", message="; ".join(problems))
                fail.text = log[-4000:]
    suite.set("tests", str(len(SCENARIOS) * len(QUEUE_TYPES)))
    suite.set("failures", str(failures))
    ET.ElementTree(suite).write(args.junit, encoding="utf-8", xml_declaration=True)


if __name__ == "__main__":
    main()
