#!/usr/bin/env python3
"""Conformance metric (ADR 0004).

Reads JUnit XML files named ``<suite>--<target>.xml`` from a results
directory, applies ``exclusions.toml``, compares the broker's pass counts
with ``baseline.json`` and writes:

- a Markdown summary (``--summary``, e.g. ``$GITHUB_STEP_SUMMARY``),
- machine-readable results (``--json``).

Checks (``--check``):
- ``ratchet``  fails if any suite passes fewer tests than its baseline.
- ``complete`` fails while any non-excluded test fails on the broker.
- ``none``     only reports.

Standard library only; Python >= 3.11.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import sys
import tomllib
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass, field
from pathlib import Path

BROKER = "amqp-sql"
REFERENCE = "rabbitmq"
REASONS = {
    "out-of-scope",      # ADR 0001: HTTP management, MQTT/STOMP, clustering, rabbitmqctl, ...
    "intentional-limit", # ADR 0002: e.g. message above max_message_size
    "reference-fails",   # also fails on the RabbitMQ reference
    "known-bug",         # needs `issue`
}


@dataclass
class Result:
    suite: str
    target: str
    ran: bool = False
    total: int = 0
    passed: int = 0
    failed: int = 0
    skipped: int = 0
    excluded: int = 0
    failures: list[str] = field(default_factory=list)

    @property
    def counted(self) -> int:
        """Tests that count towards the pass rate."""
        return self.total - self.skipped - self.excluded

    @property
    def rate(self) -> float:
        return self.passed / self.counted if self.counted else 0.0


def load_exclusions(path: Path) -> list[dict]:
    if not path.exists():
        return []
    entries = tomllib.loads(path.read_text()).get("exclude", [])
    for e in entries:
        missing = {"suite", "test", "reason"} - e.keys()
        if missing:
            sys.exit(f"exclusions.toml: entry {e} lacks {sorted(missing)}")
        if e["reason"] not in REASONS:
            sys.exit(f"exclusions.toml: {e['test']}: reason must be one of {sorted(REASONS)}")
        if e["reason"] == "known-bug" and not e.get("issue"):
            sys.exit(f"exclusions.toml: {e['test']}: known-bug needs an issue link")
    return entries


def is_excluded(suite: str, test_id: str, exclusions: list[dict]) -> bool:
    return any(e["suite"] == suite and fnmatch.fnmatchcase(test_id, e["test"]) for e in exclusions)


def parse(path: Path, suite: str, target: str, exclusions: list[dict]) -> Result:
    res = Result(suite, target, ran=True)
    try:
        root = ET.parse(path).getroot()
    except ET.ParseError as err:
        print(f"warning: {path}: {err}", file=sys.stderr)
        res.ran = False
        return res
    for case in root.iter("testcase"):
        test_id = f"{case.get('classname', '')}::{case.get('name', '')}".strip(":")
        res.total += 1
        if case.find("skipped") is not None:
            res.skipped += 1
        elif case.find("failure") is not None or case.find("error") is not None:
            if is_excluded(suite, test_id, exclusions):
                res.excluded += 1
            else:
                res.failed += 1
                res.failures.append(test_id)
        else:
            res.passed += 1
    return res


def collect(results_dir: Path, suites: list[str], exclusions: list[dict]) -> dict[tuple[str, str], Result]:
    out: dict[tuple[str, str], Result] = {}
    for suite in suites:
        for target in (BROKER, REFERENCE):
            files = sorted(results_dir.rglob(f"{suite}--{target}*.xml"))
            res = Result(suite, target)
            for f in files:
                part = parse(f, suite, target, exclusions)
                res.ran |= part.ran
                res.total += part.total
                res.passed += part.passed
                res.failed += part.failed
                res.skipped += part.skipped
                res.excluded += part.excluded
                res.failures += part.failures
            out[(suite, target)] = res
    return out


def pct(r: Result) -> str:
    return f"{100 * r.rate:.1f}%" if r.ran else "did not run"


def summary(results, baseline, suites) -> str:
    lines = [
        "## Conformance (ADR 0004)",
        "",
        "| Suite | amqp-sql passed | rate | baseline | Δ | RabbitMQ reference passed | excluded |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    tot_b = tot_bc = tot_r = tot_rc = 0
    for s in suites:
        b, r = results[(s, BROKER)], results[(s, REFERENCE)]
        base = baseline.get(s, {}).get("passed", 0)
        delta = b.passed - base
        sign = "🔺" if delta > 0 else ("🔻" if delta < 0 else "")
        lines.append(
            f"| {s} | {b.passed}/{b.counted} | {pct(b)} | {base} | {sign}{delta:+d} "
            f"| {r.passed}/{r.counted} ({pct(r)}) | {b.excluded} |"
        )
        tot_b += b.passed
        tot_bc += b.counted
        tot_r += r.passed
        tot_rc += r.counted
    rate = f"{100 * tot_b / tot_bc:.1f}%" if tot_bc else "n/a"
    lines += [
        f"| **total** | **{tot_b}/{tot_bc}** | **{rate}** | {sum(v.get('passed', 0) for v in baseline.values())} | "
        f"| {tot_r}/{tot_rc} | |",
        "",
    ]
    ref_failures = [(s, t) for s in suites for t in results[(s, REFERENCE)].failures]
    if ref_failures:
        lines += [
            "<details><summary>Tests failing on the RabbitMQ reference "
            f"({len(ref_failures)}) — candidates for `reason = \"reference-fails\"`</summary>",
            "",
            *[f"- `{s}`: `{t}`" for s, t in ref_failures[:200]],
            "",
            "</details>",
            "",
        ]
    return "\n".join(lines)


def main() -> int:
    here = Path(__file__).parent
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("results_dir", type=Path)
    ap.add_argument("--suites", default=str(here / "suites.txt"), type=Path)
    ap.add_argument("--exclusions", default=str(here / "exclusions.toml"), type=Path)
    ap.add_argument("--baseline", default=str(here / "baseline.json"), type=Path)
    ap.add_argument("--summary", type=Path, help="append Markdown summary here")
    ap.add_argument("--json", type=Path, help="write results JSON here")
    ap.add_argument("--check", choices=["none", "ratchet", "complete"], default="none")
    args = ap.parse_args()

    suites = [l.strip() for l in args.suites.read_text().splitlines() if l.strip() and not l.startswith("#")]
    exclusions = load_exclusions(args.exclusions)
    baseline = json.loads(args.baseline.read_text()) if args.baseline.exists() else {}
    results = collect(args.results_dir, suites, exclusions)

    md = summary(results, baseline, suites)
    print(md)
    if args.summary:
        with args.summary.open("a") as f:
            f.write(md + "\n")
    if args.json:
        args.json.write_text(json.dumps(
            {f"{s}--{t}": {**asdict(r), "rate": r.rate} for (s, t), r in results.items()}, indent=2) + "\n")

    status = 0
    if args.check == "ratchet":
        improved = {}
        for s in suites:
            b = results[(s, BROKER)]
            base = baseline.get(s, {}).get("passed", 0)
            if b.passed < base:
                print(f"::error::{s}: {b.passed} passed, baseline is {base} (regression)")
                status = 1
            improved[s] = {"passed": max(b.passed, base)}
        if status == 0 and improved != {s: {"passed": baseline.get(s, {}).get("passed", 0)} for s in suites}:
            print("::notice::Conformance improved. Raise the baseline by committing this "
                  "as conformance/baseline.json:\n" + json.dumps(improved, indent=2))
    elif args.check == "complete":
        for s in suites:
            b = results[(s, BROKER)]
            if not b.ran:
                print(f"::error::{s}: no results for {BROKER}")
                status = 1
            elif b.failed:
                print(f"::error::{s}: {b.failed} failing tests on {BROKER}")
                status = 1
    return status


if __name__ == "__main__":
    sys.exit(main())
