#!/usr/bin/env bash
# The pinned Java client's Host uses just these two commands for restart().
# Never run a general control command or touch another job's broker.
set -euo pipefail
cd "${GITHUB_WORKSPACE:?missing conformance workspace}"
[[ $# = 3 && $1 = -n && -n $2 ]]
case "$3" in
  stop_app)
    timeout 25 python3 - <<'PY'
import os
from pathlib import Path
import select
import signal

pids = Path("amqp-sql.pid").read_text().splitlines()
host = Path("amqp-sql.pgdir").read_text().strip()
if len(set(pids)) != 2 or len(pids) != 2 or not host.startswith("/tmp/amqp-conformance."):
    raise SystemExit("invalid conformance job")
fds = []
for pid in pids:
    fd = os.pidfd_open(int(pid))
    proc = Path("/proc") / pid
    if (not (proc / "exe").samefile("bin/amqp-sql")
            or os.fsencode("PGHOST=" + host) not in (proc / "environ").read_bytes().split(b"\0")
            or b"--test-mode" not in (proc / "cmdline").read_bytes().split(b"\0")):
        raise SystemExit("broker identity mismatch")
    fds.append(fd)
for fd in fds:
    signal.pidfd_send_signal(fd, signal.SIGTERM)
for fd in fds:
    if not select.select([fd], [], [], 10)[0]:
        raise SystemExit("broker did not stop")
PY
    ;;
  start_app)
    exec timeout 45 "$GITHUB_WORKSPACE/conformance/start-broker.sh" resume bin/amqp-sql
    ;;
  *) exit 2 ;;
esac
