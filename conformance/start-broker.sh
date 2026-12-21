#!/usr/bin/env bash
# Starts the broker under test on port 5672 and waits until it accepts
# connections.
#
#   start-broker.sh amqp-sql <path-to-binary> [--direct-amqp10]
#   start-broker.sh rabbitmq
set -euo pipefail

target=${1:?target: amqp-sql | rabbitmq}
RABBITMQ_IMAGE=${RABBITMQ_IMAGE:-rabbitmq:4.2}

case "$target" in
  amqp-sql|resume)
    bin=${2:?path to amqp-sql binary}
    chmod +x "$bin"
    # Isolate each job from the runner's default PostgreSQL instance.
    # Guest access is loopback-only. Both listeners share the database.
    if ! command -v initdb >/dev/null; then
      export PATH="/usr/lib/postgresql/16/bin:$PATH"
    fi
    PGUSER=$(id -un)
    export PGHOST PGUSER PGPORT=5432 PGDATABASE=postgres
    if [ "$target" = resume ]; then
      PGHOST=$(cat amqp-sql.pgdir)
      [[ "$PGHOST" = /tmp/amqp-conformance.* && -S "$PGHOST/.s.PGSQL.5432" ]]
    else
      PGHOST=$(mktemp -d /tmp/amqp-conformance.XXXXXXXX)
      printf '%s\n' "$PGHOST" > amqp-sql.pgdir
      timeout 60 initdb -D "$PGHOST/data" --auth-local=peer --auth-host=reject --encoding=UTF8 --no-locale
      pg_ctl -D "$PGHOST/data" -o "-h '' -k $PGHOST" -l "$PGHOST/server.log" -w -t 20 start
      : > amqp-sql.log
    fi
    pids=()
    cleanup_failed_start() {
      for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
      pg_ctl -D "$PGHOST/data" -m fast -w -t 20 stop
    }
    trap cleanup_failed_start EXIT
    if [ "$target" = amqp-sql ]; then "$bin" migrate; fi
    # Pika publishes a 15.7 MB body. Keep the 1 GiB message arena.
    for address in '127.0.0.1:5672' '[::1]:5672'; do
      nohup "$bin" serve --test-mode --postgres --max-message-size 16777216 \
        --message-buffers 64 --metrics off --listen "$address" </dev/null >> amqp-sql.log 2>&1 &
      pids+=("$!")
    done
    if [[ ${3:-} == --direct-amqp10 ]]; then
      for address in '127.0.0.1:5673' '[::1]:5673'; do
        nohup "$bin" serve --test-mode --allow-direct-amqp10 --postgres --metrics off \
          --listen "$address" </dev/null >> amqp-sql.log 2>&1 &
        pids+=("$!")
      done
    fi
    printf '%s\n' "${pids[@]}" > amqp-sql.pid
    ;;
  rabbitmq)
    docker run -d --name rabbitmq -p 5672:5672 "$RABBITMQ_IMAGE" > /dev/null
    ;;
  *)
    echo "unknown target: $target" >&2
    exit 2
    ;;
esac

# RabbitMQ is ready when it answers an AMQP 0-9-1 header with a method frame
# (connection.start). Do not use `docker exec rabbitmq-diagnostics` here: run
# as root before the server is up, it creates the Erlang cookie owned by root
# and the server then fails to boot with "eacces".
amqp_ready() {
  python3 - "$1" "${2:-5672}" <<'PY'
import socket, sys
try:
    s = socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=2)
    s.sendall(b"AMQP\x00\x00\x09\x01")
    sys.exit(0 if s.recv(1) == b"\x01" else 1)
except OSError:
    sys.exit(1)
PY
}

for _ in $(seq 120); do
  if [ "$target" = rabbitmq ]; then
    amqp_ready 127.0.0.1 && exit 0
  else
    for pid in "${pids[@]}"; do
      if ! kill -0 "$pid" 2>/dev/null; then
        cat amqp-sql.log >&2
        exit 1
      fi
    done
    if amqp_ready 127.0.0.1 && amqp_ready ::1 &&
        { [[ ${3:-} != --direct-amqp10 ]] || { amqp_ready 127.0.0.1 5673 && amqp_ready ::1 5673; }; }; then
      trap - EXIT
      exit 0
    fi
  fi
  sleep 1
done
echo "broker $target did not start" >&2
[ "$target" = rabbitmq ] && docker logs rabbitmq >&2 || cat amqp-sql.log >&2 || true
exit 1
