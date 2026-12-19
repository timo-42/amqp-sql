#!/usr/bin/env bash
# Starts the broker under test on port 5672 and waits until it accepts
# connections.
#
#   start-broker.sh amqp-sql <path-to-binary>
#   start-broker.sh rabbitmq
set -euo pipefail

target=${1:?target: amqp-sql | rabbitmq}
RABBITMQ_IMAGE=${RABBITMQ_IMAGE:-rabbitmq:4.2}

case "$target" in
  amqp-sql)
    bin=${2:?path to amqp-sql binary}
    chmod +x "$bin"
    # [::] is dual-stack on Linux: clients use 127.0.0.1 (pika) and ::1 (amqplib).
    nohup "$bin" serve --listen '[::]:5672' > amqp-sql.log 2>&1 &
    echo $! > amqp-sql.pid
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
  python3 - <<'PY'
import socket, sys
try:
    s = socket.create_connection(("127.0.0.1", 5672), timeout=2)
    s.sendall(b"AMQP\x00\x00\x09\x01")
    sys.exit(0 if s.recv(1) == b"\x01" else 1)
except OSError:
    sys.exit(1)
PY
}

for _ in $(seq 120); do
  if [ "$target" = rabbitmq ]; then
    amqp_ready && exit 0
  elif (exec 3<>/dev/tcp/127.0.0.1/5672) 2> /dev/null; then
    exit 0
  fi
  sleep 1
done
echo "broker $target did not start" >&2
[ "$target" = rabbitmq ] && docker logs rabbitmq >&2 || cat amqp-sql.log >&2 || true
exit 1
