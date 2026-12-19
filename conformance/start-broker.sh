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

for _ in $(seq 120); do
  if [ "$target" = rabbitmq ]; then
    docker exec rabbitmq rabbitmq-diagnostics -q check_port_connectivity > /dev/null 2>&1 && exit 0
  elif (exec 3<>/dev/tcp/127.0.0.1/5672) 2> /dev/null; then
    exit 0
  fi
  sleep 1
done
echo "broker $target did not start" >&2
[ "$target" = rabbitmq ] && docker logs rabbitmq >&2 || cat amqp-sql.log >&2 || true
exit 1
