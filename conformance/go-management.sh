#!/usr/bin/env bash
# Run all three broker-facing topology test files from the pinned module.
set -euo pipefail

target=${1:?target: amqp-sql | rabbitmq}
case "$target" in
  amqp-sql|rabbitmq) ;;
  *) exit 2 ;;
esac
mkdir -p results
report="$PWD/results/go-management--$target.xml"
rm -f "$report"
module=github.com/rabbitmq/rabbitmq-amqp-go-client@v1.6.0
source_dir=$(timeout 120 go mod download -json "$module" |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["Dir"])')
cd "$source_dir"
# Leave test failures in JUnit for the ratchet and complete gates. Build
# failures and timeouts must still fail the job.
timeout 360 go test -count=1 -timeout=3m -run '^TestPkg$' ./pkg/rabbitmqamqp -args \
  -ginkgo.focus-file='amqp_(binding|exchange|queue)_test\.go$' \
  -ginkgo.no-color -ginkgo.junit-report="$report" ||
  { status=$?; [[ $status == 1 && -s "$report" ]] || exit "$status"; }
