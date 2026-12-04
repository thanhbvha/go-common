#!/usr/bin/env bash
# NATS coverage floor with the embedded JetStream server.
#
# Almost all NATS driver code needs JetStream, so the plain unit run covers only
# ~11%. The integration-tagged tests start an in-process nats-server (no Docker,
# no external service), reach ~76.6% and pass under -race. This script runs them
# and enforces a floor on that number.
#
# Measured: 76.6-76.7% on Go 1.26.10 and 1.27.3, 11 runs including under load
# and 5 consecutive -count runs, wall time 28-47 seconds.
#
# The floor only goes up. Raise it when coverage improves; never lower it to make
# a failing change pass, add tests instead.
set -euo pipefail

floor=${NATS_COVERAGE_FLOOR:-75}
tolerance=${COVERAGE_TOLERANCE:-0.5}

output=$(go test -race -tags=integration -count=1 -cover -timeout 400s ./eventbus/driver/nats/ 2>&1) || {
  echo "$output"
  echo "check-coverage-nats: tests failed" >&2
  exit 1
}
echo "$output"

covered=$(sed -nE 's/.*coverage: ([0-9.]+)% of statements.*/\1/p' <<<"$output" | tail -1)
if [[ -z "$covered" ]]; then
  echo "check-coverage-nats: no coverage reported" >&2
  exit 1
fi
if awk -v c="$covered" -v f="$floor" -v t="$tolerance" 'BEGIN { exit !(c + t < f) }'; then
  printf 'FAIL driver/nats %s%% is below the floor of %s%% (tolerance %s)\n' "$covered" "$floor" "$tolerance" >&2
  exit 1
fi
printf 'ok   driver/nats %s%% (floor %s%%, embedded server, -race)\n' "$covered" "$floor"
