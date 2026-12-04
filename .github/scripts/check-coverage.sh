#!/usr/bin/env bash
# Coverage floors for ./eventbus/...
#
# Runs the plain unit tests (no -race, no build tags, no broker) and fails when
# a package is below its floor. Coverage of concurrent code varies slightly
# between runs and Go versions (measured: kafka 75.1-75.3, memory 85.0-85.2,
# redis 80.3-80.7), so a floor equal to a target would fail at random. Each
# package may therefore fall COVERAGE_TOLERANCE points below its floor.
#
# Floors only ever go up: raise one when its package improves, never lower it to
# make a failing change pass. Add tests instead.
set -euo pipefail

tolerance=${COVERAGE_TOLERANCE:-0.5}
module=github.com/thanhbvha/go-common/v2/eventbus

# package (relative to eventbus) floor
floors=(
  ".                88"  # core engine; plan floor 88
  "driver/memory    85"  # plan floor 85
  "driver/redis     80"  # plan floor 80
  "driver/kafka     75"  # plan floor 75
  "registry         85"
  "transport        95"  # plan floor 70; raised to 95 after naming/capacity tests (measured 99.0)
  # NATS: unit tests alone cover little because most tests need the embedded
  # JetStream server behind the `integration` tag, so this untagged floor only
  # pins today's value. The meaningful NATS floor (75%, embedded server, -race)
  # is enforced by check-coverage-nats.sh.
  "driver/nats      16"  # measured 16.7 after provisioning_test.go; was 11
)

output=$(go test -count=1 -cover ./eventbus/... 2>&1) || { echo "$output"; echo "check-coverage: tests failed" >&2; exit 1; }

status=0
for entry in "${floors[@]}"; do
  read -r pkg floor <<<"$entry"
  path="$module"
  [[ "$pkg" != "." ]] && path="$module/$pkg"
  line=$(grep -E "^ok[[:space:]]+${path}[[:space:]]" <<<"$output" || true)
  covered=$(sed -nE 's/.*coverage: ([0-9.]+)% of statements.*/\1/p' <<<"$line")
  if [[ -z "$covered" ]]; then
    echo "check-coverage: no coverage reported for $path" >&2
    status=1
    continue
  fi
  if awk -v c="$covered" -v f="$floor" -v t="$tolerance" 'BEGIN { exit !(c + t < f) }'; then
    printf 'FAIL %-14s %6s%% is below the floor of %s%% (tolerance %s)\n' "$pkg" "$covered" "$floor" "$tolerance" >&2
    status=1
  else
    printf 'ok   %-14s %6s%% (floor %s%%)\n' "$pkg" "$covered" "$floor"
  fi
done
exit "$status"
