#!/usr/bin/env bash
set -euo pipefail
bash .github/scripts/check-boundaries.sh
unformatted=$(gofmt -l $(git ls-files '*.go'))
if [ -n "$unformatted" ]; then
  echo "These files are not gofmt-formatted:" >&2
  echo "$unformatted" >&2
  exit 1
fi
go mod verify
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 run ./eventbus/...
go build ./...
go test -race -count=1 -timeout=180s ./...
go test -count=1 -run '^TestAllocBudgets$' ./eventbus/
bash .github/scripts/check-coverage.sh
bash .github/scripts/check-coverage-nats.sh
go vet ./...
go mod tidy
git diff --exit-code -- go.mod go.sum
