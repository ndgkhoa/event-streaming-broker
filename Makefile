GOLANGCI_LINT := go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0
GOVULNCHECK := go run golang.org/x/vuln/cmd/govulncheck@v1.11.0
COMMITLINT := go run github.com/conventionalcommit/commitlint@v0.13.0
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

.PHONY: setup tidy commitlint build check lint test chaos fuzz vuln image cluster cluster-down

setup:
	git config core.hooksPath .githooks

commitlint:
	$(COMMITLINT) lint --config .commitlint.yaml

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o bin/broker ./cmd/broker

check: tidy lint test vuln

tidy:
	go mod tidy -diff

lint:
	$(GOLANGCI_LINT) run

test:
	go test -race -timeout 5m ./...

chaos:
	BROKER_CHAOS_DURATION=$(or $(DURATION),2m) go test -race -v -count=1 -timeout 30m ./test/chaos

fuzz:
	go test ./internal/storage -run '^$$' -fuzz FuzzReadFrame -fuzztime $(or $(DURATION),30s)
	go test ./internal/record -run '^$$' -fuzz FuzzDecode -fuzztime $(or $(DURATION),30s)
	go test ./internal/wire -run '^$$' -fuzz FuzzDecodeMessages -fuzztime $(or $(DURATION),30s)

vuln:
	$(GOVULNCHECK) ./...

image:
	docker build -f deploy/Dockerfile --build-arg VERSION=$(VERSION) -t event-streaming-broker:local .

cluster: image
	docker compose -f deploy/compose.yaml up -d --wait

cluster-down:
	docker compose -f deploy/compose.yaml down -v
