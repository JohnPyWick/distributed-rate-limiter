APP ?= gateway

.PHONY: build test run-gateway run-admin run-rule-sync run-throttle run-upstream compose-up compose-down bench

build:
	go build ./...

test:
	go test ./...

run-gateway:
	go run ./cmd/gateway

run-admin:
	go run ./cmd/admin

run-rule-sync:
	go run ./cmd/rule-sync-worker

run-throttle:
	go run ./cmd/throttle-worker

run-upstream:
	go run ./cmd/mock-upstream

compose-up:
	docker compose up --build

compose-down:
	docker compose down -v

bench:
	go run ./cmd/benchrunner
