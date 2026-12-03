up:
	docker compose up -d

otel:
	docker compose --profile otel up -d

reset:
	docker compose down -v && docker compose up -d

dev:
	PGSHARD_DEBUG=1 go run ./cmd/pgshard

build:
	go build ./...

test:
	go test ./...

race:
	go test -race ./...

lint:
	go vet ./...
	staticcheck ./...

.PHONY: bench
bench:
	@set -eu; \
	project="pgshard-bench-$$$$"; \
	trap 'docker compose -p "$$project" -f bench/compose.yaml down --volumes' 0; \
	trap 'exit 130' INT; trap 'exit 143' TERM; \
	docker compose -p "$$project" -f bench/compose.yaml run --rm bench
