# Checks (BASE §11.8) and the local stack (BASE §10.5).
SHELL := /bin/bash
COMPOSE := docker compose -f deploy/docker-compose.yml
# Host runs read .env.local; compose passes it to containers itself.
LOCAL_ENV := set -a && source .env.local && set +a &&

.PHONY: check lint generate test test-integration test-strict \
	deps dev up down logs psql reset-db migrate seed sample token

check: lint test test-integration ## what CI runs

lint:
	@test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)
	@! grep -rn --include='*.go' 'nolint' . || (echo "no //nolint: fix the code (BASE §11.8)" && exit 1)
	go vet ./...
	golangci-lint run ./...
	go tool trellis check-migrations migrations
	go tool trellis check-queries .
	@go tool sqlc diff || (echo "generated code is stale: make generate" && exit 1)

generate:
	go tool sqlc generate

test:
	go test -race -shuffle=on ./...

test-integration:  ## needs Docker, or TEST_POSTGRES_URL
	go test -race -shuffle=on -tags=integration ./...

test-strict:       ## every domain strict (D12): CI runs this too
	DB_STRICT_DOMAINS=billing,orders go test -race -tags=integration ./...

deps:              ## start dependencies
	$(COMPOSE) up -d --wait postgres otel idp

dev: deps migrate  ## dependencies in Docker, api + worker on the host with hot reload
	$(LOCAL_ENV) (go tool air -c .air.api.toml & go tool air -c .air.worker.toml & wait)

up:                ## everything in Docker, rebuilt on change
	$(COMPOSE) --profile app up --build --watch

down:
	$(COMPOSE) --profile app down

logs:
	$(COMPOSE) --profile app logs -f api worker

psql:
	$(COMPOSE) exec postgres psql -U app_owner shop

reset-db:          ## drop the local database volume and re-migrate
	$(COMPOSE) --profile app down -v && $(MAKE) deps migrate seed

migrate:
	$(LOCAL_ENV) go run ./cmd/migrate up

seed:
	$(LOCAL_ENV) go run ./cmd/seed

sample:            ## a sample tenant's orders (tenant 00000000-0000-4000-8000-000000000001)
	$(LOCAL_ENV) go run ./cmd/seed --sample

TENANT ?= 00000000-0000-4000-8000-000000000001
PERMS ?= orders.orders.read,orders.orders.write,billing.invoices.read,billing.invoices.void
token:             ## print a local token: make token [TENANT=<uuid>] [PERMS=a,b] [MODE=up]
	@go run ./internal/tools/devtoken -tenant $(TENANT) -perms $(PERMS) $(if $(filter up,$(MODE)),-host idp:8080)
