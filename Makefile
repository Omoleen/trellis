.PHONY: check fmt vet lint test test-integration test-mutation

# The core and each optional module (own go.mod).
MODULES := . rpcx examples/shop

TEST_POSTGRES_URL ?= postgres://app_owner:test@localhost:55433/postgres?sslmode=disable

check: lint test test-integration

lint: fmt vet
	set -e; for m in $(MODULES); do (cd $$m && if [ -f .golangci.yml ]; then golangci-lint run ./...; else golangci-lint run --config "$(CURDIR)/.golangci.yml" ./...; fi); done
	! git grep -n '//nolint' -- '*.go'
	! git ls-files '*.test.go' | grep .

fmt:
	test -z "$$(gofmt -l .)"

vet:
	set -e; for m in $(MODULES); do (cd $$m && go vet ./... && go vet -tags=integration ./...); done

test:
	set -e; for m in $(MODULES); do (cd $$m && go test -race -shuffle=on -count=1 ./...); done

test-integration:   ## Postgres from TEST_POSTGRES_URL, or a container testkit starts
	set -e; for m in $(MODULES); do (cd $$m && TEST_POSTGRES_URL='$(TEST_POSTGRES_URL)' go test -race -shuffle=on -count=1 -tags=integration ./...); done

# Each package is mutated with only its own tests: a full suite per mutant
# would not finish overnight.
MUTATION_PACKAGES := apperr timeutil paging fanout auth httpclient observability httpx cache ratelimit \
	pubsub instances idempotency migrate housekeeping events jobs app database archtest internal

test-mutation:   ## slow; nightly (T16). Use a Postgres server of its own: mutated code can break other runs on a shared one.
	set -e; for p in $(MUTATION_PACKAGES); do \
		TEST_POSTGRES_URL='$(TEST_POSTGRES_URL)' mewt run $$p --test.cmd "go test -count=1 -failfast -tags=integration ./$$p/..." --test.timeout 300; \
	done
	mewt status --format json > mutation-status.json
	go run ./cmd/trellis check-mutation-floor -status mutation-status.json -update .mutation-floor
