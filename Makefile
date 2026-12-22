.PHONY: check fmt vet lint test test-integration test-mutation

TEST_POSTGRES_URL ?= postgres://app_owner:test@localhost:55433/postgres?sslmode=disable

check: lint test test-integration

lint: fmt vet
	! git grep -n '//nolint' -- '*.go'
	! git ls-files '*.test.go' | grep .

fmt:
	test -z "$$(gofmt -l .)"

vet:
	go vet ./...
	go vet -tags=integration ./...

test:
	go test -race -shuffle=on -count=1 ./...

test-integration:   ## Postgres from TEST_POSTGRES_URL, or a container testkit starts
	TEST_POSTGRES_URL='$(TEST_POSTGRES_URL)' go test -race -shuffle=on -count=1 -tags=integration ./...

test-mutation:   ## slow; nightly (T16). Use a Postgres server of its own: mutated testkit code can break other runs on a shared one.
	TEST_POSTGRES_URL='$(TEST_POSTGRES_URL)' mewt run apperr auth database httpx migrate observability testkit
