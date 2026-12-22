# Trellis

A Go framework for modular-monolith products: a library that carries the
platform's guarantees (tenancy, transactions, jobs, events, auth, migrations,
testing) and, later, a generator for the app-owned code built on it.

The design spec lives outside this repository, in the Blueprint docs. Start with
its `RULES.md`.

## Status

Phase 1. Done: `apperr`, `auth`, `database`, `database/backfill`, `events`, `httpx`, `jobs` (River driver, `jobstest`), `migrate`, `migrations`, `observability`, `testkit`; module `rpcx`.

## Tests

```sh
go test ./...                        # unit
go test -tags=integration ./...      # integration: needs Docker, or TEST_POSTGRES_URL
```
