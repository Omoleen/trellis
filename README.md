# Trellis

A Go framework for modular-monolith products: a library that carries the
platform's guarantees (tenancy, transactions, jobs, events, auth, migrations,
testing) and, next, a generator for the app-owned code built on it.

The design spec lives outside this repository, in the Blueprint docs. Start with
its `RULES.md`.

## Status

Phase 1 (the core) is built and tested:

| Area | Packages |
|---|---|
| Errors, auth, HTTP | `apperr`, `auth`, `httpx` (router, problem+json, authentication, CORS, read-your-writes, recovery, access log, health) |
| Data | `database` (domain roles, RLS, strict domains, savepoints, hooks, read replicas), `database/backfill`, `migrate`, `migrations` (core) |
| Work | `jobs` (River and memory drivers, `jobstest`), `events` (event log, dispatcher), `housekeeping` |
| Runtime | `app` (Run, HTTP, queue, scheduler and dispatcher runners), `instances`, `observability` |
| Shared state | `pubsub` (postgres, memory), `cache` (memory, none), `ratelimit` (memory), `idempotency` |
| Utilities | `fanout`, `httpclient`, `paging`, `timeutil` |
| Testing and checks | `testkit`, `archtest`, `cmd/trellis` (add-migrations, check-migrations, check-queries, check-gate, check-mutation-floor) |
| Modules | `rpcx` (ConnectRPC: gRPC, gRPC-Web and Connect on the REST port) |

## Checks

```sh
make check            # lint (golangci-lint, gofmt, vet, no //nolint), unit and integration tests, every module
make test-mutation    # slow, nightly: mutation testing and the kill-rate floors (T16)
```

Integration tests need Docker, or `TEST_POSTGRES_URL` pointing at a Postgres
server whose superuser is `app_owner`.
