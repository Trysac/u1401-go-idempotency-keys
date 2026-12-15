# Architecture

## Purpose

`github.com/Trysac/u1401-go-idempotency-keys` is a Go library (package `goidempotencykeys`) that provides Idempotency-Key middleware for `net/http`. It deduplicates repeated POST requests, stores responses in Redis with a TTL and resolves races between replicas through an atomic Redis Lua script.

## Shape

```text
caller code --> package goidempotencykeys (repository root)
                    |
                    +-- net/http middleware (Handler)
                    +-- Redis state via github.com/redis/go-redis/v9
                    +-- internal/ (optional private helpers)
```

- **Public API**: every exported identifier of the root package, summarized in the README. Unexported identifiers and `internal/` packages may change without a major version.
- **Errors**: invalid configuration returns an error; exported errors can be tested with `errors.Is`. Every error carries a stable code.
- **State**: the key claim, completion and lock expiry are performed in Redis by one script, so concurrent replicas see one consistent state.
- **Side effects**: only Redis access, through the client supplied in `Config.Client`.

## Quality contract

The quality gates are `go vet` and `go test -race ./...`. See [TESTING.md](TESTING.md).

## Decisions

Architecture decisions are recorded in [decisions/](decisions/) as numbered ADRs.
