# go-idempotency-keys

[![Go Reference](https://pkg.go.dev/badge/github.com/Trysac/u1401-go-idempotency-keys.svg)](https://pkg.go.dev/github.com/Trysac/u1401-go-idempotency-keys)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Idempotency-Key middleware for `net/http`, backed by Redis: it deduplicates repeated POST requests, stores the response with a TTL and resolves races between replicas.

## Problem

Clients retry POST requests after timeouts, so a payment or an order can run twice. Replicas make this worse: two of them can start the same request at once. The middleware keys requests by the `Idempotency-Key` header and claims the key atomically with one Redis Lua script (`SET NX PX` plus a state prefix). The first response is stored with a TTL and replayed for duplicates. A repeat with the same key and a different method, path, query or body gets 422. A request still in flight gets 409 with `Retry-After`, or waits up to `WaitTimeout`.

## Install

```sh
go get github.com/Trysac/u1401-go-idempotency-keys
```

Requires Go 1.23 or newer. The only runtime dependency is `github.com/redis/go-redis/v9` (v9.x). `github.com/alicebob/miniredis/v2` (v2.x) is a test-only dependency.

## Usage

```go
package main

import ("log"; "net/http"; "github.com/redis/go-redis/v9"; goidempotencykeys "github.com/Trysac/u1401-go-idempotency-keys")

func main() {
	mw, err := goidempotencykeys.New(goidempotencykeys.Config{Client: redis.NewClient(&redis.Options{Addr: "localhost:6379"})})
	if err != nil { log.Fatal(err) }
	log.Fatal(http.ListenAndServe(":8080", mw.Handler(http.NotFoundHandler())))
}
```

## Public API

- `New(Config) (*Middleware, error)`: validates the configuration and returns the middleware. `Config.Client` is the Redis client.
- `(*Middleware).Handler(http.Handler) http.Handler`: wraps a handler with idempotency-key handling.
- `Config.FailurePolicy`: `FailClosed` (default, responds 503 on Redis errors) or `FailOpen` (passes the request through on Redis errors).
- `Config.WaitTimeout`: how long a duplicate of an in-flight request waits before it receives 409 with `Retry-After`.
- `Config.LockTTL`: expiry of the in-flight lock, so a crashed handler does not block a key forever.
- `Config.CacheServerErrors`: when set, 5xx responses are stored too; by default they are not.
- `Config.MaxResponseBytes`: upper bound on a stored response body.

Responses:

- First request with a key: the handler runs; status, headers and body are stored with a TTL.
- Repeat with the same key and the same request: the stored response is replayed with an `Idempotent-Replayed` header.
- Same key, different request: 422.
- Same key, request still in flight: 409 with `Retry-After`, or the request waits up to `WaitTimeout`.
- Redis error: 503 under `FailClosed`, pass-through under `FailOpen`.

Errors returned by Go functions carry a stable error code.

## Limits

- A response larger than `MaxResponseBytes`, a streamed response (one that calls `Flush`) and responses with oversized headers are passed through and are not stored. The in-flight lock is released, so a repeat of such a request runs the handler again.
- 5xx responses are not stored unless `CacheServerErrors` is set.
- If a handler runs longer than `LockTTL`, the lock expires and a duplicate may run the handler again. A stale owner cannot overwrite a newer stored record, because completion is checked against the owner token.
- Under `FailOpen`, requests are not deduplicated while Redis is unavailable.

## How to verify

```sh
go test -race ./...                                      # in-memory Redis (miniredis)
REDIS_URL=redis://localhost:6379/0 go test -race ./...   # against a real Redis
```

Tests that need to advance Redis time are skipped with a visible warning when `REDIS_URL` is set.

## Security

Threat model, defended and undefended risks: see [docs/SECURITY.md](docs/SECURITY.md).

## License

[MIT](LICENSE) (c) 2026 Miguel Gomez
