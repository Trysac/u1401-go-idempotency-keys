# Idempotency-key middleware

The package `goidempotencykeys` deduplicates repeated requests by an `Idempotency-Key` header,
stores the first response with a TTL in Redis and resolves races between replicas.

## Request flow

1. Requests whose method is not configured (default POST and PATCH) pass through. A request
   without the header passes through, or gets 400 when `RequireKey` is set.
2. The key must be 1 to `MaxKeyLength` (default 255, at most 1024) visible ASCII characters and
   given once. The body is read up to `MaxBodyBytes` (default 1 MiB), otherwise 413.
3. One Lua script claims the key: `SET key value NX PX lockTTL`. The value starts with a state
   byte (`P` pending, `D` done), then the SHA-256 of method, request URI and body, then the lock
   owner token or the stored response.
4. Outcomes: claimed (run the handler), done (replay the response with `Idempotent-Replayed: true`),
   different fingerprint (422), still pending (409 with `Retry-After`, or poll up to `WaitTimeout`).
5. After the handler returns, a second script replaces the pending value by the response only if
   the token still matches, so an owner whose lock expired cannot overwrite a newer record.
   The response is stored before it is sent to the client. A panic releases the lock.

The Redis key is `KeyPrefix + sha256(scope, key)`, so key characters cannot collide with scopes.

## Failure behaviour

| Situation | Result |
|---|---|
| Redis error before the handler runs | `FailClosed` (default): 503 `store_error`; `FailOpen`: the handler runs without protection |
| Redis error while storing the response | The response is still delivered; the lock expires after `LockTTL` |
| Handler crashed or hung | The key is usable again after `LockTTL` |
| 5xx response | Not stored unless `CacheServerErrors`; the key is released |
| Body over `MaxResponseBytes`, a `Flush` call, or more than 64 KiB of headers | Delivered, not stored, key released |
| Stored record that cannot be decoded | Treated as a store error, follows the policy |

The lock is not extended while a handler runs: set `LockTTL` above the longest handler duration.
Storing and releasing use a context that ignores the client's cancellation.

## Threat model

- Keys, bodies and responses are never logged. Log lines carry only the operation, the error code,
  the policy and a cause truncated to 200 bytes.
- `Set-Cookie`, hop-by-hop headers and `SkipHeaders` entries are not stored. Use `Scope` (for
  example a user ID) so two callers that pick the same key never see each other's responses.
- Error responses and `Error` messages are fixed strings without request data.
- Limits: key length, request body, stored response body, stored header size, stored record size on
  replay. There is no in-memory cache or store; all state lives in Redis with TTLs.

## How to verify

```
go vet ./...
go test -race -cover ./...
REDIS_URL=redis://localhost:6379/0 go test -race ./...
go run ./scripts/check
```

Without `REDIS_URL` the tests use an in-memory Redis fake (miniredis). With it they run against the
real server; tests that advance Redis time skip with a visible warning in that mode. Tests never
use the network otherwise.
