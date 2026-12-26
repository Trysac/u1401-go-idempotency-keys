# Security notes

## Threat model

`github.com/Trysac/u1401-go-idempotency-keys` is a library that stores HTTP responses in Redis. It performs no network listening itself; the caller's server does.

Defended:

- **Duplicate execution from client retries**: the same key with the same method, path, query and body replays the stored response instead of running the handler again.
- **Concurrent duplicates across replicas**: the key is claimed atomically in Redis with one Lua script; in-flight duplicates receive 409 with `Retry-After` or wait up to `WaitTimeout`.
- **Key reuse with different content**: a different request under the same key gets 422.
- **Crashed handlers**: the in-flight lock expires after `LockTTL`, so the key is not blocked forever.
- **Stale writes**: completion is checked against the owner token, so an expired owner cannot overwrite a newer record.
- **Redis failures**: `FailClosed` (default) responds 503; `FailOpen` passes requests through; both are configurable.

Not defended:

- **Handlers slower than `LockTTL`**: the lock expires while the handler still runs, so a duplicate may execute the side effect again.
- **Fail-open outages**: while Redis is unavailable under `FailOpen`, duplicates are not deduplicated.
- **Responses that are not stored**: responses over `MaxResponseBytes`, streamed responses and responses with oversized headers are not stored, so retries re-execute the handler. 5xx responses are not stored unless `CacheServerErrors` is set.
- **Redis compromise or data loss**: stored responses and keys are only as trustworthy as the Redis instance.
- **Key-space abuse**: this library does not authenticate clients or rate-limit keys; callers must do so.
- **Supply chain**: a compromised dependency or CI action is not detected by the library itself.

## Publishing

Releases are git tags served through the Go module proxy and checksum database. No registry token is stored in the repository.

To report a vulnerability, see [SECURITY.md](../SECURITY.md).
