# Testing

## Running

```sh
go test -race ./...                                      # in-memory Redis (miniredis)
REDIS_URL=redis://localhost:6379/0 go test -race ./...   # against a real Redis
```

## Policy

- Tests use miniredis by default, so they run offline. When `REDIS_URL` is set, they run against that real Redis.
- Tests that need to advance Redis time skip with a visible warning when `REDIS_URL` is set.
- Tests are deterministic: no dependence on test order.

## Coverage of behaviour

- First request with a key runs the handler and stores status, headers and body with a TTL.
- Repeat with the same key and request replays the stored response.
- Concurrency: many concurrent retries of the same key execute the handler once and all receive the same response.
- Different request body under the same key returns 422.
- In-flight duplicates receive 409 with `Retry-After` or wait up to the configured limit; both paths are tested.
- Lock expiry after a crashed handler is tested.
- `FailOpen` and `FailClosed` behaviour on Redis errors is tested in both directions.

## Layout

`<file>_test.go` sits next to the file it tests. Fixtures and golden files go in `testdata/`.
