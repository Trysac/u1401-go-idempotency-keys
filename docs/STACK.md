# Stack

## Used

| Tool | Why |
|---|---|
| Go >= 1.23 | Oldest supported release line; one toolchain covers build, test and format. |
| Go modules | Built-in dependency management with checksum verification (`go.sum`). |
| go-redis v9 (`github.com/redis/go-redis/v9`) | Redis client used for the atomic claim script and stored responses. |
| miniredis v2 (test only) | In-memory Redis used by default in tests. |
| gofmt + go vet | The canonical formatter and static checks; no configuration to maintain. |
| go test (race detector, cover) | Built-in tests, runnable examples, race detection and coverage. |

## Discarded

| Tool | Why not |
|---|---|
| testify | The standard `testing` package keeps the test dependencies small. |
| golangci-lint | Large external tool; `go vet` is enough for a small library. Revisit via ADR. |
