# Project record

## Objective

Provide Idempotency-Key middleware for Go `net/http` servers backed by Redis. Repeated POST requests with the same key run the handler once; the stored response is replayed for duplicates, and concurrent duplicates across replicas wait for or replay it.

## Scope

- In scope: the public API documented in [README.md](../README.md): an `Idempotency-Key` middleware with a Redis store, a TTL, an atomic claim with lock expiry, 422 for a different request under the same key, 409 with `Retry-After` or waiting for in-flight requests, and a configurable fail-open or fail-closed policy for Redis errors.
- Out of scope: other storage backends, other HTTP frameworks, and any feature that needs dependencies or I/O beyond Redis without an accepted ADR.

## Timeline

| Date | Event |
|---|---|
| 2026 | Repository created from the factory utility template. |

## Effort metrics

Measured values only; a value that has not been measured stays "pending measurement".

| Metric | Value |
|---|---|
| Tokens (input / output) | 554850 / 111160 |
| Hours (human) | pending measurement |
| Cost (USD) | 0.8417 |

## Factory run u1401 (measured from API usage)

| Date (UTC) | Phase | Model | Batch | Input | Output | Cache write | Cache read | Cost (USD) |
|---|---|---|---|---|---|---|---|---|
| 2026-12-15 | generation | claude-sonnet-5-5 | yes | 1074 | 98058 | 5450 | 0 | 0.5023 |
| 2026-12-15 | fix-2 | claude-sonnet-5-5 | yes | 16 | 1069 | 37361 | 175990 | 0.0889 |
| 2026-12-15 | fix-3 | claude-sonnet-5-5 | yes | 14 | 776 | 34464 | 140916 | 0.0799 |
| 2026-12-15 | audit | claude-sonnet-5-5 | yes | 10 | 2065 | 31948 | 95749 | 0.0790 |
| 2026-12-15 | fix-4 | claude-sonnet-5-5 | yes | 14 | 2145 | 36055 | 135137 | 0.0896 |
| 2026-12-15 | docs | claude-haiku-5-5 | yes | 5930 | 7047 | 0 | 0 | 0.0021 |

Total: $0.8417. Prices: Anthropic list prices. Providers serve the current version of each model id, so the date tells which version answered; versions, launch stages and price sources per line are in the factory's model register (docs/MODELS.md).

### Run summary

| Field | Value |
|---|---|
| Configuration | config-1 |
| Generation model | claude-sonnet-5-5 |
| Generation effort | high |
| Fix rounds | 4 |
| Elapsed (queue to ready) | 173.9 min |

| Round | Gate results |
|---|---|
| 0 | format ok, vet ok, security ok, semgrep ok, tests failed |
| 1 | format ok, vet ok, security ok, semgrep ok, tests ok, docs ok, secrets ok, vulnerabilities failed |
| 2 | format ok, vet ok, security ok, semgrep ok, tests ok, docs ok, secrets ok, vulnerabilities failed |
| 3 | format ok, vet ok, security ok, semgrep ok, tests ok, docs ok, secrets ok, vulnerabilities ok, osv ok |
| 4 | format ok, vet ok, security ok, semgrep ok, tests ok, docs ok, secrets ok, vulnerabilities ok, osv ok |
