// Package goidempotencykeys is a small, dependency-free Go library: Idempotency-key middleware on Redis: deduplicates repeated POSTs, stores the response with a TTL and resolves races between replicas
//
// The public API is every exported identifier of this root package. Functions are pure: they do
// no I/O, keep no global mutable state and report invalid input through returned errors.
package goidempotencykeys
