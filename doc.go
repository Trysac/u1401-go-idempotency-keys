// Package goidempotencykeys is idempotency-key middleware for net/http backed by Redis.
//
// Clients retry POST requests after timeouts, so a payment or an order can run twice, and replicas
// can start the same request at the same moment. The middleware keys each request by an
// Idempotency-Key header. The first request claims the key with one atomic Redis script, runs the
// handler and stores the response (status, headers, body) with a TTL. Later requests with the same
// key and the same request replay the stored response. A different request under the same key is
// rejected with 422. A request that is still in flight on another replica receives 409 with a
// Retry-After header, or waits up to a configured limit for the first response.
//
// Create the middleware with [New] and wrap a handler with [Middleware.Handler]. Redis failures are
// handled according to [FailurePolicy]. Every error exposes a stable code, see [Error] and [ErrorCode].
package goidempotencykeys
