# Atomic claim with one Redis string value and Lua scripts

Status: accepted (generated, pending human review)

## Context

Clients retry POST requests and replicas can start the same request at once. The middleware needs an atomic claim that also tells a duplicate whether the key is pending, done or used with another request, and a lock expiry so a crashed handler cannot block a key forever.

## Decision

Each key is one Redis string whose value is a state byte, the SHA-256 request fingerprint and then a lock token (pending) or the JSON response (done). Three Lua scripts operate on it: claim (SET NX PX, otherwise report mismatch, done or in-flight with the remaining PTTL), complete and release (both only when the stored token matches). The lock TTL is the crash recovery. Waiting is polling the claim script with an injectable clock and sleep. Redis failures follow a FailurePolicy that defaults to fail-closed. Responses are buffered and stored before they are sent, and are not stored when they exceed the limits, are streamed or are 5xx (unless enabled).

## Consequences

Claim, replay and conflict detection are single atomic round trips and work on a single Redis or a cluster (one key per script). A stale owner can never overwrite a newer record. Handlers longer than LockTTL lose their lock, so LockTTL must be set above the longest handler. Streaming responses are not deduplicated. Polling costs one script call per interval for each waiting request. The code relies on Lua scripting being available, which miniredis and Redis both provide.
