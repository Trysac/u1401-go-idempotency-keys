package goidempotencykeys

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Stored values are one string: a state byte, the 64 hex characters of the request fingerprint and
// then either the lock owner token (pending) or the JSON response record (done). The scripts below
// rely on that fixed layout: state = char 1, fingerprint = chars 2-65, rest = char 66 onwards.
const statePending = "P"

const stateDone = "D"

// claimScript atomically claims a key (SET NX with a lock expiry) or reports its current state.
var claimScript = redis.NewScript(`
local ok = redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2])
if ok then return {'claimed'} end
local cur = redis.call('GET', KEYS[1])
if not cur then return {'inflight', '0'} end
if string.sub(cur, 2, 65) ~= string.sub(ARGV[1], 2, 65) then return {'mismatch'} end
if string.sub(cur, 1, 1) == 'D' then return {'done', string.sub(cur, 66)} end
return {'inflight', tostring(redis.call('PTTL', KEYS[1]))}
`)

// completeScript replaces the pending lock by the stored response, only for the lock owner.
var completeScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if cur and string.sub(cur, 1, 1) == 'P' and string.sub(cur, 66) == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
  return 1
end
return 0
`)

// releaseScript deletes the pending lock, only for the lock owner.
var releaseScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if cur and string.sub(cur, 1, 1) == 'P' and string.sub(cur, 66) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`)

type claimKind int

const (
	claimGranted claimKind = iota + 1
	claimReplay
	claimMismatch
	claimInFlight
)

type claimResult struct {
	kind claimKind

	payload string

	ttl time.Duration
}

func (m *Middleware) claim(ctx context.Context, key, fp, token string) (claimResult, error) {
	value := statePending + fp + token
	reply, err := claimScript.Run(ctx, m.client, []string{key}, value, m.cfg.LockTTL.Milliseconds()).Slice()
	if err != nil {
		return claimResult{}, newError(CodeStore, "claim script failed", err)
	}
	if len(reply) == 0 {
		return claimResult{}, newError(CodeStore, "claim script returned an empty reply", nil)
	}
	name, _ := reply[0].(string)
	switch name {
	case "claimed":
		return claimResult{kind: claimGranted}, nil
	case "mismatch":
		return claimResult{kind: claimMismatch}, nil
	case "done":
		var payload string
		ok := false
		if len(reply) > 1 {
			payload, ok = reply[1].(string)
		}
		if !ok {
			return claimResult{}, newError(CodeStore, "claim script returned no stored response", nil)
		}
		return claimResult{kind: claimReplay, payload: payload}, nil
	case "inflight":
		return claimResult{kind: claimInFlight, ttl: parseTTL(reply)}, nil
	}
	return claimResult{}, newError(CodeStore, "claim script returned an unknown state", nil)
}

func parseTTL(reply []interface{}) time.Duration {
	if len(reply) < 2 {
		return 0
	}
	text, _ := reply[1].(string)
	millis, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0
	}
	return time.Duration(millis) * time.Millisecond
}

func (m *Middleware) complete(ctx context.Context, key, fp, token string, record []byte) error {
	value := stateDone + fp + string(record)
	n, err := completeScript.Run(ctx, m.client, []string{key}, token, value, m.cfg.ResponseTTL.Milliseconds()).Int64()
	if err != nil {
		return newError(CodeStore, "complete script failed", err)
	}
	if n != 1 {
		return newError(CodeLockLost, "the lock expired before the response was stored", nil)
	}
	return nil
}

func (m *Middleware) release(ctx context.Context, key, token string) {
	if err := releaseScript.Run(ctx, m.client, []string{key}, token).Err(); err != nil {
		m.logFailure("release", newError(CodeStore, "release script failed", err))
	}
}
