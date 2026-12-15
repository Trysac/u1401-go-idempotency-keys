package goidempotencykeys

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultHeaderName is the request header that carries the idempotency key.
const DefaultHeaderName = "Idempotency-Key"

// ReplayHeader is set to "true" on every replayed response.
const ReplayHeader = "Idempotent-Replayed"

// DefaultKeyPrefix is the default prefix of the Redis keys.
const DefaultKeyPrefix = "idem:"

// DefaultResponseTTL is how long a stored response is kept by default.
const DefaultResponseTTL = 24 * time.Hour

// DefaultLockTTL is how long a claimed key stays locked without a stored response by default.
const DefaultLockTTL = 30 * time.Second

// DefaultPollInterval is the pause between polls while waiting for another request by default.
const DefaultPollInterval = 50 * time.Millisecond

// DefaultMaxKeyLength is the default maximum length of the idempotency key.
const DefaultMaxKeyLength = 255

// DefaultMaxBodyBytes is the default maximum request body size (1 MiB).
const DefaultMaxBodyBytes = 1 << 20

// DefaultMaxResponseBytes is the default maximum size of a stored response body (1 MiB).
const DefaultMaxResponseBytes = 1 << 20

const maxKeyLengthCeiling = 1024

const maxPrefixLength = 64

const maxHeaderBytes = 64 << 10

const recordSlack = 4096

const maxLogBytes = 200

const storeTimeout = 5 * time.Second

const tokenBytes = 16

// FailurePolicy decides what happens when Redis cannot be used.
type FailurePolicy int

const (
	// FailClosed answers 503 and does not run the handler when Redis fails. It is the zero value.
	FailClosed FailurePolicy = iota

	// FailOpen runs the handler without idempotency protection when Redis fails.
	FailOpen
)

// String returns the policy name.
func (p FailurePolicy) String() string {
	switch p {
	case FailClosed:
		return "fail-closed"
	case FailOpen:
		return "fail-open"
	}
	return "unknown"
}

// Config configures the middleware. Only Client is required; zero values select the defaults.
type Config struct {
	// Client is the Redis client. Any go-redis client that supports scripting works.
	Client redis.Cmdable

	// KeyPrefix is prepended to every Redis key (default DefaultKeyPrefix, at most 64 bytes).
	KeyPrefix string

	// HeaderName is the request header with the key (default DefaultHeaderName).
	HeaderName string

	// Methods lists the HTTP methods that are deduplicated (default POST and PATCH).
	Methods []string

	// RequireKey answers 400 when a deduplicated request has no key; otherwise it passes through.
	RequireKey bool

	// ResponseTTL is how long a stored response is kept (default 24h).
	ResponseTTL time.Duration

	// LockTTL is the lock expiry of a claimed key: if the handler never finishes, the key is
	// usable again after LockTTL (default 30s). Set it above the longest handler duration.
	LockTTL time.Duration

	// WaitTimeout is how long a request that finds the key in flight waits for the first
	// response. Zero (default) answers 409 with Retry-After immediately.
	WaitTimeout time.Duration

	// PollInterval is the pause between polls while waiting (default 50ms).
	PollInterval time.Duration

	// FailurePolicy selects fail-closed (default) or fail-open behaviour on Redis errors.
	FailurePolicy FailurePolicy

	// MaxKeyLength limits the key length (default 255, at most 1024).
	MaxKeyLength int

	// MaxBodyBytes limits the request body (default 1 MiB); larger bodies get 413.
	MaxBodyBytes int64

	// MaxResponseBytes limits the stored response body (default 1 MiB). A larger response is
	// delivered to the client but not stored, and the key is released.
	MaxResponseBytes int

	// CacheServerErrors also stores 5xx responses. By default they are not stored and the key is
	// released so the client can retry.
	CacheServerErrors bool

	// SkipHeaders lists extra response headers that are not stored. Hop-by-hop headers and
	// Set-Cookie are never stored.
	SkipHeaders []string

	// Scope optionally partitions keys, for example per tenant or user.
	Scope func(r *http.Request) string

	// Clock returns the current time (default time.Now); it drives the wait deadline.
	Clock func() time.Time

	// Sleep pauses between polls and must honour ctx (default: a timer).
	Sleep func(ctx context.Context, d time.Duration) error

	// Rand is the source of lock tokens (default crypto/rand).
	Rand io.Reader

	// Logger receives warnings without keys or bodies (default: discarded).
	Logger *slog.Logger
}

// Middleware deduplicates requests by idempotency key. Create it with New.
type Middleware struct {
	client redis.Cmdable

	cfg Config

	methods map[string]struct{}

	skip map[string]struct{}

	logger *slog.Logger

	maxRecord int
}

var alwaysSkipped = []string{"connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade", "set-cookie", "idempotent-replayed"}

func orDefault[T comparable](v, def T) T {
	var zero T
	if v == zero {
		return def
	}
	return v
}

// New validates cfg, applies the defaults and returns the middleware. Errors have the code
// CodeInvalidConfig.
func New(cfg Config) (*Middleware, error) {
	if cfg.Client == nil {
		return nil, newError(CodeInvalidConfig, "Client is required", nil)
	}
	if cfg.ResponseTTL < 0 || cfg.LockTTL < 0 || cfg.WaitTimeout < 0 || cfg.PollInterval < 0 {
		return nil, newError(CodeInvalidConfig, "durations must not be negative", nil)
	}
	if cfg.MaxKeyLength < 0 || cfg.MaxBodyBytes < 0 || cfg.MaxResponseBytes < 0 {
		return nil, newError(CodeInvalidConfig, "size limits must not be negative", nil)
	}
	cfg.KeyPrefix = orDefault(cfg.KeyPrefix, DefaultKeyPrefix)
	cfg.HeaderName = orDefault(cfg.HeaderName, DefaultHeaderName)
	cfg.ResponseTTL = orDefault(cfg.ResponseTTL, DefaultResponseTTL)
	cfg.LockTTL = orDefault(cfg.LockTTL, DefaultLockTTL)
	cfg.PollInterval = orDefault(cfg.PollInterval, DefaultPollInterval)
	cfg.MaxKeyLength = orDefault(cfg.MaxKeyLength, DefaultMaxKeyLength)
	cfg.MaxBodyBytes = orDefault(cfg.MaxBodyBytes, DefaultMaxBodyBytes)
	cfg.MaxResponseBytes = orDefault(cfg.MaxResponseBytes, DefaultMaxResponseBytes)
	if len(cfg.KeyPrefix) > maxPrefixLength || !validHeaderName(cfg.HeaderName) || cfg.MaxKeyLength > maxKeyLengthCeiling {
		return nil, newError(CodeInvalidConfig, "KeyPrefix, HeaderName or MaxKeyLength is out of range", nil)
	}
	if cfg.ResponseTTL < time.Millisecond || cfg.LockTTL < time.Millisecond {
		return nil, newError(CodeInvalidConfig, "ResponseTTL and LockTTL must be at least one millisecond", nil)
	}
	if cfg.FailurePolicy != FailClosed && cfg.FailurePolicy != FailOpen {
		return nil, newError(CodeInvalidConfig, "FailurePolicy is unknown", nil)
	}
	methods, err := buildMethods(cfg.Methods)
	if err != nil {
		return nil, err
	}
	cfg.HeaderName = http.CanonicalHeaderKey(cfg.HeaderName)
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.Sleep == nil {
		cfg.Sleep = sleepContext
	}
	if cfg.Rand == nil {
		cfg.Rand = rand.Reader
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	encodedBody := base64.StdEncoding.EncodedLen(cfg.MaxResponseBytes)
	headerRoom := maxHeaderBytes * 6
	m := &Middleware{}
	m.client = cfg.Client
	m.methods = methods
	m.skip = buildSkip(cfg.SkipHeaders)
	m.logger = logger
	m.maxRecord = encodedBody + headerRoom + recordSlack
	cfg.Methods = nil
	cfg.SkipHeaders = nil
	m.cfg = cfg
	return m, nil
}

func buildMethods(list []string) (map[string]struct{}, error) {
	if len(list) == 0 {
		list = []string{http.MethodPost, http.MethodPatch}
	}
	set := make(map[string]struct{}, len(list))
	for _, name := range list {
		name = strings.ToUpper(strings.TrimSpace(name))
		if name == "" {
			return nil, newError(CodeInvalidConfig, "Methods must not contain an empty name", nil)
		}
		set[name] = struct{}{}
	}
	return set, nil
}

func buildSkip(extra []string) map[string]struct{} {
	set := make(map[string]struct{}, len(alwaysSkipped)+len(extra))
	for _, name := range alwaysSkipped {
		set[name] = struct{}{}
	}
	for _, name := range extra {
		set[strings.ToLower(strings.TrimSpace(name))] = struct{}{}
	}
	return set
}

func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		letter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		digit := c >= '0' && c <= '9'
		if !letter && !digit && c != '-' && c != '_' {
			return false
		}
	}
	return true
}

func validKey(key string, limit int) bool {
	if key == "" || len(key) > limit {
		return false
	}
	for i := 0; i < len(key); i++ {
		if c := key[i]; c < 0x21 || c > 0x7e {
			return false
		}
	}
	return true
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func hexSum(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		_, _ = io.WriteString(h, part)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Handler wraps next. Requests whose method is not configured pass through untouched. Responses
// are buffered in memory (up to MaxResponseBytes) until they are stored, so handlers that stream
// switch to pass-through mode and are not deduplicated.
func (m *Middleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := m.methods[r.Method]; !ok {
			next.ServeHTTP(w, r)
			return
		}
		values := r.Header.Values(m.cfg.HeaderName)
		if len(values) == 0 {
			if m.cfg.RequireKey {
				writeError(w, http.StatusBadRequest, CodeMissingKey, "the idempotency key header is required", "")
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		if len(values) > 1 || !validKey(values[0], m.cfg.MaxKeyLength) {
			writeError(w, http.StatusBadRequest, CodeInvalidKey, "the idempotency key header is invalid", "")
			return
		}
		m.handle(w, r, next, values[0])
	})
}

func (m *Middleware) readBody(r *http.Request) ([]byte, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, m.cfg.MaxBodyBytes+1))
	if err != nil {
		return nil, newError(CodeInvalidBody, "the request body cannot be read", err)
	}
	if int64(len(data)) > m.cfg.MaxBodyBytes {
		return nil, newError(CodeBodyTooLarge, "the request body exceeds the size limit", nil)
	}
	return data, nil
}

func (m *Middleware) handle(w http.ResponseWriter, r *http.Request, next http.Handler, key string) {
	body, err := m.readBody(r)
	if err != nil {
		status := http.StatusBadRequest
		if ErrorCode(err) == CodeBodyTooLarge {
			status = http.StatusRequestEntityTooLarge
		}
		writeError(w, status, ErrorCode(err), "the request body was rejected", "")
		return
	}
	r = r.WithContext(r.Context())
	r.Body = io.NopCloser(bytes.NewReader(body))
	ctx := r.Context()
	scope := ""
	if m.cfg.Scope != nil {
		scope = m.cfg.Scope(r)
	}
	rkey := m.cfg.KeyPrefix + hexSum(scope, "\x00", key)
	fp := hexSum(r.Method, "\x00", r.URL.RequestURI(), "\x00", string(body))
	token, err := m.newToken()
	if err != nil {
		m.degrade(w, r, next, err)
		return
	}
	deadline := m.cfg.Clock().Add(m.cfg.WaitTimeout)
	for {
		res, err := m.claim(ctx, rkey, fp, token)
		if err != nil {
			m.degrade(w, r, next, err)
			return
		}
		switch res.kind {
		case claimGranted:
			m.execute(w, r, next, rkey, fp, token)
			return
		case claimReplay:
			if err := m.replay(w, res.payload); err != nil {
				m.degrade(w, r, next, err)
			}
			return
		case claimMismatch:
			writeError(w, http.StatusUnprocessableEntity, CodeKeyMismatch, "the idempotency key was already used with a different request", "")
			return
		}
		remaining := deadline.Sub(m.cfg.Clock())
		if m.cfg.WaitTimeout == 0 || remaining <= 0 {
			writeError(w, http.StatusConflict, CodeInFlight, "a request with this idempotency key is still being processed", retryAfterSeconds(res.ttl))
			return
		}
		if err := m.cfg.Sleep(ctx, min(m.cfg.PollInterval, remaining)); err != nil {
			writeError(w, http.StatusServiceUnavailable, CodeCanceled, "the request was canceled while waiting for the idempotency key", "")
			return
		}
	}
}

func (m *Middleware) newToken() (string, error) {
	var buf [tokenBytes]byte
	if _, err := io.ReadFull(m.cfg.Rand, buf[:]); err != nil {
		return "", newError(CodeInternal, "cannot generate a lock token", err)
	}
	return hex.EncodeToString(buf[:]), nil
}

// detached returns a context that outlives the request, so a client that disconnects after the
// handler ran cannot prevent the response from being stored or the lock from being released.
func (m *Middleware) detached(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(r.Context()), storeTimeout)
}

func (m *Middleware) execute(w http.ResponseWriter, r *http.Request, next http.Handler, key, fp, token string) {
	bw := newBufferedWriter(w, m.cfg.MaxResponseBytes)
	finished := false
	defer func() {
		if !finished {
			ctx, cancel := m.detached(r)
			defer cancel()
			m.release(ctx, key, token)
		}
	}()
	next.ServeHTTP(bw, r)
	finished = true
	m.finish(r, bw, key, fp, token)
}

func (m *Middleware) finish(r *http.Request, bw *bufferedWriter, key, fp, token string) {
	bw.WriteHeader(http.StatusOK)
	ctx, cancel := m.detached(r)
	defer cancel()
	stored := false
	if !bw.passthrough && (bw.status < 500 || m.cfg.CacheServerErrors) {
		if data, ok := m.encodeRecord(bw); ok {
			if err := m.complete(ctx, key, fp, token, data); err != nil {
				m.logFailure("complete", err)
			} else {
				stored = true
			}
		}
	}
	if !stored {
		m.release(ctx, key, token)
	}
	bw.commit()
}

func (m *Middleware) encodeRecord(bw *bufferedWriter) ([]byte, bool) {
	headers := make(map[string][]string, len(bw.snapshot))
	size := 0
	for name, values := range bw.snapshot {
		if _, skip := m.skip[strings.ToLower(name)]; skip {
			continue
		}
		headers[name] = values
		size += len(name)
		for _, v := range values {
			size += len(v)
		}
	}
	if size > maxHeaderBytes {
		return nil, false
	}
	// Marshalling a struct of ints, strings and bytes cannot fail.
	data, _ := json.Marshal(record{Status: bw.status, Header: headers, Body: bw.body.Bytes()})
	return data, true
}

func (m *Middleware) replay(w http.ResponseWriter, payload string) error {
	if len(payload) > m.maxRecord {
		return newError(CodeCorruptRecord, "the stored response exceeds the size limit", nil)
	}
	var rec record
	if err := json.Unmarshal([]byte(payload), &rec); err != nil {
		return newError(CodeCorruptRecord, "the stored response is not valid", err)
	}
	if rec.Status < 200 || rec.Status > 599 {
		return newError(CodeCorruptRecord, "the stored response has an invalid status", nil)
	}
	h := w.Header()
	for name, values := range rec.Header {
		if _, skip := m.skip[strings.ToLower(name)]; skip {
			continue
		}
		for _, v := range values {
			h.Add(name, v)
		}
	}
	h.Set(ReplayHeader, "true")
	w.WriteHeader(rec.Status)
	_, _ = w.Write(rec.Body)
	return nil
}

// degrade applies the failure policy when the store cannot be used before the handler ran.
func (m *Middleware) degrade(w http.ResponseWriter, r *http.Request, next http.Handler, err error) {
	m.logFailure("claim", err)
	if m.cfg.FailurePolicy == FailOpen {
		next.ServeHTTP(w, r)
		return
	}
	writeError(w, http.StatusServiceUnavailable, CodeStore, "the idempotency store is unavailable", "")
}

func (m *Middleware) logFailure(op string, err error) {
	m.logger.Warn("idempotency store operation failed", "op", op, "code", ErrorCode(err), "policy", m.cfg.FailurePolicy.String(), "cause", cause(err))
}

func cause(err error) string {
	var e *Error
	if errors.As(err, &e) && e.Err != nil {
		err = e.Err
	}
	return truncate(err.Error(), maxLogBytes)
}

func truncate(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	return strings.ToValidUTF8(s[:limit], "")
}

func retryAfterSeconds(d time.Duration) string {
	secs := int(d / time.Second)
	if d%time.Second != 0 {
		secs++
	}
	if secs < 1 {
		secs = 1
	}
	return strconv.Itoa(secs)
}

type errorBody struct {
	Error string `json:"error"`

	Code string `json:"code"`
}

func writeError(w http.ResponseWriter, status int, code, message, retryAfter string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if retryAfter != "" {
		w.Header().Set("Retry-After", retryAfter)
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorBody{Error: message, Code: code})
}
