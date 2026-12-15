package goidempotencykeys_test

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trysac/u1401-go-idempotency-keys"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

var twoHours = 2 * time.Hour

var tenSeconds = 10 * time.Second

var elevenSeconds = 11 * time.Second

var thirtySeconds = 30 * time.Second

var errBoom = errors.New("boom: connection refused")

const mib = 1 << 20

type env struct {
	client redis.Cmdable

	mr *miniredis.Miniredis
}

// newEnv returns an in-memory Redis fake, or a real Redis when REDIS_URL is set.
func newEnv(t *testing.T) *env {
	t.Helper()
	if url := os.Getenv("REDIS_URL"); url != "" {
		opts, err := redis.ParseURL(url)
		if err != nil {
			t.Fatalf("REDIS_URL is invalid: %v", err)
		}
		opts.PoolSize = 64
		c := redis.NewClient(opts)
		t.Cleanup(func() { _ = c.Close() })
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := c.Ping(ctx).Err(); err != nil {
			t.Skipf("WARNING: REDIS_URL is set but Redis is unreachable, skipping: %v", err)
		}
		return &env{client: c}
	}
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr(), PoolSize: 64})
	t.Cleanup(func() { _ = c.Close() })
	return &env{client: c, mr: mr}
}

func (e *env) needFake(t *testing.T) {
	t.Helper()
	if e.mr == nil {
		t.Skip("WARNING: this test advances Redis time and needs the in-memory fake (unset REDIS_URL)")
	}
}

func (e *env) onlyKey(t *testing.T) string {
	t.Helper()
	keys := e.mr.Keys()
	if len(keys) != 1 {
		t.Fatalf("expected exactly one Redis key, got %d", len(keys))
	}
	return keys[0]
}

func randomPrefix() string {
	var b [8]byte
	_, _ = crand.Read(b[:])
	return "test:" + hex.EncodeToString(b[:]) + ":"
}

func newWith(t *testing.T, client redis.Cmdable, mutate func(*goidempotencykeys.Config)) *goidempotencykeys.Middleware {
	t.Helper()
	cfg := goidempotencykeys.Config{Client: client, KeyPrefix: randomPrefix()}
	if mutate != nil {
		mutate(&cfg)
	}
	mw, err := goidempotencykeys.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return mw
}

func do(h http.Handler, method, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/orders", strings.NewReader(body))
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func post(h http.Handler, key, body string) *httptest.ResponseRecorder {
	return do(h, http.MethodPost, key, body)
}

func async(h http.Handler, key, body string) <-chan *httptest.ResponseRecorder {
	ch := make(chan *httptest.ResponseRecorder, 1)
	go func() { ch <- post(h, key, body) }()
	return ch
}

func recv(t *testing.T, ch <-chan *httptest.ResponseRecorder) *httptest.ResponseRecorder {
	t.Helper()
	select {
	case rec := <-ch:
		return rec
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for a response")
		return nil
	}
}

func errCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var body struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("error body is not JSON: %v", err)
	}
	return body.Code
}

type app struct {
	calls atomic.Int32

	delay time.Duration
}

func (a *app) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n := a.calls.Add(1)
	body, _ := io.ReadAll(r.Body)
	time.Sleep(a.delay)
	w.Header().Set("X-Call", strconv.Itoa(int(n)))
	w.WriteHeader(http.StatusCreated)
	fmt.Fprintf(w, "created-%d:%s", n, body)
}

type blockingApp struct {
	calls atomic.Int32

	started chan struct{}

	release chan struct{}
}

func newBlockingApp() *blockingApp {
	return &blockingApp{started: make(chan struct{}, 1), release: make(chan struct{})}
}

func (a *blockingApp) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n := a.calls.Add(1)
	if n == 1 {
		a.started <- struct{}{}
		<-a.release
	}
	w.WriteHeader(http.StatusCreated)
	fmt.Fprintf(w, "done-%d", n)
}

func waitStarted(t *testing.T, a *blockingApp) {
	t.Helper()
	select {
	case <-a.started:
	case <-time.After(10 * time.Second):
		t.Fatal("the first handler did not start")
	}
}

func countingHandler(calls *atomic.Int32, fn func(n int32, w http.ResponseWriter)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fn(calls.Add(1), w)
	})
}

type fakeClock struct {
	mu sync.Mutex

	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// flakyClient delegates the first failAfter script calls and fails every later one.
type flakyClient struct {
	redis.Cmdable

	failAfter int32

	n atomic.Int32
}

func failedCmd(ctx context.Context) *redis.Cmd {
	cmd := redis.NewCmd(ctx)
	cmd.SetErr(errBoom)
	return cmd
}

func (f *flakyClient) EvalSha(ctx context.Context, sha string, keys []string, args ...interface{}) *redis.Cmd {
	if f.n.Add(1) > f.failAfter {
		return failedCmd(ctx)
	}
	return f.Cmdable.EvalSha(ctx, sha, keys, args...)
}

func (f *flakyClient) Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd {
	if f.n.Load() > f.failAfter {
		return failedCmd(ctx)
	}
	return f.Cmdable.Eval(ctx, script, keys, args...)
}

// replyClient answers every script call with a fixed reply.
type replyClient struct {
	redis.Cmdable

	reply interface{}
}

func (c *replyClient) EvalSha(ctx context.Context, sha string, keys []string, args ...interface{}) *redis.Cmd {
	cmd := redis.NewCmd(ctx)
	cmd.SetVal(c.reply)
	return cmd
}

func (c *replyClient) Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd {
	return c.EvalSha(ctx, script, keys)
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) {
	return 0, errBoom
}

func TestFirstRequestRunsHandlerAndLaterRequestsReplay(t *testing.T) {
	e := newEnv(t)
	a := &app{}
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) { c.ResponseTTL = time.Hour }).Handler(a)
	first := post(h, "key-1", `{"amount":10}`)
	if first.Code != http.StatusCreated || first.Body.String() != `created-1:{"amount":10}` {
		t.Fatalf("first response = %d %q", first.Code, first.Body.String())
	}
	if first.Header().Get(goidempotencykeys.ReplayHeader) != "" {
		t.Fatal("the first response must not be marked as replayed")
	}
	second := post(h, "key-1", `{"amount":10}`)
	if second.Code != http.StatusCreated || second.Body.String() != first.Body.String() {
		t.Fatalf("replayed response = %d %q", second.Code, second.Body.String())
	}
	if second.Header().Get("X-Call") != "1" || second.Header().Get(goidempotencykeys.ReplayHeader) != "true" {
		t.Fatalf("replayed headers = %v", second.Header())
	}
	if a.calls.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1", a.calls.Load())
	}
	if e.mr != nil {
		if ttl := e.mr.TTL(e.onlyKey(t)); ttl != time.Hour {
			t.Fatalf("stored TTL = %v, want 1h", ttl)
		}
		e.mr.FastForward(twoHours)
		post(h, "key-1", `{"amount":10}`)
		if a.calls.Load() != 2 {
			t.Fatalf("handler ran %d times after the TTL, want 2", a.calls.Load())
		}
	}
}

func TestNeighbouringKeysAreIndependent(t *testing.T) {
	e := newEnv(t)
	a := &app{}
	h := newWith(t, e.client, nil).Handler(a)
	post(h, "key-1", "x")
	post(h, "key-10", "x")
	post(h, "key-1 ", "x")
	if a.calls.Load() != 2 {
		t.Fatalf("handler ran %d times, want 2 (the key with a trailing space is invalid)", a.calls.Load())
	}
}

func TestConcurrentRetriesExecuteHandlerOnce(t *testing.T) {
	e := newEnv(t)
	a := &app{delay: 30 * time.Millisecond}
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) {
		c.WaitTimeout = 30 * time.Second
		c.PollInterval = 5 * time.Millisecond
	}).Handler(a)
	const n = 1000
	results := make([]*httptest.ResponseRecorder, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = post(h, "order-42", `{"sku":"A1"}`)
		}(i)
	}
	wg.Wait()
	if a.calls.Load() != 1 {
		t.Fatalf("handler ran %d times for 1000 concurrent retries, want 1", a.calls.Load())
	}
	want := results[0].Body.String()
	for i, rec := range results {
		if rec.Code != http.StatusCreated || rec.Body.String() != want || rec.Header().Get("X-Call") != "1" {
			t.Fatalf("response %d = %d %q (X-Call %q), want 201 %q", i, rec.Code, rec.Body.String(), rec.Header().Get("X-Call"), want)
		}
	}
}

func TestSameKeyWithDifferentBodyReturns422(t *testing.T) {
	e := newEnv(t)
	a := &app{}
	h := newWith(t, e.client, nil).Handler(a)
	first := post(h, "key-2", `{"amount":10}`)
	second := post(h, "key-2", `{"amount":99}`)
	if second.Code != 422 || errCode(t, second) != goidempotencykeys.CodeKeyMismatch {
		t.Fatalf("different body = %d %q, want 422", second.Code, second.Body.String())
	}
	req := httptest.NewRequest(http.MethodPost, "/other", strings.NewReader(`{"amount":10}`))
	req.Header.Set("Idempotency-Key", "key-2")
	other := httptest.NewRecorder()
	h.ServeHTTP(other, req)
	if other.Code != 422 {
		t.Fatalf("different path = %d, want 422", other.Code)
	}
	third := post(h, "key-2", `{"amount":10}`)
	if third.Body.String() != first.Body.String() || a.calls.Load() != 1 {
		t.Fatalf("the stored response was disturbed: %q, calls %d", third.Body.String(), a.calls.Load())
	}
}

func TestInFlightRequestGets409WithRetryAfter(t *testing.T) {
	e := newEnv(t)
	a := newBlockingApp()
	h := newWith(t, e.client, nil).Handler(a)
	first := async(h, "key-3", "payload")
	waitStarted(t, a)
	second := post(h, "key-3", "payload")
	if second.Code != 409 || errCode(t, second) != goidempotencykeys.CodeInFlight {
		t.Fatalf("in-flight response = %d %q, want 409", second.Code, second.Body.String())
	}
	if got := second.Header().Get("Retry-After"); got != "30" {
		t.Fatalf("Retry-After = %q, want 30", got)
	}
	if e.mr != nil {
		if ttl := e.mr.TTL(e.onlyKey(t)); ttl != thirtySeconds {
			t.Fatalf("lock TTL = %v, want 30s", ttl)
		}
	}
	if other := post(h, "key-3", "another payload"); other.Code != 422 {
		t.Fatalf("different body while in flight = %d, want 422", other.Code)
	}
	close(a.release)
	if rec := recv(t, first); rec.Code != http.StatusCreated || rec.Body.String() != "done-1" {
		t.Fatalf("first response = %d %q", rec.Code, rec.Body.String())
	}
	third := post(h, "key-3", "payload")
	if third.Body.String() != "done-1" || third.Header().Get(goidempotencykeys.ReplayHeader) != "true" || a.calls.Load() != 1 {
		t.Fatalf("replay after release = %q, calls %d", third.Body.String(), a.calls.Load())
	}
}

func TestInFlightRequestWaitsForTheFirstResponse(t *testing.T) {
	e := newEnv(t)
	a := newBlockingApp()
	clock := &fakeClock{now: time.Unix(1700000000, 0)}
	var first <-chan *httptest.ResponseRecorder
	var firstRec *httptest.ResponseRecorder
	sleeps := 0
	sleep := func(ctx context.Context, d time.Duration) error {
		sleeps++
		if sleeps == 1 {
			close(a.release)
			firstRec = recv(t, first)
		}
		clock.Advance(d)
		return nil
	}
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) {
		c.WaitTimeout = 5 * time.Second
		c.Clock = clock.Now
		c.Sleep = sleep
	}).Handler(a)
	first = async(h, "key-4", "payload")
	waitStarted(t, a)
	second := post(h, "key-4", "payload")
	if second.Code != http.StatusCreated || second.Body.String() != "done-1" || second.Header().Get(goidempotencykeys.ReplayHeader) != "true" {
		t.Fatalf("waiting request = %d %q", second.Code, second.Body.String())
	}
	if firstRec == nil || firstRec.Body.String() != "done-1" || a.calls.Load() != 1 || sleeps != 1 {
		t.Fatalf("first %v, calls %d, sleeps %d", firstRec, a.calls.Load(), sleeps)
	}
}

func TestInFlightRequestGives409WhenTheWaitLimitPasses(t *testing.T) {
	e := newEnv(t)
	a := newBlockingApp()
	clock := &fakeClock{now: time.Unix(1700000000, 0)}
	var slept []time.Duration
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) {
		c.WaitTimeout = 250 * time.Millisecond
		c.PollInterval = 100 * time.Millisecond
		c.Clock = clock.Now
		c.Sleep = func(ctx context.Context, d time.Duration) error {
			slept = append(slept, d)
			clock.Advance(d)
			return nil
		}
	}).Handler(a)
	first := async(h, "key-5", "payload")
	waitStarted(t, a)
	second := post(h, "key-5", "payload")
	if second.Code != 409 || second.Header().Get("Retry-After") == "" {
		t.Fatalf("timed-out wait = %d %v, want 409 with Retry-After", second.Code, second.Header())
	}
	if got := fmt.Sprint(slept); got != "[100ms 100ms 50ms]" {
		t.Fatalf("sleeps = %s", got)
	}
	close(a.release)
	recv(t, first)
}

func TestCrashedHandlerLockExpires(t *testing.T) {
	e := newEnv(t)
	e.needFake(t)
	a := newBlockingApp()
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) { c.LockTTL = tenSeconds }).Handler(a)
	first := async(h, "key-6", "payload")
	waitStarted(t, a)
	key := e.onlyKey(t)
	if ttl := e.mr.TTL(key); ttl != tenSeconds {
		t.Fatalf("lock TTL = %v, want 10s", ttl)
	}
	if v, _ := e.mr.Get(key); !strings.HasPrefix(v, "P") {
		t.Fatalf("the claimed key does not hold a pending state: %q", v)
	}
	if blocked := post(h, "key-6", "payload"); blocked.Code != 409 {
		t.Fatalf("before the lock expires = %d, want 409", blocked.Code)
	}
	e.mr.FastForward(elevenSeconds)
	second := post(h, "key-6", "payload")
	if second.Code != http.StatusCreated || second.Body.String() != "done-2" || a.calls.Load() != 2 {
		t.Fatalf("after the lock expired = %d %q, calls %d", second.Code, second.Body.String(), a.calls.Load())
	}
	close(a.release)
	if rec := recv(t, first); rec.Body.String() != "done-1" {
		t.Fatalf("the stale owner got %q", rec.Body.String())
	}
	third := post(h, "key-6", "payload")
	if third.Body.String() != "done-2" || third.Header().Get(goidempotencykeys.ReplayHeader) != "true" || a.calls.Load() != 2 {
		t.Fatalf("the stale owner overwrote the record: %q, calls %d", third.Body.String(), a.calls.Load())
	}
}

func TestRedisErrorFailClosed(t *testing.T) {
	a := &app{}
	h := newWith(t, &flakyClient{}, nil).Handler(a)
	rec := post(h, "key-11", "payload")
	if rec.Code != http.StatusServiceUnavailable || errCode(t, rec) != goidempotencykeys.CodeStore {
		t.Fatalf("fail-closed = %d %q, want 503", rec.Code, rec.Body.String())
	}
	if a.calls.Load() != 0 {
		t.Fatal("the handler must not run when failing closed")
	}
}

func TestRedisErrorFailOpenRunsHandlerAndDoesNotLeakInput(t *testing.T) {
	a := &app{}
	var logs bytes.Buffer
	h := newWith(t, &flakyClient{}, func(c *goidempotencykeys.Config) {
		c.FailurePolicy = goidempotencykeys.FailOpen
		c.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	}).Handler(a)
	first := post(h, "secret-key-value", "secret-body")
	second := post(h, "secret-key-value", "secret-body")
	if first.Code != http.StatusCreated || second.Code != http.StatusCreated || a.calls.Load() != 2 {
		t.Fatalf("fail-open = %d %d, calls %d, want two executions", first.Code, second.Code, a.calls.Load())
	}
	if second.Header().Get(goidempotencykeys.ReplayHeader) != "" {
		t.Fatal("nothing can be replayed without a store")
	}
	out := logs.String()
	if !strings.Contains(out, goidempotencykeys.CodeStore) {
		t.Fatalf("the failure was not logged: %q", out)
	}
	if strings.Contains(out, "secret-key-value") || strings.Contains(out, "secret-body") {
		t.Fatalf("the log leaks the key or the body: %q", out)
	}
}

func TestStoreFailureAfterTheHandlerStillDeliversTheResponse(t *testing.T) {
	e := newEnv(t)
	a := &app{}
	h := newWith(t, &flakyClient{Cmdable: e.client, failAfter: 1}, nil).Handler(a)
	rec := post(h, "key-12", "payload")
	if rec.Code != http.StatusCreated || rec.Body.String() != "created-1:payload" {
		t.Fatalf("response = %d %q", rec.Code, rec.Body.String())
	}
	if e.mr != nil {
		if v, _ := e.mr.Get(e.onlyKey(t)); !strings.HasPrefix(v, "P") {
			t.Fatalf("the lock should still be pending until it expires: %q", v)
		}
	}
}

func TestUnexpectedScriptRepliesAreStoreErrors(t *testing.T) {
	check := func(name string, reply interface{}) {
		t.Run(name, func(t *testing.T) {
			a := &app{}
			h := newWith(t, &replyClient{reply: reply}, nil).Handler(a)
			rec := post(h, "key-13", "payload")
			if rec.Code != http.StatusServiceUnavailable || errCode(t, rec) != goidempotencykeys.CodeStore || a.calls.Load() != 0 {
				t.Fatalf("reply %v gave %d %q, calls %d", reply, rec.Code, rec.Body.String(), a.calls.Load())
			}
		})
	}
	check("not a list", "oops")
	check("empty list", []interface{}{})
	check("unknown state", []interface{}{"weird"})
	check("done without payload", []interface{}{"done"})
	check("done with a wrong type", []interface{}{"done", int64(3)})
}

func TestInFlightReplyWithoutUsableTTLUsesOneSecond(t *testing.T) {
	check := func(name string, reply interface{}) {
		t.Run(name, func(t *testing.T) {
			h := newWith(t, &replyClient{reply: reply}, nil).Handler(&app{})
			rec := post(h, "key-14", "payload")
			if rec.Code != 409 || rec.Header().Get("Retry-After") != "1" {
				t.Fatalf("got %d %v, want 409 with Retry-After 1", rec.Code, rec.Header())
			}
		})
	}
	check("not a number", []interface{}{"inflight", "abc"})
	check("missing", []interface{}{"inflight"})
	check("fraction of a second", []interface{}{"inflight", "500"})
}

func TestCorruptStoredRecordsFollowThePolicy(t *testing.T) {
	e := newEnv(t)
	e.needFake(t)
	a := &app{}
	h := newWith(t, e.client, nil).Handler(a)
	post(h, "key-15", "b")
	key := e.onlyKey(t)
	v, _ := e.mr.Get(key)
	fp := v[1:65]
	huge := 5 * mib
	check := func(name, value string) {
		t.Run(name, func(t *testing.T) {
			if err := e.mr.Set(key, value); err != nil {
				t.Fatal(err)
			}
			rec := post(h, "key-15", "b")
			if rec.Code != http.StatusServiceUnavailable || errCode(t, rec) != goidempotencykeys.CodeStore {
				t.Fatalf("got %d %q, want 503", rec.Code, rec.Body.String())
			}
		})
	}
	check("not json", "D"+fp+"not-json")
	check("bad status", "D"+fp+`{"s":99}`)
	check("oversized", "D"+fp+strings.Repeat("a", huge))
	calls := a.calls.Load()
	open := newWith(t, e.client, func(c *goidempotencykeys.Config) {
		c.KeyPrefix = strings.TrimSuffix(key[:strings.LastIndex(key, ":")+1], "")
		c.FailurePolicy = goidempotencykeys.FailOpen
	}).Handler(a)
	if err := e.mr.Set(key, "D"+fp+"not-json"); err != nil {
		t.Fatal(err)
	}
	if rec := post(open, "key-15", "b"); rec.Code != http.StatusCreated || a.calls.Load() != calls+1 {
		t.Fatalf("fail-open on a corrupt record = %d, calls %d", rec.Code, a.calls.Load())
	}
}

func TestReplayDropsSkippedHeaders(t *testing.T) {
	e := newEnv(t)
	e.needFake(t)
	h := newWith(t, e.client, nil).Handler(&app{})
	post(h, "key-16", "b")
	key := e.onlyKey(t)
	v, _ := e.mr.Get(key)
	payload := `{"s":200,"h":{"Set-Cookie":["sid=1"],"X-A":["1"]},"b":"aGk="}`
	if err := e.mr.Set(key, "D"+v[1:65]+payload); err != nil {
		t.Fatal(err)
	}
	rec := post(h, "key-16", "b")
	if rec.Code != 200 || rec.Body.String() != "hi" || rec.Header().Get("X-A") != "1" || rec.Header().Get("Set-Cookie") != "" {
		t.Fatalf("replay = %d %q %v", rec.Code, rec.Body.String(), rec.Header())
	}
}

func TestRequestsWithoutAUsableKey(t *testing.T) {
	e := newEnv(t)
	a := &app{}
	h := newWith(t, e.client, nil).Handler(a)
	post(h, "", "x")
	post(h, "", "x")
	if a.calls.Load() != 2 {
		t.Fatalf("requests without a key must pass through, calls %d", a.calls.Load())
	}
	strict := newWith(t, e.client, func(c *goidempotencykeys.Config) { c.RequireKey = true }).Handler(a)
	if rec := post(strict, "", "x"); rec.Code != 400 || errCode(t, rec) != goidempotencykeys.CodeMissingKey {
		t.Fatalf("missing key = %d %q", rec.Code, rec.Body.String())
	}
	bad := map[string]string{"too long": strings.Repeat("k", 256), "space": "has space", "control": "tab\tkey", "non ascii": "caf\u00e9"}
	for name, key := range bad {
		if rec := post(h, key, "x"); rec.Code != 400 || errCode(t, rec) != goidempotencykeys.CodeInvalidKey {
			t.Fatalf("%s key = %d %q", name, rec.Code, rec.Body.String())
		}
	}
	req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader("x"))
	req.Header.Add("Idempotency-Key", "a")
	req.Header.Add("Idempotency-Key", "b")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 400 || errCode(t, rec) != goidempotencykeys.CodeInvalidKey {
		t.Fatalf("duplicate key header = %d %q", rec.Code, rec.Body.String())
	}
	if rec := post(h, strings.Repeat("k", 255), "x"); rec.Code != http.StatusCreated {
		t.Fatalf("a 255 byte key must be accepted, got %d", rec.Code)
	}
}

func TestMethodsAndHeaderNameAreConfigurable(t *testing.T) {
	e := newEnv(t)
	a := &app{}
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) {
		c.Methods = []string{"put"}
		c.HeaderName = "x-request-id"
	}).Handler(a)
	send := func(method string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "/orders", strings.NewReader("x"))
		req.Header.Set("X-Request-Id", "req-1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	send(http.MethodPost)
	send(http.MethodPost)
	if a.calls.Load() != 2 {
		t.Fatalf("POST is not configured and must pass through, calls %d", a.calls.Load())
	}
	send(http.MethodPut)
	if rec := send(http.MethodPut); rec.Header().Get(goidempotencykeys.ReplayHeader) != "true" || a.calls.Load() != 3 {
		t.Fatalf("PUT must be deduplicated, calls %d", a.calls.Load())
	}
}

func TestRequestBodyLimits(t *testing.T) {
	e := newEnv(t)
	a := &app{}
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) { c.MaxBodyBytes = 8 }).Handler(a)
	if rec := post(h, "key-17", "12345678"); rec.Code != http.StatusCreated {
		t.Fatalf("a body at the limit = %d", rec.Code)
	}
	if rec := post(h, "key-18", "123456789"); rec.Code != http.StatusRequestEntityTooLarge || errCode(t, rec) != goidempotencykeys.CodeBodyTooLarge {
		t.Fatalf("a body over the limit = %d %q", rec.Code, rec.Body.String())
	}
	req := httptest.NewRequest(http.MethodPost, "/orders", nil)
	req.Body = io.NopCloser(errReader{})
	req.Header.Set("Idempotency-Key", "key-19")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 400 || errCode(t, rec) != goidempotencykeys.CodeInvalidBody {
		t.Fatalf("an unreadable body = %d %q", rec.Code, rec.Body.String())
	}
	noBody := httptest.NewRequest(http.MethodPost, "/orders", http.NoBody)
	noBody.Header.Set("Idempotency-Key", "key-20")
	if out := httptest.NewRecorder(); func() int { h.ServeHTTP(out, noBody); return out.Code }() != http.StatusCreated {
		t.Fatalf("a request without a body = %d", out.Code)
	}
}

func TestHandlerPanicReleasesTheLock(t *testing.T) {
	e := newEnv(t)
	var calls atomic.Int32
	h := newWith(t, e.client, nil).Handler(countingHandler(&calls, func(n int32, w http.ResponseWriter) {
		if n == 1 {
			panic("boom")
		}
		w.WriteHeader(http.StatusCreated)
	}))
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the panic must propagate")
			}
		}()
		post(h, "key-21", "p")
	}()
	if rec := post(h, "key-21", "p"); rec.Code != http.StatusCreated || calls.Load() != 2 {
		t.Fatalf("after a panic = %d, calls %d", rec.Code, calls.Load())
	}
}

func TestServerErrorsAreNotStoredByDefault(t *testing.T) {
	e := newEnv(t)
	var calls atomic.Int32
	h := newWith(t, e.client, nil).Handler(countingHandler(&calls, func(n int32, w http.ResponseWriter) {
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}))
	if rec := post(h, "key-22", "p"); rec.Code != http.StatusInternalServerError {
		t.Fatalf("first = %d", rec.Code)
	}
	if rec := post(h, "key-22", "p"); rec.Code != http.StatusCreated || rec.Header().Get(goidempotencykeys.ReplayHeader) != "" {
		t.Fatalf("retry after a 5xx = %d, want a fresh 201", rec.Code)
	}
}

func TestServerErrorsAreStoredWhenConfigured(t *testing.T) {
	e := newEnv(t)
	var calls atomic.Int32
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) { c.CacheServerErrors = true }).Handler(countingHandler(&calls, func(n int32, w http.ResponseWriter) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	post(h, "key-23", "p")
	if rec := post(h, "key-23", "p"); rec.Code != http.StatusBadGateway || calls.Load() != 1 {
		t.Fatalf("stored 5xx = %d, calls %d", rec.Code, calls.Load())
	}
}

func TestResponsesThatCannotBeStoredAreDeliveredAndReleased(t *testing.T) {
	e := newEnv(t)
	check := func(name string, mutate func(*goidempotencykeys.Config), fn func(w http.ResponseWriter), want string) {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			h := newWith(t, e.client, mutate).Handler(countingHandler(&calls, func(n int32, w http.ResponseWriter) { fn(w) }))
			first := post(h, "key-24", "p")
			second := post(h, "key-24", "p")
			if first.Body.String() != want || second.Body.String() != want || second.Header().Get(goidempotencykeys.ReplayHeader) != "" || calls.Load() != 2 {
				t.Fatalf("bodies %q %q, calls %d, want %q twice", first.Body.String(), second.Body.String(), calls.Load(), want)
			}
		})
	}
	check("body over the limit", func(c *goidempotencykeys.Config) { c.MaxResponseBytes = 4 }, func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("abc"))
		_, _ = w.Write([]byte("defghij"))
	}, "abcdefghij")
	check("streamed with Flush", nil, func(w http.ResponseWriter) {
		_, _ = w.Write([]byte("a"))
		w.(http.Flusher).Flush()
		w.(http.Flusher).Flush()
		_, _ = w.Write([]byte("b"))
	}, "ab")
	check("headers over the limit", nil, func(w http.ResponseWriter) {
		w.Header().Set("X-Big", strings.Repeat("x", 70000))
		_, _ = w.Write([]byte("ok"))
	}, "ok")
}

func TestResponseWriterSemantics(t *testing.T) {
	e := newEnv(t)
	var calls atomic.Int32
	h := newWith(t, e.client, nil).Handler(countingHandler(&calls, func(n int32, w http.ResponseWriter) {
		w.WriteHeader(http.StatusAccepted)
		w.WriteHeader(http.StatusTeapot)
		w.Header().Set("X-Late", "ignored")
		_, _ = w.Write([]byte("x"))
	}))
	post(h, "key-25", "p")
	rec := post(h, "key-25", "p")
	if rec.Code != http.StatusAccepted || rec.Header().Get("X-Late") != "" || rec.Body.String() != "x" || calls.Load() != 1 {
		t.Fatalf("replay = %d %v %q, calls %d", rec.Code, rec.Header(), rec.Body.String(), calls.Load())
	}

	var emptyCalls atomic.Int32
	empty := newWith(t, e.client, nil).Handler(countingHandler(&emptyCalls, func(n int32, w http.ResponseWriter) {}))
	post(empty, "key-26", "p")
	if rec := post(empty, "key-26", "p"); rec.Code != http.StatusOK || rec.Body.Len() != 0 || emptyCalls.Load() != 1 {
		t.Fatalf("an empty response = %d %q, calls %d", rec.Code, rec.Body.String(), emptyCalls.Load())
	}

	var oddCalls atomic.Int32
	odd := newWith(t, e.client, nil).Handler(countingHandler(&oddCalls, func(n int32, w http.ResponseWriter) { w.WriteHeader(700) }))
	if rec := post(odd, "key-27", "p"); rec.Code != http.StatusInternalServerError {
		t.Fatalf("an invalid status = %d, want 500", rec.Code)
	}
}

func TestSkippedHeadersAreNotStored(t *testing.T) {
	e := newEnv(t)
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) { c.SkipHeaders = []string{"X-Secret"} }).Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Set-Cookie", "sid=1")
		w.Header().Set("X-Secret", "s")
		w.Header().Set("X-Keep", "k")
		w.WriteHeader(http.StatusCreated)
	}))
	first := post(h, "key-28", "p")
	if first.Header().Get("Set-Cookie") != "sid=1" || first.Header().Get("X-Secret") != "s" {
		t.Fatalf("the first response must carry every header: %v", first.Header())
	}
	second := post(h, "key-28", "p")
	if second.Header().Get("X-Keep") != "k" || second.Header().Get("Set-Cookie") != "" || second.Header().Get("X-Secret") != "" {
		t.Fatalf("replayed headers = %v", second.Header())
	}
}

func TestScopePartitionsKeys(t *testing.T) {
	e := newEnv(t)
	a := &app{}
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) {
		c.Scope = func(r *http.Request) string { return r.Header.Get("X-Tenant") }
	}).Handler(a)
	send := func(tenant, key string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader("x"))
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("X-Tenant", tenant)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	send("a", "b:c")
	send("a:b", "c")
	send("", "a:b:c")
	if a.calls.Load() != 3 {
		t.Fatalf("scope and key must not collide, calls %d", a.calls.Load())
	}
	if rec := send("a", "b:c"); rec.Header().Get(goidempotencykeys.ReplayHeader) != "true" || a.calls.Load() != 3 {
		t.Fatalf("the same scope and key must replay, calls %d", a.calls.Load())
	}
}

func TestFailingRandomSourceFollowsThePolicy(t *testing.T) {
	e := newEnv(t)
	a := &app{}
	closed := newWith(t, e.client, func(c *goidempotencykeys.Config) { c.Rand = errReader{} }).Handler(a)
	if rec := post(closed, "key-29", "p"); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("fail-closed = %d", rec.Code)
	}
	open := newWith(t, e.client, func(c *goidempotencykeys.Config) {
		c.Rand = errReader{}
		c.FailurePolicy = goidempotencykeys.FailOpen
	}).Handler(a)
	if rec := post(open, "key-29", "p"); rec.Code != http.StatusCreated {
		t.Fatalf("fail-open = %d", rec.Code)
	}
}

func TestCanceledWaitIsReported(t *testing.T) {
	e := newEnv(t)
	a := newBlockingApp()
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) {
		c.WaitTimeout = time.Hour
		c.Sleep = func(ctx context.Context, d time.Duration) error { return context.Canceled }
	}).Handler(a)
	first := async(h, "key-30", "p")
	waitStarted(t, a)
	if rec := post(h, "key-30", "p"); rec.Code != http.StatusServiceUnavailable || errCode(t, rec) != goidempotencykeys.CodeCanceled {
		t.Fatalf("canceled wait = %d %q", rec.Code, rec.Body.String())
	}
	close(a.release)
	recv(t, first)
}

func TestRealSleepStopsWhenTheRequestContextEnds(t *testing.T) {
	e := newEnv(t)
	a := newBlockingApp()
	h := newWith(t, e.client, func(c *goidempotencykeys.Config) {
		c.WaitTimeout = time.Hour
		c.PollInterval = 10 * time.Millisecond
	}).Handler(a)
	first := async(h, "key-31", "p")
	waitStarted(t, a)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader("p")).WithContext(ctx)
	req.Header.Set("Idempotency-Key", "key-31")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("a request whose context ended = %d, want 503", rec.Code)
	}
	close(a.release)
	recv(t, first)
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	e := newEnv(t)
	if mw, err := goidempotencykeys.New(goidempotencykeys.Config{}); mw != nil || goidempotencykeys.ErrorCode(err) != goidempotencykeys.CodeInvalidConfig {
		t.Fatalf("a nil client must be rejected: %v", err)
	}
	check := func(name string, mutate func(*goidempotencykeys.Config)) {
		t.Run(name, func(t *testing.T) {
			cfg := goidempotencykeys.Config{Client: e.client}
			mutate(&cfg)
			mw, err := goidempotencykeys.New(cfg)
			if mw != nil || goidempotencykeys.ErrorCode(err) != goidempotencykeys.CodeInvalidConfig {
				t.Fatalf("got %v, %v, want invalid_config", mw, err)
			}
		})
	}
	check("negative response ttl", func(c *goidempotencykeys.Config) { c.ResponseTTL = -time.Second })
	check("negative lock ttl", func(c *goidempotencykeys.Config) { c.LockTTL = -time.Second })
	check("negative wait", func(c *goidempotencykeys.Config) { c.WaitTimeout = -time.Second })
	check("negative poll", func(c *goidempotencykeys.Config) { c.PollInterval = -time.Second })
	check("negative key length", func(c *goidempotencykeys.Config) { c.MaxKeyLength = -1 })
	check("negative body limit", func(c *goidempotencykeys.Config) { c.MaxBodyBytes = -1 })
	check("negative response limit", func(c *goidempotencykeys.Config) { c.MaxResponseBytes = -1 })
	check("long prefix", func(c *goidempotencykeys.Config) { c.KeyPrefix = strings.Repeat("p", 65) })
	check("bad header name", func(c *goidempotencykeys.Config) { c.HeaderName = "Bad Header" })
	check("huge key length", func(c *goidempotencykeys.Config) { c.MaxKeyLength = 5000 })
	check("tiny response ttl", func(c *goidempotencykeys.Config) { c.ResponseTTL = time.Microsecond })
	check("tiny lock ttl", func(c *goidempotencykeys.Config) { c.LockTTL = time.Microsecond })
	check("unknown policy", func(c *goidempotencykeys.Config) { c.FailurePolicy = goidempotencykeys.FailurePolicy(99) })
	check("empty method", func(c *goidempotencykeys.Config) { c.Methods = []string{" "} })
}

func TestErrorTypeAndPolicyNames(t *testing.T) {
	_, err := goidempotencykeys.New(goidempotencykeys.Config{})
	var e *goidempotencykeys.Error
	if !errors.As(err, &e) || e.Code != goidempotencykeys.CodeInvalidConfig || len(err.Error()) > 200 || errors.Unwrap(err) != nil {
		t.Fatalf("unexpected error %v", err)
	}
	wrapped := &goidempotencykeys.Error{Code: goidempotencykeys.CodeStore, Message: "m", Err: errBoom}
	if !errors.Is(wrapped, errBoom) || goidempotencykeys.ErrorCode(wrapped) != goidempotencykeys.CodeStore {
		t.Fatal("the cause must stay reachable and the code readable")
	}
	if goidempotencykeys.ErrorCode(nil) != "" || goidempotencykeys.ErrorCode(errBoom) != "" {
		t.Fatal("foreign errors have no code")
	}
	if goidempotencykeys.FailClosed.String() != "fail-closed" || goidempotencykeys.FailOpen.String() != "fail-open" || goidempotencykeys.FailurePolicy(7).String() != "unknown" {
		t.Fatal("unexpected policy names")
	}
}

func ExampleNew() {
	mr, err := miniredis.Run()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer mr.Close()
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = client.Close() }()
	mw, err := goidempotencykeys.New(goidempotencykeys.Config{Client: client})
	if err != nil {
		fmt.Println(err)
		return
	}
	h := mw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, "charged")
	}))
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/pay", strings.NewReader("{}"))
		req.Header.Set("Idempotency-Key", "pay-1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		fmt.Printf("%d %s replayed=%q\n", rec.Code, rec.Body.String(), rec.Header().Get(goidempotencykeys.ReplayHeader))
	}
	// Output:
	// 201 charged replayed=""
	// 201 charged replayed="true"
}
