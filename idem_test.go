package idempotency

// Each test is named after the semantic it proves — the test list doubles
// as the library's contract. Run with -race: several tests exist to give
// the race detector interleavings to inspect.

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func postReq(key, body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/pay", strings.NewReader(body))
	if key != "" {
		r.Header.Set(HeaderKey, key)
	}
	return r
}

// N goroutines fire the same request simultaneously: exactly one handler
// execution; every response is either the real 201 or a 409.
func TestHandlerExecutesOnceUnderConcurrentRetries(t *testing.T) {
	var calls atomic.Int32
	m := New()
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		time.Sleep(50 * time.Millisecond) // widen the in-flight window
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, "payment-%d", n)
	}))
	srv := httptest.NewServer(h)
	defer srv.Close()

	const workers = 50
	statuses := make([]int, workers)
	bodies := make([]string, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, srv.URL+"/pay", strings.NewReader(`{"amount":100}`))
			req.Header.Set(HeaderKey, "herd-key")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("request %d failed: %v", i, err)
				return
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			statuses[i] = resp.StatusCode
			bodies[i] = string(b)
		}(i)
	}
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("handler executed %d times, want exactly 1", got)
	}
	for i, s := range statuses {
		switch s {
		case http.StatusCreated:
			// Real execution or replay — either way it must be THE response.
			if bodies[i] != "payment-1" {
				t.Errorf("response %d: body %q, want %q", i, bodies[i], "payment-1")
			}
		case http.StatusConflict:
			// Arrived while in-flight; told to retry. Fine.
		default:
			t.Errorf("response %d: unexpected status %d", i, s)
		}
	}
}

func TestCompletedResponseIsReplayed(t *testing.T) {
	var calls atomic.Int32
	m := New()
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("X-Custom", "kept")
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, "created-once")
	}))

	first := httptest.NewRecorder()
	h.ServeHTTP(first, postReq("k1", `{"a":1}`))
	second := httptest.NewRecorder()
	h.ServeHTTP(second, postReq("k1", `{"a":1}`))

	if calls.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1", calls.Load())
	}
	if second.Code != http.StatusCreated || second.Body.String() != "created-once" {
		t.Fatalf("replay mismatch: status %d body %q", second.Code, second.Body.String())
	}
	if second.Header().Get("X-Custom") != "kept" {
		t.Error("replay dropped a response header")
	}
	if first.Header().Get(HeaderReplayed) != "" {
		t.Error("fresh execution must not carry the replay marker")
	}
	if second.Header().Get(HeaderReplayed) != "true" {
		t.Error("replay must carry Idempotency-Replayed: true")
	}
}

// A completed 500 is replayed, not re-executed: side effects may have
// happened before the error.
func TestServerErrorIsReplayedNotReexecuted(t *testing.T) {
	var calls atomic.Int32
	m := New()
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "downstream exploded", http.StatusInternalServerError)
	}))

	h.ServeHTTP(httptest.NewRecorder(), postReq("k-err", "{}"))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postReq("k-err", "{}"))

	if calls.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1 (500s must replay, not re-execute)", calls.Load())
	}
	if rec.Code != http.StatusInternalServerError || rec.Header().Get(HeaderReplayed) != "true" {
		t.Fatalf("want replayed 500, got status %d replayed=%q", rec.Code, rec.Header().Get(HeaderReplayed))
	}
}

// A 4xx is delivered but not cached, so a retry re-executes — a 429 or
// 402 must not be replayed for the whole TTL after the state changes.
func TestClientErrorIsNotCachedRetryReexecutes(t *testing.T) {
	var calls atomic.Int32
	m := New()
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			http.Error(w, "insufficient funds", http.StatusPaymentRequired)
			return
		}
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, "funded-now")
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postReq("k-4xx", "{}"))
	if rec.Code != http.StatusPaymentRequired {
		t.Fatalf("first attempt: got %d, want 402", rec.Code)
	}

	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, postReq("k-4xx", "{}"))
	if rec2.Code != http.StatusCreated || rec2.Body.String() != "funded-now" {
		t.Fatalf("retry after 402: status %d body %q, want fresh 201", rec2.Code, rec2.Body.String())
	}
	if rec2.Header().Get(HeaderReplayed) != "" {
		t.Error("re-execution must not carry the replay marker")
	}
	if calls.Load() != 2 {
		t.Fatalf("handler ran %d times, want 2 (4xx must not be cached)", calls.Load())
	}
}

func TestRequireKeyRejectsKeylessRequests(t *testing.T) {
	var calls atomic.Int32
	m := New(WithRequireKey())
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postReq("", "{}"))
	if rec.Code != http.StatusPreconditionRequired {
		t.Fatalf("keyless with WithRequireKey: got %d, want 428", rec.Code)
	}
	if calls.Load() != 0 {
		t.Fatal("rejected keyless request must not reach the handler")
	}

	// With a key the endpoint behaves normally.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, postReq("k", "{}"))
	if rec.Code != http.StatusCreated || calls.Load() != 1 {
		t.Fatalf("keyed request: status %d, handler calls %d", rec.Code, calls.Load())
	}
}

func TestConflictOnSameKeyDifferentBody(t *testing.T) {
	var calls atomic.Int32
	m := New()
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))

	h.ServeHTTP(httptest.NewRecorder(), postReq("k2", `{"amount":100}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postReq("k2", `{"amount":999}`)) // same key, different order!

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("fingerprint mismatch: got %d, want 422", rec.Code)
	}
	if calls.Load() != 1 {
		t.Fatalf("conflicting request must not execute; handler ran %d times", calls.Load())
	}
}

func TestInFlightRetryGets409(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var calls atomic.Int32

	m := New()
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		once.Do(func() { close(entered) })
		<-release // hold the execution open so the retry finds it in-flight
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, "slow-result")
	}))

	firstDone := make(chan struct{})
	go func() {
		h.ServeHTTP(httptest.NewRecorder(), postReq("k3", "{}"))
		close(firstDone)
	}()
	<-entered // first request is now provably inside the handler

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postReq("k3", "{}"))
	if rec.Code != http.StatusConflict {
		t.Fatalf("retry during in-flight: got %d, want 409", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Error("409 should tell the client when to come back (Retry-After)")
	}

	close(release)
	<-firstDone

	// After completion the same retry gets the replay.
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, postReq("k3", "{}"))
	if rec2.Code != http.StatusCreated || rec2.Body.String() != "slow-result" {
		t.Fatalf("post-completion retry: status %d body %q", rec2.Code, rec2.Body.String())
	}
	if calls.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1", calls.Load())
	}
}

// A panicking handler must not poison its key: the claim is deleted so a
// retry re-executes, and the panic propagates to the server's recovery.
func TestPanicDeletesEntryAndAllowsReexecution(t *testing.T) {
	var calls atomic.Int32
	m := New()
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			panic("connector melted")
		}
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, "second-try-worked")
	}))

	panicked := func() (p bool) {
		defer func() { p = recover() != nil }()
		h.ServeHTTP(httptest.NewRecorder(), postReq("k4", "{}"))
		return
	}()
	if !panicked {
		t.Fatal("middleware must re-panic, not swallow the handler's panic")
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postReq("k4", "{}"))
	if rec.Code != http.StatusCreated || rec.Body.String() != "second-try-worked" {
		t.Fatalf("retry after panic: status %d body %q — key was poisoned?", rec.Code, rec.Body.String())
	}
	if calls.Load() != 2 {
		t.Fatalf("handler ran %d times, want 2 (panic must allow re-execution)", calls.Load())
	}
}

func TestMissingKeyPassesThrough(t *testing.T) {
	var calls atomic.Int32
	m := New()
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		// The body must still be readable — pass-through means untouched.
		b, _ := io.ReadAll(r.Body)
		if string(b) != `{"n":1}` {
			t.Errorf("body mangled on pass-through: %q", b)
		}
	}))

	h.ServeHTTP(httptest.NewRecorder(), postReq("", `{"n":1}`))
	h.ServeHTTP(httptest.NewRecorder(), postReq("", `{"n":1}`))
	if calls.Load() != 2 {
		t.Fatalf("keyless requests must always execute; got %d runs, want 2", calls.Load())
	}
}

func TestSameBodyDifferentKeysBothExecute(t *testing.T) {
	var calls atomic.Int32
	m := New()
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
	}))

	// Two identical orders from two customers are two orders. We dedupe by
	// key, never by content.
	h.ServeHTTP(httptest.NewRecorder(), postReq("customer-a", `{"amount":100}`))
	h.ServeHTTP(httptest.NewRecorder(), postReq("customer-b", `{"amount":100}`))
	if calls.Load() != 2 {
		t.Fatalf("distinct keys must execute independently; got %d runs", calls.Load())
	}
}

// Oversized body → 413, overlong key → 400; neither reaches the handler.
func TestOversizedBodyAndOverlongKeyRejected(t *testing.T) {
	var calls atomic.Int32
	m := New(WithMaxBodyBytes(16), WithMaxKeyLength(8))
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postReq("k5", strings.Repeat("x", 64)))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body: got %d, want 413", rec.Code)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, postReq(strings.Repeat("k", 9), "{}"))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("overlong key: got %d, want 400", rec.Code)
	}

	if calls.Load() != 0 {
		t.Fatal("rejected requests must not reach the handler")
	}
}

func TestCapacityRejectsNewKeysButKeepsServingOldOnes(t *testing.T) {
	var calls atomic.Int32
	m := New(WithMaxEntries(1))
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))

	h.ServeHTTP(httptest.NewRecorder(), postReq("kept", "{}"))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postReq("rejected", "{}"))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("at capacity, new key got %d, want 503", rec.Code)
	}

	// The promise to the existing key must survive the pressure.
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, postReq("kept", "{}"))
	if rec2.Code != http.StatusCreated || rec2.Header().Get(HeaderReplayed) != "true" {
		t.Fatalf("existing key must still replay at capacity; got %d", rec2.Code)
	}
	if calls.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1", calls.Load())
	}
}
