package idempotency

// Eviction tests. Time is driven through the injected clock — no
// time.Sleep, so the suite is instant and deterministic.

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is a hand-cranked clock. Advance moves time; nothing moves it
// otherwise. Mutex because concurrent request goroutines read it.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// Retry inside the TTL window → replay; after it → re-execute.
func TestExpiredKeyReexecutes(t *testing.T) {
	clk := newFakeClock()
	var calls atomic.Int32
	m := New(WithTTL(time.Minute), withClock(clk.Now))
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))

	h.ServeHTTP(httptest.NewRecorder(), postReq("k-ttl", "{}"))

	clk.Advance(30 * time.Second) // still inside the window
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postReq("k-ttl", "{}"))
	if rec.Header().Get(HeaderReplayed) != "true" {
		t.Fatal("retry inside TTL must replay")
	}

	clk.Advance(2 * time.Minute) // now well past expiry
	h.ServeHTTP(httptest.NewRecorder(), postReq("k-ttl", "{}"))
	if calls.Load() != 2 {
		t.Fatalf("handler ran %d times, want 2 (expired key must re-execute)", calls.Load())
	}
}

// The TTL clock restarts at completion, not at claim — a slow handler must
// not eat into the client's retry window.
func TestTTLIsAnchoredAtCompletion(t *testing.T) {
	clk := newFakeClock()
	s := &store{entries: make(map[string]*entry), ttl: time.Minute, now: clk.Now}

	outcome, e, _ := s.claim("k", fingerprint("POST", "/pay", nil))
	if outcome != outcomeClaimed {
		t.Fatalf("claim: got %v, want claimed", outcome)
	}

	clk.Advance(10 * time.Minute) // handler is very slow — 10x the TTL
	s.complete(e, &captured{status: 200, header: http.Header{}})

	clk.Advance(30 * time.Second) // 30s after completion: inside the window
	outcome, _, cached := s.claim("k", fingerprint("POST", "/pay", nil))
	if outcome != outcomeReplay || cached == nil {
		t.Fatalf("30s after completion must replay; got %v", outcome)
	}
}

// Map full + expired entry + new key → the expired entry is evicted and
// the new key claimed, not shed with a 503.
func TestCapacityPressureEvictsExpiredEntries(t *testing.T) {
	clk := newFakeClock()
	s := &store{entries: make(map[string]*entry), ttl: time.Minute, maxEntries: 1, now: clk.Now}

	_, e, _ := s.claim("old", fingerprint("POST", "/pay", nil))
	s.complete(e, &captured{status: 200, header: http.Header{}})

	clk.Advance(2 * time.Minute)

	outcome, _, _ := s.claim("new", fingerprint("POST", "/pay", nil))
	if outcome != outcomeClaimed {
		t.Fatalf("expired entry under pressure: got %v, want claimed", outcome)
	}
	if s.len() != 1 {
		t.Fatalf("store holds %d entries, want 1 (old evicted, new claimed)", s.len())
	}
}

// Invariant 3: an in-flight entry survives any amount of clock — both
// lazy expiry and capacity-pressure eviction must skip it.
func TestInFlightEntriesSurviveExpiryAndPressure(t *testing.T) {
	clk := newFakeClock()
	s := &store{entries: make(map[string]*entry), ttl: time.Minute, maxEntries: 1, now: clk.Now}

	outcome, _, _ := s.claim("busy", fingerprint("POST", "/pay", nil))
	if outcome != outcomeClaimed {
		t.Fatalf("claim: got %v", outcome)
	}

	clk.Advance(24 * time.Hour) // absurdly past TTL

	// Capacity pressure must not reclaim the in-flight slot: the store is
	// full of one unexpirable entry, so the new key is shed.
	outcome, _, _ = s.claim("other", fingerprint("POST", "/pay", nil))
	if outcome != outcomeFull {
		t.Fatalf("pressure evicted an in-flight entry — this reopens the double-execution hole (got %v)", outcome)
	}

	// Lazy expiry must not touch it either: a concurrent retry still sees
	// in-flight, not absent.
	outcome, _, _ = s.claim("busy", fingerprint("POST", "/pay", nil))
	if outcome != outcomeInFlight {
		t.Fatalf("retry on ancient in-flight entry: got %v, want inFlight", outcome)
	}

	s.abort("busy") // clean up the claim
}

// A different request reusing an expired key is not a conflict — the old
// fingerprint died with the entry.
func TestExpiredKeyCanBeReusedForDifferentRequest(t *testing.T) {
	clk := newFakeClock()
	var calls atomic.Int32
	m := New(WithTTL(time.Minute), withClock(clk.Now))
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))

	h.ServeHTTP(httptest.NewRecorder(), postReq("recycled", `{"amount":100}`))
	clk.Advance(2 * time.Minute)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postReq("recycled", `{"amount":999}`)) // different body, expired key
	if rec.Code != http.StatusCreated {
		t.Fatalf("expired key with new body: got %d, want fresh 201", rec.Code)
	}
	if calls.Load() != 2 {
		t.Fatalf("handler ran %d times, want 2", calls.Load())
	}
}
