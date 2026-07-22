// Package idempotency makes mutating HTTP endpoints safe to retry.
//
// Wrap a handler and any request carrying an Idempotency-Key header is
// executed at most once per key: concurrent duplicates are rejected with
// 409 while the first execution runs, and later retries receive a replay
// of the original response (marked Idempotency-Replayed: true).
//
// Semantics in one table — a retry with key K arrives and K is:
//
//	absent                     → execute the handler; a 2xx/5xx response
//	                             is cached, a 4xx is delivered but NOT
//	                             cached (the request was rejected, so a
//	                             retry re-executes)
//	in-flight                  → 409 Conflict + Retry-After (never cached)
//	completed, same request    → replay the cached response — including
//	                             5xx: side effects may have happened, so
//	                             completed means completed
//	completed, DIFFERENT req   → 422 Unprocessable Entity (never cached)
//
// Requests without the header pass through untouched by default; with
// WithRequireKey they are refused with 428. State is in-memory and
// single-node: a restart forgets everything, and each replica has its
// own state. See DESIGN.md for the reasoning behind every decision above.
package idempotency

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"time"
)

// Header names used by the middleware.
const (
	// HeaderKey is the request header carrying the client-chosen key.
	HeaderKey = "Idempotency-Key"
	// HeaderReplayed marks responses served from cache rather than
	// produced by a fresh handler execution.
	HeaderReplayed = "Idempotency-Replayed"
)

// Middleware wraps handlers with idempotency-key semantics. Create with
// New, apply with Wrap. It owns no goroutines and needs no shutdown hook.
type Middleware struct {
	store        *store
	maxBodyBytes int64
	maxKeyLen    int
	requireKey   bool
}

// Option configures a Middleware.
type Option func(*Middleware)

// WithTTL sets how long a completed response is kept for replay, measured
// from completion. After expiry a retry re-executes. Default: 1 hour.
func WithTTL(d time.Duration) Option {
	return func(m *Middleware) { m.store.ttl = d }
}

// WithMaxBodyBytes caps the request body size (the body must be buffered
// to fingerprint it). Requests over the cap get 413. Default: 1 MiB.
func WithMaxBodyBytes(n int64) Option {
	return func(m *Middleware) { m.maxBodyBytes = n }
}

// WithMaxEntries caps the number of stored keys (keys are client-chosen
// memory). At capacity, requests with new keys get 503 + Retry-After.
// 0 means unlimited. Default: 10000.
func WithMaxEntries(n int) Option {
	return func(m *Middleware) { m.store.maxEntries = n }
}

// WithRequireKey makes the Idempotency-Key header mandatory: requests
// without one get 428 Precondition Required instead of passing through.
// Default: off.
func WithRequireKey() Option {
	return func(m *Middleware) { m.requireKey = true }
}

// WithMaxKeyLength caps accepted key length. Longer keys get 400.
// Default: 256.
func WithMaxKeyLength(n int) Option {
	return func(m *Middleware) { m.maxKeyLen = n }
}

// withClock injects a fake clock for tests.
func withClock(now func() time.Time) Option {
	return func(m *Middleware) { m.store.now = now }
}

// New builds a Middleware with sane defaults.
func New(opts ...Option) *Middleware {
	m := &Middleware{
		store: &store{
			entries:    make(map[string]*entry),
			ttl:        time.Hour,
			maxEntries: 10000,
			now:        time.Now,
		},
		maxBodyBytes: 1 << 20,
		maxKeyLen:    256,
	}
	for _, o := range opts {
		o(m)
	}
	return m
}

// Wrap decorates next with idempotency semantics.
func (m *Middleware) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get(HeaderKey)
		if key == "" {
			if m.requireKey {
				http.Error(w, "Idempotency-Key header required",
					http.StatusPreconditionRequired)
				return
			}
			next.ServeHTTP(w, r)
			return
		}

		if len(key) > m.maxKeyLen {
			http.Error(w, "idempotency key too long", http.StatusBadRequest)
			return
		}

		// The whole body must be buffered to fingerprint it; it is then
		// restored so the handler can read it as if we were never here.
		r.Body = http.MaxBytesReader(w, r.Body, m.maxBodyBytes)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "error reading request body", http.StatusBadRequest)
			}
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))

		fp := fingerprint(r.Method, r.URL.Path, body)

		// The single serialization point: two parallel requests with the
		// same key acquire a definite order here.
		outcome, e, cached := m.store.claim(key, fp)
		switch outcome {
		case outcomeReplay:
			writeCaptured(w, cached, true)
			return

		case outcomeConflict:
			http.Error(w,
				"idempotency key was already used for a different request",
				http.StatusUnprocessableEntity)
			return

		case outcomeInFlight:
			w.Header().Set("Retry-After", "1")
			http.Error(w,
				"request with this idempotency key is currently being processed",
				http.StatusConflict)
			return

		case outcomeFull:
			w.Header().Set("Retry-After", "5")
			http.Error(w,
				"idempotency store at capacity, try again later",
				http.StatusServiceUnavailable)
			return
		}

		// outcomeClaimed: this goroutine is the executor and must leave
		// the entry in a terminal state on every path out, or the key is
		// poisoned.
		rec := newRecorder()

		defer func() {
			if p := recover(); p != nil {
				// Nothing coherent to replay: free the key for a retry,
				// then re-panic so the server's own recovery still runs.
				m.store.abort(key)
				panic(p)
			}
		}()

		next.ServeHTTP(rec, r)

		// 2xx/5xx: cache first, then respond, so no follower can observe
		// a completed entry whose response isn't fully populated. 4xx:
		// release the claim so a retry re-executes — caching would trap
		// state-dependent rejections (429, 402) for the whole TTL.
		snap := rec.snapshot()
		if snap.status >= 400 && snap.status < 500 {
			m.store.abort(key)
		} else {
			m.store.complete(e, snap)
		}
		writeCaptured(w, snap, false)
	})
}

// fingerprint identifies a request: sha256 over method, path, and body,
// NUL-separated to prevent field-boundary ambiguity. The query string is
// deliberately excluded (path-routed APIs; include r.URL.RawQuery if
// yours is query-driven).
func fingerprint(method, path string, body []byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(method))
	h.Write([]byte{0})
	h.Write([]byte(path))
	h.Write([]byte{0})
	h.Write(body)
	var fp [32]byte
	copy(fp[:], h.Sum(nil))
	return fp
}
