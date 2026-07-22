package idempotency

import (
	"sync"
	"time"
)

// Every idempotency key is in exactly one of three states:
//
//	absent ──claim──▶ in-flight ──complete──▶ completed ──(TTL expiry)──▶ absent
//	                      │
//	                      └────abort (panic, or 4xx response)────▶ absent
//
// An entry with resp == nil is in-flight; resp != nil is completed. The
// methods below (claim, complete, abort) are the ONLY code that mutates
// the map or an entry.
//
// Invariants:
//
//  1. s.mu guards the map AND all entry fields.
//  2. e.resp is set under the mutex and never mutated after, so observing
//     "completed" means observing a fully populated response.
//  3. An in-flight entry is never evicted — it IS the executor's claim,
//     and removing it would allow a second concurrent execution. The only
//     path that removes one is abort, called by the executor itself.

// outcome is the result of a claim attempt.
type outcome int

const (
	// outcomeClaimed: the key was absent; the caller is now the executor
	// and MUST later call complete or abort.
	outcomeClaimed outcome = iota

	// outcomeInFlight: another request with this key is executing now.
	outcomeInFlight

	// outcomeReplay: a completed response exists; serve it, don't execute.
	outcomeReplay

	// outcomeConflict: same key, different request fingerprint.
	outcomeConflict

	// outcomeFull: the store is at capacity and refuses new keys.
	outcomeFull
)

// entry is everything remembered about one idempotency key.
type entry struct {
	// fingerprint identifies which request this key was first used for.
	fingerprint [32]byte

	// resp is nil while in-flight, set once completed.
	resp *captured

	// expiresAt is set at claim and refreshed at completion, so the
	// client's retry window starts when there is a response to replay.
	expiresAt time.Time
}

// store: one mutex, one map. No goroutines — expired entries are
// reclaimed lazily on lookup and in bulk under capacity pressure.
type store struct {
	mu      sync.Mutex
	entries map[string]*entry

	ttl        time.Duration
	maxEntries int // 0 = unlimited

	// now is injected so TTL tests can use a fake clock.
	now func() time.Time
}

// claim is the single serialization point: lookup, expiry check, conflict
// check, and in-flight insertion in one mutex hold. Splitting the check
// from the insert would be a TOCTOU race producing two executors.
//
// On outcomeReplay the captured response is returned directly so callers
// never touch entry fields without holding the lock.
func (s *store) claim(key string, fp [32]byte) (outcome, *entry, *captured) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.entries[key]

	// Lazy expiry: an expired completed entry is treated as absent.
	// In-flight entries never expire (invariant 3).
	if ok && e.resp != nil && s.now().After(e.expiresAt) {
		delete(s.entries, key)
		ok = false
	}

	if !ok {
		// At capacity, reclaim expired entries in bulk before shedding.
		if s.maxEntries > 0 && len(s.entries) >= s.maxEntries {
			s.evictExpiredLocked()
			if len(s.entries) >= s.maxEntries {
				return outcomeFull, nil, nil
			}
		}
		e = &entry{
			fingerprint: fp,
			expiresAt:   s.now().Add(s.ttl),
		}
		s.entries[key] = e
		return outcomeClaimed, e, nil
	}

	// Conflict is checked before anything else: replaying another
	// request's response would be silent data corruption.
	if e.fingerprint != fp {
		return outcomeConflict, nil, nil
	}

	if e.resp == nil {
		return outcomeInFlight, nil, nil
	}
	return outcomeReplay, e, e.resp
}

// complete transitions in-flight → completed (invariant 2). Executor-only.
func (s *store) complete(e *entry, resp *captured) {
	s.mu.Lock()
	e.resp = resp
	e.expiresAt = s.now().Add(s.ttl)
	s.mu.Unlock()
}

// abort transitions in-flight → absent: the executor relinquishes its
// claim without leaving a replayable response (panic, or a 4xx that is
// deliberately not cached), so a retry may re-execute. Executor-only.
func (s *store) abort(key string) {
	s.mu.Lock()
	delete(s.entries, key)
	s.mu.Unlock()
}

// evictExpiredLocked removes every expired completed entry; caller must
// hold s.mu. Runs only from claim's capacity check: lazy expiry gives
// correctness, this bulk pass bounds memory, and the memory only matters
// once the map is full. O(n) at ≤10k entries is microseconds. In-flight
// entries are skipped (invariant 3) — execution deadlines belong to the
// handler layer (http.TimeoutHandler), not the idempotency layer.
func (s *store) evictExpiredLocked() {
	now := s.now()
	for k, e := range s.entries {
		if e.resp != nil && now.After(e.expiresAt) {
			delete(s.entries, k)
		}
	}
}

// len reports the current number of entries (test helper).
func (s *store) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}
