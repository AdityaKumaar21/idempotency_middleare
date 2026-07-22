# Design notes

The whole library is a per-key state machine:

    absent → in-flight → completed → (expiry) → absent

with a single serialization point, `store.claim`. It does the lookup, the
expiry check, the conflict check, and the in-flight insertion in one mutex
hold. Everything expensive — running the handler, hashing the body —
happens outside the lock.

Five decisions shaped it. Here's each one, with the road not taken.

## 1. A retry arrives while the first execution is still running

It gets an immediate `409` with `Retry-After: 1`. Clients that use
idempotency keys have retry loops by definition; telling them "come back in
a second" costs them one retry cycle and costs the server nothing.

The alternative was to hold the retry open until the first execution
finishes, then replay. Nicer for the client, but it pins a goroutine and a
connection per waiter and brings two new failure modes (waiter timeout,
waiter cancellation) for a small win. If it's ever needed, it's a localized
change: add a per-entry `done` channel, close it in complete and abort,
wait on it in the in-flight branch. An always-closed, never-awaited channel
used to sit in the code as that seam; it was dead weight, so now the seam
is this paragraph.

## 2. Same key, different request

Every keyed request is fingerprinted — SHA-256 over method, path, and body,
NUL-separated so field boundaries can't blur — and the fingerprint is
stored at claim time. A mismatch gets `422`. This check runs before
anything else, because the failure it prevents is the worst one available:
silently handing a caller the response to a different request.

Storing the whole body for byte-exact comparison would be more precise, but
that's unbounded memory per key, and a SHA-256 collision isn't a realistic
threat when the goal is catching client bugs. One deliberate scope cut: the
query string isn't part of the fingerprint, on the assumption of a
path-routed API. If yours is query-driven, adding `RawQuery` is a one-line
change.

## 3. Which failures replay, which re-execute

The line runs between 4xx and everything else, because that's where the
side-effect risk actually divides.

A completed 2xx or 5xx is cached and replayed — even a 500. By the time a
server error exists, side effects may already have happened (charge
captured, row written), and re-executing risks exactly the double execution
this library exists to prevent. Want a fresh attempt? Use a fresh key.
Re-executing on 5xx is tempting because those errors are often transient,
but it assumes failed executions had no side effects — the one assumption
an idempotency layer can't make.

A completed 4xx is delivered but never cached; the claim is released and a
retry re-executes. A 4xx means the request was rejected, which almost
always happens at validation time, before anything irreversible. Caching it
would trap state-dependent rejections for the whole TTL — a 429 replayed
long after the rate limit reset, a 402 replayed after the account got
funded. Deterministic rejections like malformed JSON lose nothing: an
identical retry recomputes the identical 4xx. (Stripe caches everything,
4xx included. Simpler rule, but it has exactly this trap.) The residual
risk is a handler that performs side effects and *then* returns 4xx — that
path re-executes on retry, so don't write that handler; return 5xx or 2xx
there instead. A configurable status predicate also came up and was cut:
flexibility the need hasn't earned.

A panic is the third case: the handler died without producing anything
coherent to replay. The recovery path deletes the claim so a retry can
re-execute, then re-panics so the server's own recovery still sees it.
Leaving the entry behind would poison the key — every future retry told 409
for an execution that will never finish.

## 4. Bounded memory on one node

Each entry has a TTL, anchored at completion rather than claim — a slow
handler shouldn't eat into the client's retry window. Two mechanisms
enforce it. Lazy expiry inside `claim` handles correctness: staleness is
checked at the only place replays come from, so a stale entry can never be
replayed. Bulk eviction when the map hits capacity handles memory: keys
nobody retries again would otherwise never be looked up and never
reclaimed, but that memory only matters when the map is full, so that's the
only time the O(n) pass runs (microseconds at the 10k-entry cap). The nice
side effect: no background goroutine, no lifecycle, nothing to close.

The cap itself is the backstop against key-minting bursts. When it's hit,
new keys get `503` + `Retry-After` — visible load shedding — rather than
silently evicting someone else's entry and breaking the promise made to
them. And in-flight entries are never evicted by anything: the entry is the
executor's mutual exclusion, and removing it would allow a second
concurrent execution. The consequence is that a hung handler pins its
entry; deadlines are the handler layer's job (`http.TimeoutHandler`), not
this one's.

Considered and dropped: LRU, because recency is the wrong signal here (the
entry most likely to be needed is the one mid-retry-loop, which is exactly
what pressure-LRU evicts first), and TTL is a contract while LRU is a
heuristic. An expiry min-heap and per-entry timers, because a ≤10k-entry
map doesn't need the asymptotics. A background sweeper goroutine, because
it reclaims idle memory a bit sooner but charges for it with a lifecycle —
a `Close` every caller must remember, a goroutine that can leak — while the
cap already bounds the worst case.

Two costs worth stating plainly. After expiry or a restart, a late retry
silently re-executes: the store can't tell "never seen" from "forgotten",
and the TTL is where that trade gets tuned. And expired entries linger
until their key is looked up or the pressure pass runs — worst-case memory
is the cap either way.

## 5. Requests without a key

They pass through untouched, body unread. The protocol is opt-in, and
rejecting keyless requests by default would break every caller that isn't
participating and make gradual rollout impossible. But for endpoints where
an unprotected request is scarier than a rejected one — payments —
`WithRequireKey()` flips it: a missing key gets `428 Precondition
Required`, closing the silent hole where a client forgets the header and
quietly loses all protection. Requiring the key unconditionally was the
right instinct for a payment API and the wrong default for a library that
wraps arbitrary handlers, so it's an option, not the default.

## Beyond one node (out of scope, but thought through)

The map moves to shared storage — Redis is the natural shape — and each
atomic operation gets re-expressed in its primitives: `claim` becomes
`SET key <marker> NX PX <ttl>`, `complete` writes the serialized response,
and discovering completion becomes polling or pub/sub. One failure mode
appears that a single process structurally can't have: the executor dies
between claim and completion and orphans the claim. So the in-flight marker
needs its own TTL, which turns the pin into a lease, and lease expiry
reopens a small double-execution window that has to be closed at the
handler level (a unique constraint on the operation, say). In exchange,
persistence means replays survive restarts.

## Known limitations

Request bodies are fully buffered — fingerprinting requires it — so
streaming request bodies aren't supported. Streaming and hijacked responses
(SSE, websockets) aren't either: the recorder deliberately implements
neither `http.Flusher` nor `http.Hijacker`, so a handler's type assertion
fails and it degrades gracefully instead of the middleware pretending to
support what it can't replay. Cached response bodies are bounded only
indirectly, through the TTL and the entry cap, not per-entry.
