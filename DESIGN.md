# Design notes

The whole library is a per-key state machine:

    absent → in-flight → completed → (expiry) → absent

with a single serialization point, `store.claim`. It does the lookup, the
expiry check, the conflict check, and the in-flight insertion in one mutex
hold. Everything expensive — running the handler, hashing the body —
happens outside the lock.

## 1. A retry arrives while the first execution is still running

It gets an immediate `409` with `Retry-After: 1`. Clients that use
idempotency keys have retry loops by definition; "come back in a second"
costs them one retry cycle and costs the server nothing.

Rejected: holding the retry open until the first execution finishes, then
replaying. Nicer for the client, but it pins a goroutine and a connection
per waiter and adds two failure modes (waiter timeout, waiter cancellation)
for a small win. If it's ever needed, it's a localized change: a per-entry
`done` channel closed at complete/abort, waited on in the in-flight branch.

## 2. Same key, different request

Every keyed request is fingerprinted — SHA-256 over method, path, and body,
NUL-separated so field boundaries can't blur — and checked at claim time. A
mismatch gets `422`. This check runs before anything else, because the
failure it prevents is the worst one available: silently handing a caller
the response to a different request.

Rejected: storing the whole body for byte-exact comparison. More precise,
but unbounded memory per key, and a SHA-256 collision isn't a realistic
threat when the goal is catching client bugs. One deliberate scope cut: the
query string isn't fingerprinted (path-routed API assumed); adding
`RawQuery` is a one-line change.

## 3. Which failures replay, which re-execute

The line runs between 4xx and everything else — that's where side-effect
risk divides. A completed 2xx or 5xx is cached and replayed, even a 500: by
the time a server error exists, side effects may already have happened
(charge captured, row written), and re-executing risks exactly the double
execution this library exists to prevent. A fresh attempt takes a fresh
key. A completed 4xx is delivered but never cached; the claim is released
and a retry re-executes. Rejections happen at validation, before anything
irreversible, and caching them traps state-dependent cases — a 429 replayed
long after the rate limit reset, a 402 replayed after the account got
funded. A panic is the third case: nothing coherent exists to replay, so
the claim is deleted (a retry may re-execute) and the panic propagates to
the server's own recovery. Leaving the entry behind would poison the key.

Rejected: re-executing on 5xx — tempting because 5xx is often transient,
but it assumes failed executions had no side effects, the one assumption an
idempotency layer can't make. Also rejected: replaying 4xx too, Stripe's
model — simpler, but it has exactly the 429 trap above. Residual risk: a
handler that performs side effects and *then* returns 4xx re-executes them
on retry; that path should return 5xx instead.

## 4. Bounded memory on one node

Each entry has a TTL, anchored at completion rather than claim — a slow
handler shouldn't eat into the client's retry window. Two mechanisms
enforce it: lazy expiry inside `claim` handles correctness (staleness is
checked at the only place replays come from, so a stale entry can never be
replayed), and a bulk eviction pass when the map hits its cap handles
memory (idle keys are never looked up, so the only moment their memory
matters is when the map is full — that's the only time the O(n) pass runs).
No background goroutine, no lifecycle, nothing to close. At capacity, new
keys get `503` + `Retry-After` — visible load shedding — rather than
silently evicting someone else's entry. In-flight entries are never evicted
by anything: the entry is the executor's mutual exclusion, and removing it
would allow a second concurrent execution. A hung handler therefore pins
its entry; deadlines are the handler layer's job (`http.TimeoutHandler`).

Rejected: LRU — recency is the wrong signal (the entry most likely to be
needed is the one mid-retry-loop, exactly what pressure-LRU evicts first),
and TTL is a contract while LRU is a heuristic. Also rejected: a background
sweeper goroutine — reclaims idle memory sooner, but costs a `Close` every
caller must remember and a goroutine that can leak, while the cap already
bounds the worst case. Disclosed cost: after expiry or a restart, a late
retry silently re-executes — the store can't tell "never seen" from
"forgotten", and the TTL is where that trade gets tuned.

## 5. Requests without a key

They pass through untouched, body unread. The protocol is opt-in, and
rejecting keyless requests by default would break every caller that isn't
participating. For endpoints where an unprotected request is scarier than a
rejected one — payments — `WithRequireKey()` flips it: a missing key gets
`428 Precondition Required`, closing the silent hole where a client forgets
the header and quietly loses all protection.

Rejected: requiring the key unconditionally — right instinct for a payment
API, wrong default for a library that wraps arbitrary handlers.

## Beyond one node (out of scope, but what changes)

The map moves to shared storage — Redis is the natural shape — and each
atomic operation gets re-expressed in its primitives: `claim` becomes
`SET key <marker> NX PX <ttl>`, `complete` writes the serialized response,
and discovering completion becomes polling or pub/sub. One failure mode
appears that a single process structurally can't have: the executor dies
between claim and completion, orphaning the claim. So the in-flight marker
needs its own TTL, which turns the pin into a lease, and lease expiry
reopens a small double-execution window that has to be closed at the
handler level (a unique constraint on the operation, say). In exchange,
persistence means replays survive restarts.

## Known limitations

Request bodies are fully buffered — fingerprinting requires it — so
streaming request bodies aren't supported. Streaming and hijacked responses
(SSE, websockets) aren't either: the recorder deliberately implements
neither `http.Flusher` nor `http.Hijacker`, so a handler's type assertion
fails and it degrades gracefully. Cached response bodies are bounded only
indirectly, through the TTL and the entry cap, not per-entry.
