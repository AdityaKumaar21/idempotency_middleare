# idempotency

Idempotency-key middleware for Go HTTP APIs. No dependencies, just the
standard library.

The problem it solves: a client POSTs a payment, the connection drops, and
they retry. Did the first request go through? Without protection, the retry
charges the card twice. With this middleware, the client sends an
`Idempotency-Key` header and the same key can only ever execute the handler
once — retries get a copy of the original response instead.

## Usage

```go
mw := idempotency.New(
    idempotency.WithTTL(5 * time.Minute),
)

http.Handle("/pay", mw.Wrap(payHandler))
```

That's it. There are no goroutines and nothing to shut down — expired
entries get cleaned up during normal lookups, and in bulk if the store ever
fills up.

## What a request gets back

A request arrives with key `K`:

| `K` is...                        | The client gets...                                   |
|----------------------------------|------------------------------------------------------|
| new                              | a real execution; 2xx/5xx responses are cached for the TTL, 4xx responses are not |
| currently executing              | `409` with `Retry-After` — come back in a second     |
| done, same request               | the cached response, marked `Idempotency-Replayed: true` |
| done, but different body/route   | `422` — the key was reused for something else        |

A few more cases:

- No key at all: the request passes through untouched. Turn on
  `WithRequireKey()` if you'd rather reject those with a `428`.
- Body over the limit: `413`. Key too long: `400`.
- Store full: new keys get `503` + `Retry-After`, but existing keys keep
  their replay guarantee.

Why replay 5xx errors instead of retrying them? Because by the time the
handler produced a 500, it may already have charged the card. Completed
means completed. 4xx is different — those are rejections, produced before
side effects, and caching them would just trap the client (imagine a 429
replayed for an hour after the rate limit reset).

Everything lives in memory on a single node. A restart forgets all keys,
and each replica has its own store. `DESIGN.md` has the reasoning behind
each of these calls, and what would change beyond one node.

## Tests

```sh
go test -race ./...
```

The test names double as the contract — each one proves a claimed semantic
(`TestHandlerExecutesOnceUnderConcurrentRetries`,`TestServerErrorIsReplayedNotReexecuted`,
`TestPanicDeletesEntryAndAllowsReexecution`, ...). TTL tests run on an
injected clock, so there's no `time.Sleep` anywhere and the suite is
instant.

## Example

```sh
go run ./example
```

Then follow the guided tour in the comment at the top of
`example/main.go` — it walks every state of the machine with curl,
including the parallel-duplicate 409 and TTL expiry.
