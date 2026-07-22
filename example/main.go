// Command example runs a tiny payment server demonstrating the middleware.
//
//	go run ./example
//
// Then, in another terminal — the handler takes 2 seconds, so you can watch
// every state of the machine with your own eyes:
//
//	# 1. Fresh execution (waits ~2s, returns a new payment id):
//	curl -i -X POST localhost:8082/pay -H 'Idempotency-Key: abc' -d '{"amount":100}'
//
//	# 2. Run the same command again within ~1 minute: instant replay,
//	#    same payment id, note the Idempotency-Replayed: true header.
//
//	# 3. Run it twice in parallel with a FRESH key to see the 409:
//	curl -i -X POST localhost:8082/pay -H 'Idempotency-Key: dup' -d '{}' &
//	curl -i -X POST localhost:8082/pay -H 'Idempotency-Key: dup' -d '{}'
//
//	# 4. Same key, different body → 422 conflict:
//	curl -i -X POST localhost:8082/pay -H 'Idempotency-Key: abc' -d '{"amount":999}'
//
//	# 5. No key → always executes (two runs = two payment ids):
//	curl -i -X POST localhost:8082/pay -d '{}'
//
//	# 6. Wait past the 1-minute TTL and repeat step 1: the key has been
//	#    forgotten, so it executes freshly with a new payment id.
package main

import (
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/AdityaKumaar21/idempotency"
)

func main() {
	mw := idempotency.New(
		idempotency.WithTTL(1*time.Minute), // short, so the demo can show expiry
		idempotency.WithMaxBodyBytes(1<<20),
	)

	// The "payment processor": slow and side-effectful, i.e. exactly the
	// kind of endpoint that must never run twice for one logical request.
	var payments atomic.Int64
	pay := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(8 * time.Second) // pretend to talk to a card network
		id := payments.Add(1)
		log.Printf("EXECUTED payment %d (this line printing twice for one key = bug)", id)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"payment_id": %d, "status": "charged"}`, id)
	})

	http.Handle("/pay", mw.Wrap(pay))

	log.Println("listening on :8082 — see the comment at the top of example/main.go for a guided tour")
	log.Fatal(http.ListenAndServe(":8082", nil))
}
