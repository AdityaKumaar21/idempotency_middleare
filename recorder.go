package idempotency

import (
	"bytes"
	"net/http"
)

// captured is an immutable snapshot of a handler's response. Once built
// it is never mutated (invariant 2 in store.go depends on this).
type captured struct {
	status int
	header http.Header
	body   []byte
}

// recorder implements http.ResponseWriter and records instead of sending.
//
// http.Flusher and http.Hijacker are deliberately NOT implemented: a
// streaming or hijacked response cannot be captured-and-replayed, so a
// handler's type assertion fails and it degrades gracefully.
type recorder struct {
	status      int
	wroteHeader bool
	header      http.Header
	buf         bytes.Buffer
}

func newRecorder() *recorder {
	return &recorder{
		// Mirror net/http: no WriteHeader call means implicit 200.
		status: http.StatusOK,
		header: make(http.Header),
	}
}

func (r *recorder) Header() http.Header { return r.header }

func (r *recorder) WriteHeader(code int) {
	// net/http ignores a second WriteHeader call; so do we.
	if r.wroteHeader {
		return
	}
	r.status = code
	r.wroteHeader = true
}

func (r *recorder) Write(b []byte) (int, error) {
	r.wroteHeader = true
	return r.buf.Write(b)
}

// snapshot deep-copies into an immutable captured: the handler may reuse
// its buffers after ServeHTTP, and http.Header is a map — storing aliases
// would let the cached response change under a later replay.
func (r *recorder) snapshot() *captured {
	h := make(http.Header, len(r.header))
	for k, vv := range r.header {
		cp := make([]string, len(vv))
		copy(cp, vv)
		h[k] = cp
	}
	body := make([]byte, r.buf.Len())
	copy(body, r.buf.Bytes())
	return &captured{status: r.status, header: h, body: body}
}

// writeCaptured plays a snapshot into a real ResponseWriter; replays are
// marked Idempotency-Replayed: true.
func writeCaptured(w http.ResponseWriter, c *captured, replayed bool) {
	dst := w.Header()
	for k, vv := range c.header {
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
	if replayed {
		dst.Set("Idempotency-Replayed", "true")
	}
	w.WriteHeader(c.status)
	w.Write(c.body) //nolint:errcheck // nothing useful to do if the client is gone
}
