package goidempotencykeys

import (
	"bytes"
	"net/http"
)

// record is the JSON form of a stored response.
type record struct {
	Status int `json:"s"`

	Header map[string][]string `json:"h,omitempty"`

	Body []byte `json:"b,omitempty"`
}

// bufferedWriter holds the handler's response in memory until the middleware has stored it.
// When the body outgrows the limit, or the handler flushes, it switches to pass-through: the
// response is sent to the client as it is produced and is not stored.
type bufferedWriter struct {
	dst http.ResponseWriter

	limit int

	header http.Header

	snapshot http.Header

	status int

	wrote bool

	body bytes.Buffer

	passthrough bool

	committed bool
}

func newBufferedWriter(dst http.ResponseWriter, limit int) *bufferedWriter {
	return &bufferedWriter{dst: dst, limit: limit, header: make(http.Header)}
}

// Header returns the header map the handler fills in.
func (b *bufferedWriter) Header() http.Header {
	return b.header
}

// WriteHeader records the status and a snapshot of the headers. Later calls are ignored.
// Codes outside 200-599 (including informational 1xx codes) are reported as 500.
func (b *bufferedWriter) WriteHeader(code int) {
	if b.wrote {
		return
	}
	if code < 200 || code > 599 {
		code = http.StatusInternalServerError
	}
	b.wrote = true
	b.status = code
	b.snapshot = b.header.Clone()
}

// Write buffers p, or forwards it once the writer is in pass-through mode.
func (b *bufferedWriter) Write(p []byte) (int, error) {
	b.WriteHeader(http.StatusOK)
	if b.passthrough {
		return b.dst.Write(p)
	}
	if b.body.Len()+len(p) > b.limit {
		b.startPassthrough()
		return b.dst.Write(p)
	}
	return b.body.Write(p)
}

// Flush switches to pass-through mode: a streamed response cannot be stored.
func (b *bufferedWriter) Flush() {
	b.WriteHeader(http.StatusOK)
	if !b.passthrough {
		b.startPassthrough()
	}
	if f, ok := b.dst.(http.Flusher); ok {
		f.Flush()
	}
}

func (b *bufferedWriter) startPassthrough() {
	b.passthrough = true
	b.commit()
}

// commit sends status, headers and the buffered body to the client, once.
func (b *bufferedWriter) commit() {
	if b.committed {
		return
	}
	b.committed = true
	h := b.dst.Header()
	for name, values := range b.snapshot {
		h[name] = append([]string(nil), values...)
	}
	b.dst.WriteHeader(b.status)
	if b.body.Len() > 0 {
		_, _ = b.dst.Write(b.body.Bytes())
		b.body.Reset()
	}
}
