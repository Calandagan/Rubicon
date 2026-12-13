package runner

import (
	"bytes"
	"strings"
	"sync"
)

// RingBuffer is a thread-safe fixed-capacity circular buffer for recent job logs.
type RingBuffer struct {
	mu   sync.Mutex
	buf  []byte
	cap  int
	pos  int
	full bool
}

// NewRingBuffer creates a ring buffer with the given capacity in bytes (default 64 KB).
func NewRingBuffer(capacity int) *RingBuffer {
	if capacity <= 0 {
		capacity = 64 * 1024
	}
	return &RingBuffer{
		buf: make([]byte, capacity),
		cap: capacity,
	}
}

// Write appends p into the circular buffer, overwriting oldest bytes when full.
func (r *RingBuffer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	origLen := len(p)
	if len(p) >= r.cap {
		copy(r.buf, p[len(p)-r.cap:])
		r.pos = 0
		r.full = true
		return origLen, nil
	}

	first := r.cap - r.pos
	if len(p) <= first {
		copy(r.buf[r.pos:], p)
		r.pos += len(p)
		if r.pos == r.cap {
			r.pos = 0
			r.full = true
		}
		return origLen, nil
	}

	copy(r.buf[r.pos:], p[:first])
	rem := len(p) - first
	copy(r.buf[0:], p[first:])
	r.pos = rem
	r.full = true
	return origLen, nil
}

// Bytes returns a chronological copy of the buffered bytes.
func (r *RingBuffer) Bytes() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()

	if !r.full {
		out := make([]byte, r.pos)
		copy(out, r.buf[:r.pos])
		return out
	}
	out := make([]byte, r.cap)
	n := copy(out, r.buf[r.pos:])
	copy(out[n:], r.buf[:r.pos])
	return out
}

// TailLines returns up to the last n lines currently in the ring buffer.
func (r *RingBuffer) TailLines(n int) string {
	data := r.Bytes()
	if len(data) == 0 {
		return ""
	}
	s := string(bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n")))
	if n <= 0 {
		return s
	}
	lines := strings.Split(s, "\n")
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	if len(lines) <= n {
		return strings.Join(lines, "\n")
	}
	return strings.Join(lines[len(lines)-n:], "\n")
}
