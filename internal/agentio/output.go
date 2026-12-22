package agentio

import "strings"

const OutputLimit = 512 << 10

// OutputTail keeps the most recent bytes of an agent's terminal output.
// Small streams grow on demand. Once full, next is the oldest byte.
type OutputTail struct {
	data []byte
	next int
}

func (t *OutputTail) Len() int { return len(t.data) }

func (t *OutputTail) Append(p []byte) {
	if len(p) >= OutputLimit {
		p = p[len(p)-OutputLimit:]
		t.data = t.data[:0]
		t.next = 0
	}
	if len(t.data) < OutputLimit {
		n := min(len(p), OutputLimit-len(t.data))
		if len(t.data)+n > cap(t.data) {
			size := min(OutputLimit, max(2*cap(t.data), len(t.data)+n))
			buf := make([]byte, len(t.data), size)
			copy(buf, t.data)
			t.data = buf
		}
		t.data = append(t.data, p[:n]...)
		p = p[n:]
	}
	if len(p) > 0 {
		n := copy(t.data[t.next:], p)
		copy(t.data, p[n:])
		t.next = (t.next + len(p)) % OutputLimit
	}
}

func (t *OutputTail) String() string {
	if t.next == 0 {
		return string(t.data)
	}
	var out strings.Builder
	out.Grow(len(t.data))
	out.Write(t.data[t.next:])
	out.Write(t.data[:t.next])
	return out.String()
}
