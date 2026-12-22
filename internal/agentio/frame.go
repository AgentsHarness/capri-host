package agentio

import (
	"bufio"
	"bytes"
)

// ReadFrame returns one JSON line, including its newline, valid until the
// next read. Only oversized frames need a separate, short-lived buffer.
func ReadFrame(r *bufio.Reader, limit int) ([]byte, error) {
	var frame bytes.Buffer
	for {
		part, err := r.ReadSlice('\n')
		if len(part) > limit-frame.Len() {
			return nil, bufio.ErrTooLong
		}
		if err != bufio.ErrBufferFull && frame.Len() == 0 {
			return part, err
		}
		frame.Write(part)
		if err != bufio.ErrBufferFull {
			return frame.Bytes(), err
		}
	}
}
