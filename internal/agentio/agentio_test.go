package agentio

import (
	"bufio"
	"bytes"
	"io"
	"strings"
	"testing"
)

func TestOutputTailWrapAndReplace(t *testing.T) {
	var tail OutputTail
	var want string
	for i, size := range []int{0, 7, OutputLimit - 9, 5, OutputLimit - 1, 11, OutputLimit, OutputLimit + 19, 3} {
		chunk := bytes.Repeat([]byte{byte(i)}, size)
		want += string(chunk)
		want = want[max(0, len(want)-OutputLimit):]
		tail.Append(chunk)
		clear(chunk)
		if tail.String() != want || tail.Len() != len(want) || cap(tail.data) > OutputLimit {
			t.Fatalf("chunk %d: len=%d cap=%d", i, tail.Len(), cap(tail.data))
		}
	}
}

func TestReadFrameBoundaries(t *testing.T) {
	const limit = 128
	large := strings.Repeat("x", limit-1) + "\n"
	last := strings.Repeat("z", 71)
	r := bufio.NewReaderSize(strings.NewReader(large+"{}\r\n"+last), 32)
	for _, tc := range []struct {
		want string
		err  error
	}{{large, nil}, {"{}\r\n", nil}, {last, io.EOF}, {"", io.EOF}} {
		line, err := ReadFrame(r, limit)
		if string(line) != tc.want || err != tc.err {
			t.Fatalf("line %q, err %v", line, err)
		}
	}
	src := strings.NewReader(strings.Repeat("x", limit*10))
	if _, err := ReadFrame(bufio.NewReaderSize(src, 32), limit); err != bufio.ErrTooLong || src.Len() == 0 {
		t.Fatalf("overlong frame consumed until end or returned wrong error: %v", err)
	}
}
