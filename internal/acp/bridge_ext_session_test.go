package acp

import (
	"context"
	"errors"
	"testing"
)

func TestSessionUsageNoActiveSession(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	b.mu.Lock()
	b.ready = true
	b.stdin = discardWriteCloser{}
	b.mu.Unlock()
	_, err := b.SessionUsage(context.Background(), "")
	var he *HTTPError
	if !errors.As(err, &he) || he.Code != 404 {
		t.Errorf("err = %v, want HTTPError 404", err)
	}
}
