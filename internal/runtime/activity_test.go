package runtime

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestActivitySourceState(t *testing.T) {
	blocked := make(chan struct{})
	defer close(blocked)
	got := activitySource(true, 10*time.Millisecond, func(context.Context) (protocol.ActivityRows[string], error) {
		<-blocked
		return protocol.ActivityRows[string]{}, nil
	})
	if got.State != "failed" || got.Reason != "timeout" || got.Complete || got.Items == nil {
		t.Fatal(got)
	}
	for _, tc := range []struct {
		enabled, partial bool
		err              error
		state, reason    string
		complete         bool
	}{
		{false, false, nil, "unsupported", "", false},
		{true, false, protocol.ErrUnsupported, "unsupported", "", false},
		{true, false, errors.New("private provider details"), "failed", "unavailable", false},
		{true, true, nil, "ok", "", false},
		{true, false, nil, "ok", "", true},
	} {
		got := activitySource(tc.enabled, time.Second, func(context.Context) (protocol.ActivityRows[string], error) {
			if !tc.enabled {
				panic("unsupported source called")
			}
			return protocol.ActivityRows[string]{Partial: tc.partial}, tc.err
		})
		if got.State != tc.state || got.Reason != tc.reason || got.Complete != tc.complete || got.At == 0 || got.Items == nil {
			t.Fatal(got)
		}
	}
}
