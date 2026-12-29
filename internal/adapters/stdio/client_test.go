package stdio

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestExplicitSessionInUse(t *testing.T) {
	for _, raw := range []Object{
		{"code": "session_in_use"},
		{"code": float64(-32603), "data": Object{"kind": "session_in_use"}},
		{"data": Object{"code": "session_in_use"}},
	} {
		err := parseRejection(raw)
		event := protocol.FailedTurn("turn", err).LiveError()
		if event["code"] != "session_in_use" || Map(event["meta"])["promptId"] != "turn" {
			t.Fatal(event)
		}
	}
	if errors.Is(parseRejection(Object{"message": "session_in_use"}), protocol.ErrSessionInUse) {
		t.Fatal("plain text is not an ownership code")
	}
}

func TestParseRejection(t *testing.T) {
	for _, tc := range []struct {
		message string
		data    any
		want    string
	}{
		{"Internal error", Object{"details": " failed: token=secret ", "stack": "private"}, "failed: token=***"},
		{"Internal Error", Object{"message": "model unavailable"}, "model unavailable"},
		{"", Object{"error": Object{"message": "request declined"}}, "request declined"},
		{"Internal error", "connect https://user:pass@example.org/api?secret=123", "connect https://example.org/api"},
		{"Internal error", Object{"details": "  ", "stack": "private"}, "Internal error"},
		{"Internal error", Object{"details": Object{"token": "secret"}}, "Internal error"},
		{"Internal error", strings.Repeat("错", 2001), strings.Repeat("错", 2000)},
		{"model unavailable", Object{"details": "private"}, "model unavailable"},
		{"", nil, "Agent 拒绝了请求"},
	} {
		err := parseRejection(Object{"code": float64(-32603), "message": tc.message, "data": tc.data})
		if err.Code != -32603 || err.Error() != tc.want {
			t.Errorf("got (%d, %q), want (-32603, %q)", err.Code, err, tc.want)
		}
	}
	if err := parseRejection("plain rejection"); err.Code != 0 || err.Error() != "plain rejection" {
		t.Fatal(err)
	}
}

func TestCloseWithInheritedStdout(t *testing.T) {
	const testArg = "-test.run=^TestCloseWithInheritedStdout$"
	switch os.Getenv("CAPRI_STDOUT_FIXTURE") {
	case "launcher":
		child := exec.Command(os.Args[0], testArg)
		child.Env = append(os.Environ(), "CAPRI_STDOUT_FIXTURE=writer")
		child.Stdout = os.Stdout
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		return
	case "writer":
		// Keep the launcher's pipe alive until the Host closes its read end.
		os.Stdout.WriteString("{\"method\":\"ready\"}\n")
		for range 80 {
			time.Sleep(100 * time.Millisecond)
			if _, err := os.Stdout.WriteString("\n"); err != nil {
				return
			}
		}
		return
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{})
	client, err := Spawn(bin, t.TempDir(), []string{"CAPRI_STDOUT_FIXTURE=launcher"}, []string{testArg}, func(_ *Client, frame Object) {
		if frame["method"] == "ready" {
			close(ready)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("child did not inherit stdout")
	}
	start := time.Now()
	client.Close()
	if elapsed := time.Since(start); elapsed > 5*time.Second || client.AgentPID() != 0 {
		t.Fatalf("client still waited for the inherited pipe: %v", elapsed)
	}
}

func TestCancelledPollKeepsSharedInputOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader, writer := io.Pipe()
		defer reader.Close()
		client := &Client{in: writer, writeSlot: make(chan struct{}, 1)}
		poll := func(ctx context.Context, method string) <-chan error {
			result := make(chan error, 1)
			go func() {
				_, err := client.Call(ctx, Object{"method": method})
				result <- err
			}()
			synctest.Wait()
			return result
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		writing := poll(ctx, "first")
		queued := poll(ctx, "queued")
		cancel()
		synctest.Wait()

		// The Agent resumes reading after the browser has switched panels.
		// Complete the frame already being written and skip the queued one.
		decoder := json.NewDecoder(reader)
		read := func(method string) {
			t.Helper()
			var frame Object
			if err := decoder.Decode(&frame); err != nil || frame["method"] != method {
				t.Fatalf("expected %s, got %v (%v)", method, frame, err)
			}
		}
		read("first")
		for _, result := range []<-chan error{writing, queued} {
			if err := <-result; !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled request: %v", err)
			}
		}
		sent := make(chan error, 1)
		go func() { sent <- client.Send(Object{"method": "follow-up"}) }()
		read("follow-up")
		if err := <-sent; err != nil {
			t.Fatal(err)
		}
	})
}

func TestCancelledStalledWriteUnblocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader, writer := io.Pipe()
		defer reader.Close()
		client := &Client{in: writer, writeSlot: make(chan struct{}, 1)}
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() { result <- client.send(ctx, Object{"method": "stalled"}) }()
		synctest.Wait()
		cancel()
		if err := <-result; !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("stalled Agent pipe: %v", err)
		}
	})
}
