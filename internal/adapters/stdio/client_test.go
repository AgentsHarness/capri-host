package stdio

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"testing/synctest"
)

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
