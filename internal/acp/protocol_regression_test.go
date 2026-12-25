package acp

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestInitializeCapabilitiesUseACPMetadataKey(t *testing.T) {
	b, w := metaReadyBridge(t)
	b.ready = false
	b.cmd = &exec.Cmd{Process: &os.Process{Pid: 1}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- b.ensureBooted(ctx) }()
	deadline := time.After(2 * time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	var message map[string]any
	for message == nil {
		select {
		case <-deadline:
			b.resetRoster("test")
			cancel()
			<-done
			t.Fatal("initialize was not written")
		case <-ticker.C:
			message = w.last()
		}
	}
	b.onAgentMessage(map[string]any{"id": message["id"], "error": map[string]any{"code": -32000, "message": "stop"}})
	cancel()
	<-done
	caps := message["params"].(map[string]any)["clientCapabilities"].(map[string]any)
	if _, ok := caps["_meta"].(map[string]any); !ok {
		t.Fatalf("ACP capabilities missing _meta: %#v", caps)
	}
	if _, ok := caps["meta"]; ok {
		t.Fatal("legacy meta capability key remains")
	}
}

func TestAgentRequestMustNotResolveSameIDHostRequest(t *testing.T) {
	b, _ := metaReadyBridge(t)
	pending := make(chan rpcResult, 1)
	b.pending.Store("7", pending)
	row := pushPermission(t, b, permissionParams(allowAlwaysOption()), 7)
	t.Cleanup(func() { _ = b.RespondInteraction(cancelCard(row)) })
	if _, ok := b.pending.Load("7"); !ok {
		t.Fatal("agent permission request consumed unrelated host RPC with same numeric id")
	}
	if _, ok := b.clientReqs.Load(row.RequestID); !ok {
		t.Fatal("permission was not forwarded")
	}
	b.onAgentMessage(map[string]any{"id": float64(7), "result": map[string]any{"stopReason": "end_turn"}})
	select {
	case res := <-pending:
		if res.result["stopReason"] != "end_turn" {
			t.Fatalf("wrong result: %+v", res)
		}
	default:
		t.Fatal("real response did not complete host RPC")
	}
}

func TestUnknownSessionCancelIsIsolated(t *testing.T) {
	b, _ := metaReadyBridge(t)
	row := pushPermission(t, b, permissionParams(allowAlwaysOption()), 7)
	t.Cleanup(func() { _ = b.RespondInteraction(cancelCard(row)) })
	b.CancelWithMeta("missing-session", nil)
	if _, ok := b.clientReqs.Load(row.RequestID); !ok {
		t.Fatal("cancelling an unknown session removed another session's permission request")
	}
}

func TestProcessResetRetiresClientRequests(t *testing.T) {
	b, _ := metaReadyBridge(t)
	row := pushPermission(t, b, permissionParams(allowAlwaysOption()), 7)
	t.Cleanup(func() { _ = b.RespondInteraction(cancelCard(row)) })
	b.resetRoster("test-process-exit")
	if _, ok := b.clientReqs.Load(row.RequestID); ok {
		t.Fatalf("request %s remains actionable after process reset", row.RequestID)
	}
}

func TestExplicitSessionRequiredEvenWithActiveGrokSession(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := b.PromptWithOpts(ctx, "", []ContentBlock{{"type": "text", "text": "hello"}}, PromptOpts{}); err == nil {
		t.Fatal("implicit prompt accepted")
	}
	b.Cancel("")
	if _, err := b.SessionDelete(ctx, ""); err == nil {
		t.Fatal("implicit deletion accepted")
	}
	if _, err := b.CloseSession(ctx, ""); err == nil {
		t.Fatal("implicit close accepted")
	}
	if w.last() != nil || b.SessionInfo("") != nil || !b.HasSession("s1") {
		t.Fatal("operation reached the active session", w.last())
	}
}
