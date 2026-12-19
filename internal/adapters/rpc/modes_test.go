package rpc

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestCodexPermissionSurvivesReopenAndRestart(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	driver := &Driver{Kind: "codex", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=codex"}}
	cfg := runtime.Config{Dir: t.TempDir(), Preferred: "codex"}
	host := runtime.New(cfg, driver)
	defer func() { host.Shutdown() }()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	id, err := host.CreateSession(ctx, capri.SessionConfig{Cwd: t.TempDir(), RuntimeID: "codex", RuntimeMode: &capri.ModePatch{Permission: "read-only"}})
	if err != nil {
		t.Fatal(err)
	}
	target := capri.RuntimeModesRequest{RuntimeID: "codex", SessionID: id}
	check := func(want string, patch *capri.ModePatch) {
		t.Helper()
		got, err := host.RuntimeModes(ctx, target, patch)
		if err != nil || got.Permission != want || got.Plan != nil {
			t.Fatal(want, got, err)
		}
	}
	if _, err := host.CloseSession(ctx, id); err != nil {
		t.Fatal(err)
	}
	driver.Env = append(driver.Env, "CAPRI_TEST_RPC_RESUME=1")
	check("read-only", nil)
	check("workspace-write", &capri.ModePatch{Permission: "workspace-write"})
	check("auto", &capri.ModePatch{Permission: "auto"})
	host.Shutdown()
	host = runtime.New(cfg, driver)
	check("auto", nil)
	if _, err := host.RuntimeModes(ctx, target, &capri.ModePatch{Permission: "unrecognized"}); err == nil {
		t.Fatal("invalid grant")
	}
	check("auto", nil)
	check("read-only", &capri.ModePatch{Permission: "read-only"})
}

func TestCodexTurnPolicy(t *testing.T) {
	for _, tc := range []struct{ permission, sandbox, policy, approval, reviewer string }{
		{"read-only", "read-only", "readOnly", "on-request", "user"},
		{"workspace-write", "workspace-write", "workspaceWrite", "on-request", "user"},
		{"auto", "workspace-write", "workspaceWrite", "on-request", "auto_review"},
		{"danger-full-access", "danger-full-access", "dangerFullAccess", "never", "user"},
	} {
		thread := object{}
		codexThreadPolicy(thread, tc.permission)
		if thread["sandbox"] != tc.sandbox || thread["approvalPolicy"] != tc.approval || thread["approvalsReviewer"] != tc.reviewer {
			t.Fatal(tc, thread)
		}
		params := object{}
		codexTurnPolicy(params, tc.permission)
		if params["sandboxPolicy"].(object)["type"] != tc.policy || params["approvalPolicy"] != tc.approval || params["approvalsReviewer"] != tc.reviewer {
			t.Fatal(tc, params)
		}
	}
}
