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
	check("read-only", &capri.ModePatch{Permission: "read-only"})
	host.Shutdown()
	host = runtime.New(cfg, driver)
	check("read-only", nil)
	if _, err := host.RuntimeModes(ctx, target, &capri.ModePatch{Permission: "unrecognized"}); err == nil {
		t.Fatal("invalid grant")
	}
	check("read-only", nil)
}

func TestCodexTurnPolicy(t *testing.T) {
	for _, tc := range []struct{ permission, sandbox, approval string }{
		{"read-only", "readOnly", "on-request"},
		{"workspace-write", "workspaceWrite", "on-request"},
		{"danger-full-access", "dangerFullAccess", "never"},
	} {
		params := object{}
		codexTurnPolicy(params, tc.permission)
		if params["sandboxPolicy"].(object)["type"] != tc.sandbox || params["approvalPolicy"] != tc.approval || params["approvalsReviewer"] != "user" {
			t.Fatal(tc, params)
		}
	}
}
