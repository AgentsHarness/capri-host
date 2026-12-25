package rpc

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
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
	driver = &Driver{Kind: "codex", Bin: bin, Env: driver.Env}
	host = runtime.New(cfg, driver)
	check("auto", nil)
	if _, err := host.RuntimeModes(ctx, target, &capri.ModePatch{Permission: "unrecognized"}); err == nil {
		t.Fatal("invalid grant")
	}
	check("auto", nil)
	check("read-only", &capri.ModePatch{Permission: "read-only"})
}

func TestCodexLiveReviewerRequiresConfirmation(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	driver := &Driver{Kind: "codex", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=codex"}}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	opened, _, err := driver.Open(ctx, protocol.OpenOptions{ID: "test", Cwd: t.TempDir()}, protocol.Sink{})
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	connection := opened.(*peer)
	for _, test := range []struct {
		turn string
		want error
	}{
		{"expired", protocol.ErrConflict},
		{"legacy", protocol.ErrUnsupported},
	} {
		connection.codexTurnStarted(test.turn)
		if _, err := connection.SetLivePermission(ctx, "auto"); !errors.Is(err, test.want) {
			t.Fatal(test.turn, err)
		}
		state, err := connection.Modes(ctx, capri.ModePatch{})
		if err != nil || state.Permission != "workspace-write" || connection.ModeOverrides().Permission != "workspace-write" {
			t.Fatal("unconfirmed permission became effective", state, err)
		}
		available := slices.ContainsFunc(state.Options, func(option capri.ModeOption) bool { return option.DuringTurn })
		if available != (test.turn == "expired") {
			t.Fatal("unexpected live availability", test.turn, state)
		}
	}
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

func TestDSHRestoredModeAndArchivePreset(t *testing.T) {
	home := t.TempDir()
	cwd := t.TempDir()
	driver := &Driver{Kind: "dsh", Bin: "fixture", Env: []string{"DSH_HOME=" + home}}

	// RestoredMode preserves Permission, Plan, and AgentPreset for DSH.
	plan := true
	saved := capri.ModePatch{Permission: "auto", Plan: &plan, AgentPreset: "mine"}
	if got := driver.RestoredMode(saved); got.Permission != "auto" || got.AgentPreset != "mine" || got.Plan == nil || !*got.Plan {
		t.Fatalf("RestoredMode = %+v", got)
	}

	// ModeOverrides surfaces DSH permission, plan, and agentPreset.
	p := &peer{driver: driver, permission: "ask", agentPreset: "cordis", dshPlan: &plan}
	ov := p.ModeOverrides()
	if ov.Permission != "ask" || ov.AgentPreset != "cordis" || ov.Plan == nil || !*ov.Plan {
		t.Fatalf("ModeOverrides = %+v", ov)
	}

	// Offline archive with explicit agentPreset restores it in both RestoreControls and LoadSession.
	sessDir := filepath.Join(home, "sessions", "project", "dsh-s1")
	header := fmt.Sprintf("{\"type\":\"session\",\"id\":\"dsh-s1\",\"cwd\":%q,\"agentPreset\":\"cordis\"}\n{\"type\":\"session/title\",\"data\":{\"title\":\"Cordis session\"}}\n", cwd)
	archiveFile(t, filepath.Join(sessDir, "session.jsonl"), []byte(header))
	src := driver.discovered("dsh-s1", cwd, "", "", 0, 0).HistorySource
	_, mode := driver.RestoreControls(t.Context(), src)
	if mode.AgentPreset != "cordis" {
		t.Fatalf("RestoreControls(explicit) AgentPreset = %q, want cordis", mode.AgentPreset)
	}

	// Legacy archive without agentPreset falls back to default preset ("standard").
	legacyDir := filepath.Join(home, "sessions", "project", "dsh-s2")
	legacyHeader := fmt.Sprintf("{\"type\":\"session\",\"id\":\"dsh-s2\",\"cwd\":%q}\n{\"type\":\"session/title\",\"data\":{\"title\":\"Legacy session\"}}\n", cwd)
	archiveFile(t, filepath.Join(legacyDir, "session.jsonl"), []byte(legacyHeader))
	legacySrc := driver.discovered("dsh-s2", cwd, "", "", 0, 0).HistorySource
	_, legacyMode := driver.RestoreControls(t.Context(), legacySrc)
	if legacyMode.AgentPreset != "standard" {
		t.Fatalf("RestoreControls(legacy) AgentPreset = %q, want standard", legacyMode.AgentPreset)
	}

	// LoadSession exposes modes.agentPreset even when Permission is empty.
	host := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: "dsh"}, driver)
	defer host.Shutdown()
	loaded, err := host.LoadSession(t.Context(), src.ID, cwd)
	if err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	modes, ok := loaded["modes"].(*capri.ModePatch)
	if !ok || modes == nil || modes.AgentPreset != "cordis" {
		t.Fatalf("LoadSession modes = %#v, want agentPreset=cordis", loaded["modes"])
	}
}
