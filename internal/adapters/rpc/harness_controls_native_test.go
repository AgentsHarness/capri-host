package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/rpc"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestNativeHarnessSessionInUse(t *testing.T) {
	writer, dir := nativeRPCDriver(t, "dsh")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	options := protocol.OpenOptions{ID: "first", Cwd: dir}
	owner, session, err := writer.Open(ctx, options, protocol.Sink{})
	if err != nil {
		t.Fatal(err)
	}
	reader := &rpc.Driver{Kind: "dsh", Bin: writer.Bin, Env: writer.Env}
	options.NativeID = session.NativeID
	unexpected, _, err := reader.Open(ctx, options, protocol.Sink{})
	owner.Close()
	if unexpected != nil {
		unexpected.Close()
		t.Fatal("second writer opened an occupied session")
	}
	if !errors.Is(err, protocol.ErrSessionInUse) {
		t.Fatalf("expected an occupied session, got %v", err)
	}
	resumed, _, err := reader.Open(ctx, options, protocol.Sink{})
	if err != nil {
		t.Fatal("resume after release", err)
	}
	resumed.Close()
}

func TestNativeHarnessDraftPresets(t *testing.T) {
	driver, dir := nativeRPCDriver(t, "dsh")
	standard := newExtensionFixture(t, driver, dir)
	host, ctx := standard.host, standard.ctx
	modes := func(id string) capri.RuntimeModes {
		t.Helper()
		state, err := host.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: "dsh", SessionID: id}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return state
	}
	preview := modes("")
	if preview.AgentPreset != "standard" || modes(standard.target.SessionID).AgentPreset != preview.AgentPreset {
		t.Fatal("unexpected default preset", preview)
	}
	create := func(preset string) string {
		t.Helper()
		id, err := host.CreateSession(ctx, capri.SessionConfig{Cwd: dir, RuntimeID: "dsh", AgentPreset: preset})
		if err != nil {
			t.Fatal(preset, err)
		}
		return id
	}
	for _, preset := range []string{"standard", "chat", "ptc", "minimal", "cordis"} {
		index := slices.IndexFunc(preview.AgentPresets, func(row capri.AgentPresetOption) bool { return row.ID == preset })
		if index < 0 {
			t.Fatalf("missing %s in draft options: %+v", preset, preview.AgentPresets)
		}
		id := create(preset)
		state := modes(id)
		plan := preset != "chat" && preset != "minimal"
		if state.AgentPreset != preset || (state.Plan != nil) != plan || preview.AgentPresets[index].SupportsPlan != plan {
			t.Fatalf("%s: live and draft compositions disagree: %+v", preset, state)
		}
		if preset == "chat" {
			chat := *standard
			chat.target.SessionID = id
			const fileTool = `{"action":"read","name":"read"}`
			chat.reject("tools/read", fileTool)
			standard.call("tools/read", fileTool)
			if _, err := host.CloseSession(ctx, id); err != nil {
				t.Fatal(err)
			}
			if restored := modes(id); restored.AgentPreset != "chat" || restored.Plan != nil {
				t.Fatalf("lost preset before the first turn: %+v", restored)
			}
		}
	}
	if _, err := host.CreateSession(ctx, capri.SessionConfig{Cwd: dir, RuntimeID: "dsh", AgentPreset: "missing"}); err == nil {
		t.Fatal("unknown preset accepted")
	}
	if state := modes(create("")); state.AgentPreset != "standard" || state.Permission != preview.Permission {
		t.Fatal("a draft choice affected another session", state)
	}
}

func TestNativeHarnessAutoReview(t *testing.T) {
	driver, dir := nativeRPCDriver(t, "dsh")
	f := newExtensionFixture(t, driver, dir)
	target := capri.RuntimeModesRequest{RuntimeID: "dsh", SessionID: f.target.SessionID}
	auto := func(opt capri.ModeOption) bool { return opt.Value == "auto" && !opt.Unrestricted }
	modes, err := f.host.RuntimeModes(f.ctx, target, nil)
	if err != nil || modes.Permission == "auto" || !slices.ContainsFunc(modes.Options, auto) {
		t.Fatal(modes, err)
	}
	modes, err = f.host.RuntimeModes(f.ctx, target, &capri.ModePatch{Permission: "auto", Plan: new(true)})
	if err != nil || modes.Permission != "auto" {
		t.Fatal(modes, err)
	}
	const selected = `["fixture","beta"]`
	if _, err := f.host.SetModel(f.ctx, target.SessionID, selected, "high", 0); err != nil {
		t.Fatal(err)
	}
	other := f.second()
	modes, err = f.host.RuntimeModes(f.ctx, capri.RuntimeModesRequest{RuntimeID: "dsh", SessionID: other.target.SessionID}, nil)
	if err != nil || modes.Permission != "workspace-write" {
		t.Fatalf("review policy crossed sessions: %v, %v", modes, err)
	}
	if _, err := f.host.CloseSession(f.ctx, f.target.SessionID); err != nil {
		t.Fatal(err)
	}
	resumed, err := f.host.ResumeSession(f.ctx, f.target.SessionID, "")
	selection, _ := resumed["modes"].(*capri.ModePatch)
	models, _ := resumed["models"].(capri.ModelCatalog)
	if err != nil || selection == nil || selection.Permission != "auto" || selection.Plan == nil || !*selection.Plan {
		t.Fatal("cold session controls", resumed, err)
	}
	if models.CurrentModelID != selected || models.ReasoningEffort != "high" {
		t.Fatal("cold model selection", resumed)
	}
	modes, err = f.host.RuntimeModes(f.ctx, target, nil)
	if err != nil || modes.Permission != "auto" {
		t.Fatalf("auto review did not restore: %v, %v", modes, err)
	}
}

func TestNativeHarnessControls(t *testing.T) {
	driver, dir := nativeRPCDriver(t, "dsh")
	host := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: "dsh"}, driver)
	defer host.Shutdown()
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	create := func() capri.Target {
		t.Helper()
		id, err := host.CreateSession(ctx, capri.SessionConfig{Cwd: dir, RuntimeID: "dsh"})
		if err != nil {
			t.Fatal(err)
		}
		return capri.Target{SessionID: id, Cwd: dir}
	}
	first, second := create(), create()
	commands, err := host.SessionCommands(ctx, first.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"goal", "permission", "plan", "compact"} {
		if !slices.ContainsFunc(commands, func(c protocol.Command) bool { return c.Invocation == "/"+name && c.Source == "runtime" }) {
			t.Fatal(name, commands)
		}
	}
	if _, err := host.CompactSession(ctx, first.SessionID, ""); err != nil {
		t.Fatal(err)
	}
	actions := make(map[string]protocol.Extension)
	for _, act := range host.SessionExtensions() {
		actions[act.Name] = act
	}
	invoke := func(target capri.Target, change capri.DSHTeamChange) (capri.DSHTeamState, error) {
		t.Helper()
		action := actions["team"]
		if change.Action != "" {
			action = actions["team/update"]
		}
		body, err := json.Marshal(change)
		if err != nil {
			t.Fatal(err)
		}
		result, err := host.RunSessionExtension(ctx, target, "dsh", action, body)
		if err != nil {
			return capri.DSHTeamState{}, err
		}
		return result.(capri.DSHTeamState), nil
	}
	update := func(change capri.DSHTeamChange) capri.DSHTeamState {
		t.Helper()
		result, err := invoke(first, change)
		if err != nil {
			t.Fatal(change, err)
		}
		return result
	}
	if !update(capri.DSHTeamChange{Action: "enable"}).Enabled {
		t.Fatal("team disabled")
	}
	if state, err := invoke(second, capri.DSHTeamChange{}); err != nil || state.Enabled || len(state.Tasks) != 0 {
		t.Fatal("shared team", state, err)
	}
	one := update(capri.DSHTeamChange{Action: "create", Subject: "First", WriteScopes: &[]string{"src"}}).Tasks[0]
	two := update(capri.DSHTeamChange{Action: "create", Subject: "Second", BlockedBy: &[]string{one.ID}}).Tasks[1]
	if two.Ready || len(one.WriteScopes) != 1 {
		t.Fatal(one, two)
	}
	claim := capri.DSHTeamChange{Action: "claim", TaskID: two.ID, ExpectedRevision: two.Revision}
	if _, err := invoke(first, claim); err == nil {
		t.Fatal("blocked claim")
	}
	two = update(capri.DSHTeamChange{Action: "set_dependencies", TaskID: two.ID, ExpectedRevision: two.Revision, BlockedBy: &[]string{}}).Tasks[1]
	if !two.Ready || len(two.BlockedBy) != 0 {
		t.Fatal(two)
	}
	if _, err := invoke(first, claim); err == nil {
		t.Fatal("stale revision")
	}
	one = update(capri.DSHTeamChange{Action: "edit", TaskID: one.ID, ExpectedRevision: one.Revision, Subject: "Updated", WriteScopes: &[]string{}}).Tasks[0]
	if len(one.WriteScopes) != 0 || one.Subject != "Updated" {
		t.Fatal(one)
	}
	for _, action := range []string{"claim", "release", "claim", "complete", "reopen"} {
		one = update(capri.DSHTeamChange{Action: action, TaskID: one.ID, ExpectedRevision: one.Revision}).Tasks[0]
	}
	if _, err := host.CloseSession(ctx, first.SessionID); err != nil {
		t.Fatal(err)
	}
	if _, err := host.RunSessionExtension(ctx, first, "dsh", actions["skills/list"], nil); err != nil {
		t.Fatal("cold skills", err)
	}
	if state := update(capri.DSHTeamChange{}); !state.Enabled || len(state.Tasks) != 2 || state.Tasks[0].Status != "pending" {
		t.Fatal("cold team", state)
	}
	if state := update(capri.DSHTeamChange{Action: "disable"}); state.Enabled || len(state.Tasks) != 0 {
		t.Fatal(state)
	}
}
