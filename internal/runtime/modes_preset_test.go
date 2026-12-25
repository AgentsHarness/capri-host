package runtime

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type presetSwitchDriver struct {
	kind       string
	allowSw    bool
	mu         sync.Mutex
	seenCwd    string
	lastOpened protocol.OpenOptions
	peers      map[string]*presetSwitchPeer
}

type presetSwitchPeer struct {
	done   chan struct{}
	emit   func(protocol.Event)
	perm   string
	preset string
}

func (d *presetSwitchDriver) Info() capri.RuntimeInfo {
	caps := map[string]bool{
		capri.SessionModes: true,
		capri.Permissions:  true,
		capri.AgentPresets: true,
	}
	if d.allowSw {
		caps[capri.AgentPresetSwitch] = true
	}
	return capri.RuntimeInfo{ID: d.kind, Name: d.kind, Available: true, Capabilities: caps}
}

func (d *presetSwitchDriver) PreviewSources() []string {
	return []string{filepath.Join(d.seenCwd, "config.json")}
}

func (d *presetSwitchDriver) CompleteModePreview() bool { return true }

func (d *presetSwitchDriver) PreviewModes(ctx context.Context) (capri.RuntimeModes, error) {
	return d.PreviewModesForCwd(ctx, "")
}

func (d *presetSwitchDriver) PreviewModesForCwd(_ context.Context, cwd string) (capri.RuntimeModes, error) {
	d.mu.Lock()
	d.seenCwd = cwd
	d.mu.Unlock()
	presets := []capri.AgentPresetOption{
		{ID: "build", Name: "Build"},
		{ID: "plan", Name: "Plan"},
	}
	if cwd != "" {
		presets = append(presets, capri.AgentPresetOption{ID: "reviewer", Name: "Reviewer"})
	}
	return capri.RuntimeModes{
		Permission:   "default",
		Options:      []capri.ModeOption{{Value: "default", Name: "Default"}, {Value: "ask", Name: "Ask"}},
		AgentPreset:  "build",
		AgentPresets: presets,
	}, nil
}

func (d *presetSwitchDriver) RestoredMode(saved capri.ModePatch) capri.ModePatch {
	if saved.Permission == "" {
		saved.Permission = "default"
	}
	if saved.AgentPreset == "" {
		saved.AgentPreset = "build"
	}
	saved.Plan = nil
	return saved
}

func (d *presetSwitchDriver) Open(_ context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lastOpened = opts
	p := &presetSwitchPeer{
		done:   make(chan struct{}),
		emit:   sink.Emit,
		perm:   opts.Permission,
		preset: opts.AgentPreset,
	}
	if p.perm == "" {
		p.perm = "default"
	}
	if p.preset == "" {
		p.preset = "build"
	}
	if d.peers == nil {
		d.peers = make(map[string]*presetSwitchPeer)
	}
	d.peers[opts.ID] = p
	return p, protocol.OpenResult{NativeID: opts.ID}, nil
}

func (p *presetSwitchPeer) Done() <-chan struct{}                        { return p.done }
func (p *presetSwitchPeer) Close()                                       { close(p.done) }
func (p *presetSwitchPeer) Start(context.Context, protocol.Prompt) error { return nil }
func (p *presetSwitchPeer) Cancel(context.Context) error                 { return nil }

func (p *presetSwitchPeer) ModeOverrides() capri.ModePatch {
	return capri.ModePatch{Permission: p.perm, AgentPreset: p.preset}
}

func (p *presetSwitchPeer) Modes(_ context.Context, patch capri.ModePatch) (capri.RuntimeModes, error) {
	if patch.Permission != "" {
		p.perm = patch.Permission
	}
	if patch.AgentPreset != "" {
		p.preset = patch.AgentPreset
	}
	return capri.RuntimeModes{
		Permission: p.perm,
		Options: []capri.ModeOption{
			{Value: "default", Name: "Default", DuringTurn: true},
			{Value: "ask", Name: "Ask", DuringTurn: true},
		},
		AgentPreset:  p.preset,
		AgentPresets: []capri.AgentPresetOption{{ID: "build", Name: "Build"}, {ID: "plan", Name: "Plan"}, {ID: "reviewer", Name: "Reviewer"}},
	}, nil
}

func (p *presetSwitchPeer) SetLivePermission(ctx context.Context, permission string) (capri.RuntimeModes, error) {
	return p.Modes(ctx, capri.ModePatch{Permission: permission})
}

func TestAgentPresetSwitchEnforcementAndPersistence(t *testing.T) {
	dir := t.TempDir()
	cwd := t.TempDir()
	oc := &presetSwitchDriver{kind: "opencode", allowSw: true}
	dsh := &presetSwitchDriver{kind: "dsh", allowSw: false}
	m := newTestManager(dir, oc, dsh)
	defer m.Shutdown()

	ctx := t.Context()

	// Draft preview passes cwd and returns cwd-specific custom preset.
	draft, err := m.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: "opencode", Cwd: cwd}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(draft.AgentPresets) != 3 || draft.AgentPresets[2].ID != "reviewer" {
		t.Fatalf("expected cwd preset reviewer, got %+v", draft.AgentPresets)
	}

	// Create session using runtimeMode.agentPreset.
	sid, _, err := m.CreateWithModel(ctx, capri.SessionConfig{
		RuntimeID:   "opencode",
		Cwd:         cwd,
		RuntimeMode: &capri.ModePatch{AgentPreset: "reviewer"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if oc.lastOpened.AgentPreset != "reviewer" {
		t.Fatalf("expected open with reviewer, got %q", oc.lastOpened.AgentPreset)
	}
	state := m.SessionStateOf(sid)
	if state == nil || state.RuntimeMode == nil || state.RuntimeMode.AgentPreset != "reviewer" {
		t.Fatalf("expected persisted agentPreset reviewer, got %+v", state)
	}

	// Non-switchable runtime (DSH-like) rejects AgentPreset on create and live patch.
	if _, _, err := m.CreateWithModel(ctx, capri.SessionConfig{
		RuntimeID:   "dsh",
		Cwd:         cwd,
		RuntimeMode: &capri.ModePatch{AgentPreset: "plan"},
	}); !errors.Is(err, protocol.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for dsh create with runtimeMode.agentPreset, got %v", err)
	}
	dshID := createForTest(t, m, "dsh", cwd)
	if _, err := m.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: "dsh", SessionID: dshID}, &capri.ModePatch{AgentPreset: "plan"}); !errors.Is(err, protocol.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for dsh live agentPreset switch, got %v", err)
	}

	// Live switch on opencode persists and broadcasts modes_update.
	sub, unsub := m.bus.Subscribe()
	defer unsub()
	got, err := m.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: "opencode", SessionID: sid}, &capri.ModePatch{AgentPreset: "plan"})
	if err != nil || got.AgentPreset != "plan" {
		t.Fatalf("expected plan switch, got %+v %v", got, err)
	}
	if st := m.SessionStateOf(sid); st == nil || st.RuntimeMode == nil || st.RuntimeMode.AgentPreset != "plan" {
		t.Fatalf("expected persisted plan, got %+v", st)
	}
	sawBroadcast := false
	for len(sub) > 0 {
		ev := <-sub
		if ev["type"] == "modes_update" {
			sawBroadcast = true
		}
	}
	if !sawBroadcast {
		t.Fatal("expected modes_update broadcast")
	}

	// Busy turn blocks agentPreset switch while live permission switch succeeds.
	sendForTest(t, m, sid, "p1")
	if _, err := m.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: "opencode", SessionID: sid}, &capri.ModePatch{AgentPreset: "build"}); !errors.Is(err, protocol.ErrBusy) {
		t.Fatalf("expected ErrBusy for agentPreset switch during turn, got %v", err)
	}
	if gotPerm, err := m.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: "opencode", SessionID: sid}, &capri.ModePatch{Permission: "ask"}); err != nil || gotPerm.Permission != "ask" {
		t.Fatalf("expected live permission ask during turn, got %+v %v", gotPerm, err)
	}
}

type liveModePresetDriver struct{ presetSwitchDriver }

type liveModePresetPeer struct{ *presetSwitchPeer }

func (d *liveModePresetDriver) Open(ctx context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	p, res, err := d.presetSwitchDriver.Open(ctx, opts, sink)
	if err != nil {
		return nil, res, err
	}
	return &liveModePresetPeer{presetSwitchPeer: p.(*presetSwitchPeer)}, res, nil
}

func (p *liveModePresetPeer) SetLiveModes(ctx context.Context, patch capri.ModePatch) (capri.RuntimeModes, error) {
	if patch.Plan != nil {
		return capri.RuntimeModes{}, protocol.ErrBusy
	}
	state, err := p.Modes(ctx, patch)
	if err != nil {
		return state, err
	}
	for i := range state.AgentPresets {
		state.AgentPresets[i].DuringTurn = true
	}
	return state, nil
}

func TestLiveModeControllerAllowsMidTurnAgentPreset(t *testing.T) {
	dir := t.TempDir()
	cwd := t.TempDir()
	oc := &liveModePresetDriver{presetSwitchDriver: presetSwitchDriver{kind: "opencode", allowSw: true}}
	m := newTestManager(dir, oc)
	defer m.Shutdown()

	ctx := t.Context()
	sid := createForTest(t, m, "opencode", cwd)
	sendForTest(t, m, sid, "p1")

	sub, unsub := m.bus.Subscribe()
	defer unsub()

	got, err := m.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: "opencode", SessionID: sid}, &capri.ModePatch{AgentPreset: "plan"})
	if err != nil || got.AgentPreset != "plan" {
		t.Fatalf("expected live agentPreset switch to plan, got %+v %v", got, err)
	}
	if st := m.SessionStateOf(sid); st == nil || st.RuntimeMode == nil || st.RuntimeMode.AgentPreset != "plan" {
		t.Fatalf("expected persisted plan after mid-turn switch, got %+v", st)
	}
	sawBroadcast := false
	for len(sub) > 0 {
		ev := <-sub
		if ev["type"] == "modes_update" {
			sawBroadcast = true
		}
	}
	if !sawBroadcast {
		t.Fatal("expected modes_update broadcast for mid-turn agentPreset switch")
	}

	plan := true
	if _, err := m.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: "opencode", SessionID: sid}, &capri.ModePatch{Plan: &plan}); !errors.Is(err, protocol.ErrBusy) {
		t.Fatalf("expected ErrBusy for plan toggle during turn even with LiveModeController, got %v", err)
	}
}
