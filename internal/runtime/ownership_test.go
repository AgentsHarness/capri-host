package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Independently owned rosters have no dependency on ACP, the Host index,
// provider-specific endpoints or each other's choice of default session.
type ownedStore struct {
	kind, id, cwd              string
	peer                       ownedPeer
	loads, reads, opens, stops int
	cursor                     string
}

func newOwnedStore(kind, cwd string) *ownedStore {
	return &ownedStore{kind: kind, id: kind + ":one", cwd: cwd, peer: ownedPeer{done: make(chan struct{}), model: "before"}}
}

func (s *ownedStore) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{ID: s.kind, Available: true, Capabilities: map[string]bool{
		capri.Commands: true, capri.Compact: true, capri.ModelSwitch: true, capri.ModelCatalogCap: true,
		capri.SessionUsage: true, capri.QueueEdit: true, capri.GrokSettings: true,
	}}
}
func (s *ownedStore) HasSession(id string) bool    { return id == s.id }
func (s *ownedStore) OwnsSessionID(id string) bool { return strings.HasPrefix(id, s.kind+":") }
func (s *ownedStore) SessionStateOf(id string) *capri.SessionState {
	if !s.HasSession(id) {
		return nil
	}
	return &capri.SessionState{SessionID: id, Cwd: s.cwd}
}
func (s *ownedStore) Snapshot() capri.Status {
	return capri.Status{HostSnapshot: capri.HostSnapshot{
		Ready: true, ReadySnapshot: capri.ReadySnapshot{SessionID: s.id}, Roster: []capri.SessionSnapshot{s.SessionStateOf(s.id).Snapshot()},
	}}
}
func (s *ownedStore) ListSessions(_ context.Context, options ...capri.ListSessionsOpts) ([]any, string, map[string]any, error) {
	s.cursor = options[0].Cursor
	if s.cursor == "" {
		return []any{map[string]any{"sessionId": s.id}}, s.kind + "-next", nil, nil
	}
	return []any{map[string]any{"sessionId": s.kind + ":old"}}, "", nil, nil
}
func (s *ownedStore) Open(_ context.Context, opts protocol.OpenOptions, _ protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	s.opens++
	if opts.NativeID != "" && (opts.NativeID != s.id || opts.ID != s.id) {
		return nil, protocol.OpenResult{}, missing
	}
	return &s.peer, protocol.OpenResult{NativeID: s.id}, nil
}
func (s *ownedStore) LoadSession(_ context.Context, id, _ string, _ ...map[string]any) (map[string]any, error) {
	s.id = id
	s.loads++
	return map[string]any{"load": true}, nil
}
func (s *ownedStore) ResumeSession(ctx context.Context, id, cwd string, meta ...map[string]any) (map[string]any, error) {
	result, err := s.LoadSession(ctx, id, cwd, meta...)
	result["resume"] = true
	return result, err
}
func (s *ownedStore) SessionUpdates(_ context.Context, id, _ string, _ ...capri.SessionUpdatesOpts) (capri.UpdatesPage, error) {
	s.reads++
	return capri.UpdatesPage{Updates: []any{s.kind, id}}, nil
}
func (s *ownedStore) RenameSession(_ context.Context, id, title string) (map[string]any, error) {
	return map[string]any{"sessionId": id, "title": title}, nil
}
func (s *ownedStore) SessionDelete(ctx context.Context, id string) (map[string]any, error) {
	return s.CloseSession(ctx, id)
}
func (s *ownedStore) CloseSession(_ context.Context, id string) (map[string]any, error) {
	return map[string]any{"sessionId": id}, nil
}
func (s *ownedStore) Shutdown() { s.stops++ }

type ownedPeer struct {
	done      chan struct{}
	model     string
	prompt    protocol.Prompt
	cancelled map[string]any
}

func (p *ownedPeer) Done() <-chan struct{} { return p.done }
func (p *ownedPeer) Close()                { close(p.done) }
func (p *ownedPeer) Start(_ context.Context, prompt protocol.Prompt) error {
	p.prompt = prompt
	return nil
}
func (p *ownedPeer) Cancel(context.Context) error { return unsupported }
func (p *ownedPeer) CancelWithMeta(_ context.Context, meta map[string]any) error {
	p.cancelled = meta
	return nil
}
func (p *ownedPeer) Models(context.Context) (capri.ModelCatalog, error) {
	return capri.ModelCatalog{CurrentModelID: p.model, AvailableModels: []capri.CatalogModel{{ModelID: "after"}}}, nil
}
func (p *ownedPeer) SetModel(_ context.Context, model, _ string) error {
	p.model = model
	return nil
}
func (p *ownedPeer) Commands(context.Context) ([]protocol.Command, error) {
	return []protocol.Command{{Name: p.model}}, nil
}
func (p *ownedPeer) Compact(_ context.Context, instructions string) (map[string]any, error) {
	return map[string]any{"text": instructions}, nil
}

func TestIndependentStoresUseResolvedCoreAndCapabilities(t *testing.T) {
	dir := t.TempDir()
	one, two := newOwnedStore("one", dir), newOwnedStore("two", dir)
	m := New(Config{Dir: dir, Preferred: "one"}, one, two, &testDriver{kind: "indexed"})
	defer m.Shutdown()
	ctx := t.Context()
	if len(m.Snapshot().Roster) != 2 || m.Snapshot().SessionID != one.id {
		t.Fatal(m.Snapshot())
	}
	if _, _, err := m.PromptWithOpts(ctx, "", nil, capri.PromptOpts{}); !errors.Is(err, missing) {
		t.Fatal("accepted implicit target", err)
	}
	page, err := m.SessionUpdates(ctx, "two:old", dir)
	if err != nil || page.Updates[0] != "two" || two.opens != 0 || two.loads != 0 || one.reads != 0 {
		t.Fatal(page, err)
	}
	if _, _, err := m.PromptWithOpts(ctx, "two:old", nil, capri.PromptOpts{}); !errors.Is(err, missing) {
		t.Fatal("unloaded history accepted a turn", err)
	}
	loaded, err := m.ResumeSession(ctx, "two:old", dir)
	if err != nil || loaded["runtimeId"] != "two" || loaded["resume"] != true || two.opens != 0 {
		t.Fatal(loaded, err)
	}
	id := two.id
	info := m.runtimeInfo(two)
	if info.ID != "two" || info.Capabilities[capri.GrokSettings] || info.Capabilities[capri.QueueEdit] || info.Capabilities[capri.SessionUsage] || info.Capabilities[capri.SessionStats] {
		t.Fatal(info)
	}
	sendForTest(t, m, id, "turn")
	m.CancelWithMeta(id, map[string]any{"reason": "stop"})
	if two.peer.prompt.ID != "turn" || two.peer.cancelled["reason"] != "stop" || one.opens != 0 {
		t.Fatal("crossed session ownership")
	}
	if _, err := m.RuntimeModels(ctx, "one", id); !errors.Is(err, missing) {
		t.Fatal(err)
	}
	if _, err := m.SetModel(ctx, id, "after", "", 0); err != nil {
		t.Fatal(err)
	}
	commands, err := m.SessionCommands(ctx, id)
	if err != nil || len(commands) != 1 || commands[0].Name != "after" {
		t.Fatal(commands, err)
	}
	if out, err := m.CompactSession(ctx, id, "keep"); err != nil || out["text"] != "keep" {
		t.Fatal(out, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "sessions")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("Host duplicated a store record", err)
	}
	select {
	case <-two.peer.done:
		t.Fatal("borrowed peer was closed")
	default:
	}
	rows, cursor, _, err := m.ListSessions(ctx)
	if err != nil || len(rows) != 2 || rows[1].(map[string]any)["runtimeId"] != "two" || cursor == "" {
		t.Fatal(rows, cursor, err)
	}
	rows, cursor, _, err = m.ListSessions(ctx, capri.ListSessionsOpts{Cursor: cursor})
	if err != nil || len(rows) != 2 || cursor != "" || one.cursor != "one-next" || two.cursor != "two-next" {
		t.Fatal(rows, cursor, err)
	}
	m.Shutdown()
	if one.stops != 1 || two.stops != 1 {
		t.Fatal("shutdown did not reach all stores")
	}
}

func TestAmbiguousAndReservedIDsCannotReachAnotherStore(t *testing.T) {
	dir := t.TempDir()
	one, two := newOwnedStore("one", dir), newOwnedStore("two", dir)
	two.id = one.id
	m := newTestManager(dir, one, two, &testDriver{kind: "local_agent"})
	defer m.Shutdown()
	ctx := t.Context()
	checkConflict := func(id string) {
		t.Helper()
		if m.HasSession(id) || m.SessionStateOf(id) != nil {
			t.Fatal("ambiguous ID admitted", id)
		}
		if _, err := m.LoadSession(ctx, id, dir); !errors.Is(err, protocol.ErrConflict) {
			t.Fatal(err)
		}
		if _, err := m.SessionUpdates(ctx, id, dir); !errors.Is(err, protocol.ErrConflict) {
			t.Fatal(err)
		}
		if _, _, err := m.PromptWithOpts(ctx, id, nil, capri.PromptOpts{}); !errors.Is(err, protocol.ErrConflict) {
			t.Fatal(err)
		}
		m.CancelWithMeta(id, nil)
		if one.opens+two.opens+one.loads+two.loads+one.reads+two.reads != 0 {
			t.Fatal("ambiguous ID reached a store")
		}
	}
	checkConflict(one.id)
	local := createForTest(t, m, "local_agent", dir)
	two.id = local
	checkConflict(local)
	two.id = "two:one"
	if _, err := m.SessionDelete(ctx, local); err != nil {
		t.Fatal(err)
	}
	two.id = local
	if _, err := m.LoadSession(ctx, local, dir); !errors.Is(err, missing) || two.loads != 0 {
		t.Fatal("deleted ID fell through", err)
	}
}

type queueStore struct{ *ownedStore }

func (store queueStore) Info() capri.RuntimeInfo {
	info := store.ownedStore.Info()
	info.Capabilities[capri.Interject] = true
	info.Capabilities[capri.FollowUp] = true
	return info
}

func (store queueStore) Interject(_ context.Context, req capri.QueueRequest, text string) (any, error) {
	return req.SessionID + ":" + text, nil
}

func TestQueueAdmissionAndInterjectionUseSessionOwner(t *testing.T) {
	dir := t.TempDir()
	one, two := newOwnedStore("one", dir), queueStore{newOwnedStore("two", dir)}
	manager := newTestManager(dir, one, two)
	defer manager.Shutdown()
	ctx := t.Context()
	req := capri.PromptRequest{SessionID: one.id, Blocks: []capri.ContentBlock{{"type": "text", "text": "queued"}}, PromptOpts: capri.PromptOpts{MessageID: "followup"}}
	if err := manager.AdmitQueuedPrompt(ctx, req); !errors.Is(err, unsupported) || one.opens != 0 {
		t.Fatal("unsupported queue opened a peer", err)
	}
	req.SessionID = two.id
	if err := manager.AdmitQueuedPrompt(ctx, req); err != nil || two.peer.prompt.ID != "followup" || one.opens != 0 {
		t.Fatal("queue admission reached a different owner", err)
	}
	input := capri.QueueRequest{Target: capri.Target{SessionID: two.id, Cwd: dir}, RuntimeID: one.kind}
	if _, err := manager.Interject(ctx, input, "text"); !errors.Is(err, missing) {
		t.Fatal("wrong driver admitted", err)
	}
	input.RuntimeID = two.kind
	if result, err := manager.Interject(ctx, input, "text"); err != nil || result != two.id+":text" {
		t.Fatal(result, err)
	}
	input.RuntimeID, input.SessionID = one.kind, one.id
	if _, err := manager.Interject(ctx, input, "text"); !errors.Is(err, unsupported) {
		t.Fatal("unsupported interjection admitted", err)
	}
}

type opaqueStore struct{ *ownedStore }

func (opaqueStore) OpaqueSessionIDs() {}

func TestOpaqueStoreRequiresExplicitSessionAndOwnsNativeHistory(t *testing.T) {
	dir := t.TempDir()
	store := opaqueStore{newOwnedStore("opaque", dir)}
	m := newTestManager(dir, store)
	defer m.Shutdown()
	ctx := t.Context()
	if _, _, err := m.PromptWithOpts(ctx, "", nil, capri.PromptOpts{}); !errors.Is(err, missing) {
		t.Fatal(err)
	}
	m.CancelWithMeta("", nil)
	if _, err := m.ResumeSession(ctx, "", dir); !errors.Is(err, missing) || store.opens != 0 || store.loads != 0 {
		t.Fatal("missing target reached active session", err)
	}
	const nativeID = "0d4e35e1-1e96-4ef9-98a3-132879d31973"
	if m.HasSession(nativeID) || !m.ownsSession(store.kind, nativeID) || m.ownsSession("other", nativeID) {
		t.Fatal("wrong native owner")
	}
	if _, err := m.ResumeSession(ctx, nativeID, dir); err != nil || !m.HasSession(nativeID) || store.loads != 1 {
		t.Fatal("unloaded native session could not resume", err)
	}
}

func TestCapabilitiesRequireDeclarations(t *testing.T) {
	dir := t.TempDir()
	d := &capabilityDriver{caps: map[string]bool{capri.ModelSwitch: true}}
	m := newTestManager(dir, d)
	defer m.Shutdown()
	id := createForTest(t, m, "custom", dir)
	info := m.Snapshot().Runtimes[0]
	for _, key := range []string{capri.ClientResponseCap, capri.ModelCatalogCap, capri.ModelSwitch, capri.SessionInfo, capri.SessionStats} {
		if info.Capabilities[key] {
			t.Fatalf("granted undeclared capability %s", key)
		}
	}
	if _, err := m.SessionStats(t.Context(), dir, id); !errors.Is(err, unsupported) || m.SessionInfo(id) != nil {
		t.Fatal("admitted undeclared controls", err)
	}
}
