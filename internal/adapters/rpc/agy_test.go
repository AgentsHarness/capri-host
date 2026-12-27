package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/response"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func agyOptions(level, mode any) []any {
	return []any{
		object{"id": "model", "currentValue": "alpha", "options": []any{object{"value": "alpha", "name": "Alpha"}}},
		object{"id": "thought_level", "currentValue": level, "options": []any{object{"value": "high"}, object{"value": "low"}}},
		object{"id": "mode", "currentValue": mode, "options": []any{object{"value": "default"}, object{"value": "plan"}}},
	}
}

func TestAGYControlsAndIsolatedReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=agy", "CAPRI_TEST_AGY_CWD=" + dir}}
	sink := protocol.Sink{Emit: func(e protocol.Event) { t.Errorf("replay reached live session: %+v", e) }}
	live, opened, err := driver.Open(ctx, protocol.OpenOptions{ID: "live", Cwd: dir}, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	other, _, err := driver.Open(ctx, protocol.OpenOptions{ID: "other", Cwd: t.TempDir()}, sink)
	if err != nil {
		t.Fatal(err)
	}
	other.Close()
	models := live.(protocol.Models)
	if err := models.SetModel(ctx, "alpha", "low"); err != nil {
		t.Fatal(err)
	}
	catalog, err := models.Models(ctx)
	if err != nil || catalog.ReasoningEffort != "low" || catalog.SupportsImages == nil || !*catalog.SupportsImages || len(catalog.AvailableModels) != 1 || catalog.AvailableModels[0].SupportsImages == nil || !*catalog.AvailableModels[0].SupportsImages {
		t.Fatal(catalog, err)
	}
	state, err := live.(protocol.ModeController).Modes(ctx, capri.ModePatch{Permission: "plan"})
	if err != nil || state.Permission != "plan" || state.Plan != nil {
		t.Fatal(state, err)
	}
	sessions, err := driver.listAGY(ctx)
	if err != nil || len(sessions) != 1 || sessions[0].NativeID != opened.NativeID || sessions[0].Updated == 0 {
		t.Fatal(sessions, err)
	}
	rows, err := driver.Replay(ctx, sessions[0].HistorySource)
	if err != nil || len(rows) != 6 {
		t.Fatal(rows, err)
	}
	var first string
	for i, row := range rows {
		params := stdio.Map(row["params"])
		update := stdio.Map(params["update"])
		want := []string{"user_message_chunk", "agent_message_chunk", "turn_completed"}[i%3]
		prompt := stdio.Text(stdio.Map(params["_meta"])["promptId"])
		if i == 0 {
			first = prompt
		}
		if want != "turn_completed" && row["timestamp"] != 0 {
			t.Fatal("missing clock must not invent a replay time", row)
		}
		if params["sessionId"] != sessions[0].ID || update["sessionUpdate"] != want || prompt == "" || (prompt == first) != (i < 3) {
			t.Fatal(i, params)
		}
	}
}

func TestAGYNativeFork(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cwd := t.TempDir()
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=agy", "CAPRI_TEST_AGY_CWD=" + cwd, "CAPRI_TEST_AGY_FORK=1"}}
	openedPeer, opened, err := driver.Open(ctx, protocol.OpenOptions{ID: "live", Cwd: cwd}, protocol.Sink{})
	if err != nil {
		t.Fatal(err)
	}
	defer openedPeer.Close()

	source := protocol.HistorySource{ID: "live", NativeID: opened.NativeID, Cwd: cwd}
	listed, err := driver.Branch(ctx, source, capri.BranchActionList, "")
	if err != nil || len(listed.Data.Messages) != 2 || listed.Data.Messages[0].Text != "user" || listed.Data.Messages[1].Text != "user" {
		t.Fatal(listed, err)
	}
	forked, err := driver.Branch(ctx, source, capri.BranchActionFork, listed.Data.Messages[0].EntryID)
	if err != nil || forked.Session == nil || forked.Session.NativeID != "forked-native-id" {
		t.Fatal(forked, err)
	}
}

func TestAGYNativeForkLatestFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cwd := t.TempDir()
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=agy", "CAPRI_TEST_AGY_CWD=" + cwd, "CAPRI_TEST_AGY_FORK_LATEST=1"}}
	openedPeer, opened, err := driver.Open(ctx, protocol.OpenOptions{ID: "live", Cwd: cwd}, protocol.Sink{})
	if err != nil {
		t.Fatal(err)
	}
	defer openedPeer.Close()
	source := protocol.HistorySource{ID: "live", NativeID: opened.NativeID, Cwd: cwd}
	listed, err := driver.Branch(ctx, source, capri.BranchActionList, "")
	if err != nil || len(listed.Data.Messages) != 1 {
		t.Fatal(listed, err)
	}
	stale := branchEntryID(source.NativeID, "latest:1:user\x00agent")
	if _, err := driver.Branch(ctx, source, capri.BranchActionFork, stale); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatal("stale branch target", err)
	}
	forked, err := driver.Branch(ctx, source, capri.BranchActionFork, listed.Data.Messages[0].EntryID)
	if err != nil || forked.Session == nil || forked.Session.NativeID != "forked-native-id" {
		t.Fatal(forked, err)
	}
}

func TestAGYHistorySearch(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)
	root := filepath.Join(home, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	cwd := t.TempDir()
	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	raw, _ := json.Marshal([]string{uri.String()})
	run := fixtureDB(t, filepath.Join(root, "conversation_summaries.db"))
	run(`CREATE TABLE conversation_summaries(conversation_id,workspace_uris,title,preview,last_modified_time,step_count,parent_conversation_id,nesting_depth,app_data_dir)`)
	run(`INSERT INTO conversation_summaries VALUES
        ('found', ?1, 'OAuth timeout', 'needle in the first prompt', '2026-12-24 06:45:15.831209+00:00', 2, '', 0, 'antigravity-cli'),
        ('remote', '["file://remote/work"]', 'needle', '', '', 2, '', 0, 'antigravity-cli'),
        ('other', ?1, 'Different timeout', 'literal %_\', '2026-12-24 07:45:15.831209+00:00', 2, '', 0, 'antigravity-cli')`, string(raw))
	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	hits, err := driver.SearchHistory(t.Context(), "needle", 10, nil)
	if err != nil || len(hits) != 1 || hits[0].NativeID != "found" || hits[0].Snippet != "needle in the first prompt" {
		t.Fatal(hits, err)
	}
	for _, query := range []string{`%_\`, "TIMEOUT"} {
		hits, err := driver.SearchHistory(t.Context(), query, 1, nil)
		if err != nil || len(hits) != 1 || hits[0].NativeID != "other" {
			t.Fatal(query, hits, err)
		}
	}
	if !driver.Info().Capabilities[capri.NativeHistorySearch] {
		t.Fatal("agy history search capability is missing")
	}
}

func TestAGYAdditionalDirectories(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cwd, extra := t.TempDir(), t.TempDir()
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=agy", "CAPRI_TEST_AGY_CWD=" + cwd, "CAPRI_TEST_AGY_EXTRA=" + extra}}
	cfg := runtime.Config{Dir: t.TempDir(), Preferred: "agy"}
	host := runtime.New(cfg, driver)
	defer func() { host.Shutdown() }()
	request := capri.SessionConfig{Cwd: cwd, AdditionalDirectories: []string{"../relative"}}
	if _, err := host.CreateSession(ctx, request); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatalf("invalid directory: %v", err)
	}
	request.AdditionalDirectories = []string{cwd, extra, extra}
	id, err := host.CreateSession(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	host.Shutdown()
	env := append(driver.Env, "CAPRI_TEST_RPC_RESUME=1")
	host = runtime.New(cfg, &Driver{Kind: "agy", Bin: bin, Env: env})
	cloned, err := host.Branch(ctx, capri.BranchRequest{Target: capri.Target{SessionID: id, Cwd: cwd}, RuntimeID: "agy", Action: capri.BranchActionClone})
	if err != nil || cloned.SessionID != driver.ArchiveID("forked-native-id") {
		t.Fatal(cloned, err)
	}
	host.Shutdown()
	host = runtime.New(cfg, &Driver{Kind: "agy", Bin: bin, Env: append(env, "CAPRI_TEST_AGY_CHILD=1")})
	page, err := host.SessionUpdates(ctx, cloned.SessionID, cwd)
	if err != nil || page.TotalCount != 6 {
		t.Fatal(page, err)
	}
}

func TestAGYIndexFiltersSessionsAndDecodesWorkspace(t *testing.T) {
	dir := t.TempDir()
	cwd := filepath.Join(dir, "a b")
	path := filepath.Join(dir, "conversation_summaries.db")
	run := fixtureDB(t, path)
	run(`CREATE TABLE conversation_summaries(conversation_id,workspace_uris,title,preview,last_modified_time,step_count,parent_conversation_id,nesting_depth,app_data_dir)`)
	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	raw, _ := json.Marshal([]string{uri.String()})
	run(`INSERT INTO conversation_summaries VALUES
        ('root', ?1, '', 'first message', '2026-12-24 06:45:15.831209+00:00', 2, '', 0, 'antigravity-cli'),
        ('empty', ?1, '', 'ignored', '', 0, '', 0, 'antigravity-cli'),
        ('child', ?1, '', 'ignored', '', 2, 'root', 1, 'antigravity-cli'),
        ('other', ?1, '', 'ignored', '', 2, '', 0, 'other')`, string(raw))
	driver := &Driver{Kind: "agy"}
	sessions, err := driver.agyIndex(t.Context(), path)
	if err != nil || len(sessions) != 1 || sessions[0].Cwd != cwd || sessions[0].Title != "first message" || sessions[0].Updated != 1798094715831 {
		t.Fatal(sessions, err)
	}
}

func TestParseAGYModels(t *testing.T) {
	raw := strings.Join([]string{
		"Fetching available models...",
		"",
		"gemini-4-neon-high\tGemini Neon (High)",
		"gemini-4-neon-xhigh\tGemini Neon (XHigh)",
		"gemini-4-neon-medium\tGemini Neon (Medium)",
		"gemini-4-neon-low\tGemini Neon (Low)",
		"gemini-4-neon-low\tGemini Neon (Low)",
		"gemini-4-carbon-high\tGemini Carbon (High)",
		"gemini-4-carbon-low\tGemini Carbon (Low)",
		"gemini-pro-orchestrator-neon\tOrchestrator (Neon)",
		"gemini-pro-orchestrator\tOrchestrator (Carbon)",
		"qwen-max\tQwen Max",
		"claude-opus-5-5-xhigh\tClaude Opus 5.5 (Extra)",
	}, "\n")
	catalog, err := parseAGYModels(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(catalog.AvailableModels) != 6 {
		t.Fatalf("got %d models: %+v", len(catalog.AvailableModels), catalog.AvailableModels)
	}
	neon := catalog.AvailableModels[0]
	if neon.ModelID != "gemini-4-neon" || neon.Name != "Gemini Neon" || neon.SupportsReasoning == nil || !*neon.SupportsReasoning ||
		!reflect.DeepEqual(neon.ReasoningEfforts, []string{"low", "medium", "high", "xhigh"}) {
		t.Fatalf("unexpected neon row: %+v", neon)
	}
	orch := catalog.AvailableModels[2]
	if orch.ModelID != "gemini-pro-orchestrator-neon" || orch.Name != "Orchestrator (Neon)" || orch.SupportsReasoning == nil || *orch.SupportsReasoning {
		t.Fatalf("unexpected orchestrator row: %+v", orch)
	}
	qwen := catalog.AvailableModels[4]
	if qwen.ModelID != "qwen-max" || qwen.Name != "Qwen Max" || qwen.SupportsReasoning == nil || *qwen.SupportsReasoning {
		t.Fatalf("unexpected qwen row: %+v", qwen)
	}
	opus := catalog.AvailableModels[5]
	if opus.ModelID != "claude-opus-5-5" || len(opus.EffortOptions) != 1 || opus.EffortOptions[0].Value != "xhigh" || opus.EffortOptions[0].Label != "Extra" {
		t.Fatalf("unexpected opus row: %+v", opus)
	}
	if _, err := parseAGYModels("no tabs here\n"); err == nil {
		t.Fatal("expected error for empty model list")
	}
}

func TestAGYModelDiscoveryCachesAndUpgrades(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cwd := t.TempDir()
	trace := filepath.Join(t.TempDir(), "trace")
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{
		"CAPRI_TEST_RPC_CHILD=agy",
		"CAPRI_TEST_AGY_CWD=" + cwd,
		"CAPRI_TEST_PREVIEW_TRACE=" + trace,
	}}
	host := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: "agy"}, driver)
	defer host.Shutdown()

	var wg sync.WaitGroup
	results := make([]capri.ModelCatalog, 2)
	errs := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = host.RuntimeModels(ctx, "agy", "")
		}()
	}
	wg.Wait()
	for i := range 2 {
		if errs[i] != nil {
			t.Fatalf("call %d failed: %v", i, errs[i])
		}
		if len(results[i].AvailableModels) != 2 || results[i].AvailableModels[0].ModelID != "alpha" || !reflect.DeepEqual(results[i].AvailableModels[0].ReasoningEfforts, []string{"low", "high"}) {
			t.Fatalf("call %d unexpected catalog: %+v", i, results[i])
		}
		if results[i].SupportsImages != nil {
			t.Fatalf("call %d should not invent image capability from CLI output: %+v", i, results[i])
		}
	}
	raw, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	if lines := strings.Fields(string(raw)); len(lines) != 1 || lines[0] != "models" {
		t.Fatalf("expected single coalesced models invocation, got %q", string(raw))
	}

	// Subsequent draft preview must hit the snapshot cache without spawning agy models again.
	cached, err := host.RuntimeModels(ctx, "agy", "")
	if err != nil || len(cached.AvailableModels) != 2 {
		t.Fatalf("cached preview failed: %+v %v", cached, err)
	}
	raw, _ = os.ReadFile(trace)
	if lines := strings.Fields(string(raw)); len(lines) != 1 {
		t.Fatalf("expected cached preview to skip CLI spawn, got %q", string(raw))
	}

	// Creating a real session upgrades the snapshot with negotiated image capability.
	if _, err := host.CreateSession(ctx, capri.SessionConfig{RuntimeID: "agy", Cwd: cwd}); err != nil {
		t.Fatal(err)
	}
	upgraded, err := host.RuntimeModels(ctx, "agy", "")
	if err != nil || upgraded.SupportsImages == nil || !*upgraded.SupportsImages {
		t.Fatalf("expected live session to upgrade cached snapshot with supportsImages=true, got %+v %v", upgraded, err)
	}
}

func agyFullAvailableModels() object {
	return object{
		"currentModelId": "alpha-high",
		"availableModels": []any{
			object{"modelId": "alpha-low", "name": "Alpha (Low)"},
			object{"modelId": "alpha-high", "name": "Alpha (High)"},
			object{"modelId": "beta-low", "name": "Beta (Low)"},
			object{"modelId": "beta-medium", "name": "Beta (Medium)"},
			object{"modelId": "beta-xhigh", "name": "Beta (XHigh)"},
			object{"modelId": "gemini-pro-orchestrator-neon", "name": "Orchestrator (Neon)"},
		},
	}
}

func agyFullOptions(model, level, mode string) []any {
	opts := []any{
		object{"id": "model", "currentValue": model, "options": []any{
			object{"value": "alpha", "name": "Alpha"},
			object{"value": "beta", "name": "Beta"},
			object{"value": "gemini-pro-orchestrator-neon", "name": "Orchestrator (Neon)"},
		}},
	}
	switch model {
	case "alpha":
		opts = append(opts, object{"id": "thought_level", "currentValue": level, "options": []any{
			object{"value": "low", "name": "Low"},
			object{"value": "high", "name": "High"},
		}})
	case "beta":
		opts = append(opts, object{"id": "thought_level", "currentValue": level, "options": []any{
			object{"value": "low", "name": "Low"},
			object{"value": "medium", "name": "Medium"},
			object{"value": "xhigh", "name": "Extra"},
		}})
	}
	opts = append(opts, object{"id": "mode", "currentValue": mode, "options": []any{
		object{"value": "default", "name": "Default"},
		object{"value": "accept-edits", "name": "Accept edits"},
		object{"value": "auto", "name": "Auto"},
		object{"value": "plan", "name": "Plan"},
	}})
	return opts
}

func TestAGYCreateWithNonDefaultModelEffortAndFullAccess(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cwd := t.TempDir()
	baseEnv := []string{"CAPRI_TEST_RPC_CHILD=agy", "CAPRI_TEST_AGY_CWD=" + cwd, "CAPRI_TEST_AGY_FULL=1"}
	driver := &Driver{Kind: "agy", Bin: bin, Env: baseEnv}
	cfg := runtime.Config{Dir: t.TempDir(), Preferred: "agy"}
	host := runtime.New(cfg, driver)
	defer func() { host.Shutdown() }()

	// Draft PreviewModes exposes auto and unrestricted Full Access.
	previewModes, err := host.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: "agy"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var values []string
	var unrestricted bool
	for _, opt := range previewModes.Options {
		values = append(values, opt.Value)
		if opt.Value == agyFullAccessMode && opt.Unrestricted {
			unrestricted = true
		}
	}
	if !reflect.DeepEqual(values, []string{"default", "accept-edits", "auto", "plan", agyFullAccessMode}) || !unrestricted {
		t.Fatalf("unexpected draft preview modes: %+v", previewModes)
	}

	// Creating a session with a non-default model (beta) + effort (xhigh) + Full Access must succeed.
	id, modelRes, err := host.CreateWithModel(ctx, capri.SessionConfig{
		RuntimeID:     "agy",
		Cwd:           cwd,
		RuntimeModel:  "beta",
		RuntimeEffort: "xhigh",
		RuntimeMode:   &capri.ModePatch{Permission: agyFullAccessMode},
	})
	if err != nil {
		t.Fatalf("CreateWithModel failed: %v", err)
	}
	if modelRes.Warning != "" || modelRes.Models == nil || modelRes.Models.CurrentModelID != "beta" || modelRes.Models.ReasoningEffort != "xhigh" {
		t.Fatalf("unexpected CreateWithModel result: %+v", modelRes)
	}
	// Inactive models must still report their supported efforts (and non-reasoning models false).
	byID := map[string]capri.CatalogModel{}
	for _, m := range modelRes.Models.AvailableModels {
		byID[m.ModelID] = m
	}
	if !reflect.DeepEqual(byID["alpha"].ReasoningEfforts, []string{"low", "high"}) ||
		!reflect.DeepEqual(byID["beta"].ReasoningEfforts, []string{"low", "medium", "xhigh"}) ||
		byID["gemini-pro-orchestrator-neon"].SupportsReasoning == nil || *byID["gemini-pro-orchestrator-neon"].SupportsReasoning {
		t.Fatalf("unexpected model efforts in live catalog: %+v", byID)
	}

	// Draft preview after capturePreview must keep efforts for all models and all 5 modes.
	draftModels, err := host.RuntimeModels(ctx, "agy", "")
	if err != nil {
		t.Fatal(err)
	}
	draftByID := map[string]capri.CatalogModel{}
	for _, m := range draftModels.AvailableModels {
		draftByID[m.ModelID] = m
	}
	if !reflect.DeepEqual(draftByID["alpha"].ReasoningEfforts, []string{"low", "high"}) ||
		!reflect.DeepEqual(draftByID["beta"].ReasoningEfforts, []string{"low", "medium", "xhigh"}) {
		t.Fatalf("capturePreview lost inactive model efforts: %+v", draftByID)
	}

	// Verify live mode is Full Access, and switching to auto / plan / orchestrator works.
	target := capri.RuntimeModesRequest{RuntimeID: "agy", SessionID: id}
	gotModes, err := host.RuntimeModes(ctx, target, nil)
	if err != nil || gotModes.Permission != agyFullAccessMode {
		t.Fatalf("expected Full Access mode, got %+v %v", gotModes, err)
	}
	if _, err := host.RuntimeModes(ctx, target, &capri.ModePatch{Plan: new(true)}); !errors.Is(err, protocol.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for separate plan bool, got %v", err)
	}
	if _, err := host.RuntimeModes(ctx, target, &capri.ModePatch{Permission: "bogus"}); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for unknown mode, got %v", err)
	}
	if _, err := host.SelectModel(ctx, capri.SetModelRequest{SessionID: id, ModelID: "gemini-pro-orchestrator-neon"}); err != nil {
		t.Fatalf("switch to non-reasoning model failed: %v", err)
	}
	if _, err := host.SelectModel(ctx, capri.SetModelRequest{SessionID: id, ModelID: "alpha", ReasoningEffort: "low"}); err != nil {
		t.Fatalf("switch back from non-reasoning model with effort failed: %v", err)
	}

	// Mode and model/effort survive host restart + resume.
	host.Shutdown()
	driver = &Driver{Kind: "agy", Bin: bin, Env: append(baseEnv, "CAPRI_TEST_RPC_RESUME=1")}
	host = runtime.New(cfg, driver)
	if idleModes, err := host.RuntimeModes(ctx, target, nil); err != nil || idleModes.Permission != agyFullAccessMode {
		t.Fatalf("evicted mode not restored: %+v %v", idleModes, err)
	}
	resumedModes, err := host.RuntimeModes(ctx, target, &capri.ModePatch{Permission: "auto"})
	if err != nil || resumedModes.Permission != "auto" {
		t.Fatalf("switching resumed session to auto failed: %+v %v", resumedModes, err)
	}
}

func TestAGYQuestionFormRequiresAnswerEvenWithFullAccess(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=agy", "CAPRI_TEST_AGY_FORM=1"}}
	content := object{"color": "red", "targets": []any{"a", "b"}}
	sink := protocol.Sink{Ask: func(req protocol.Interaction, reply func(protocol.Answer) error) {
		if !response.Valid(req) || req.Kind != protocol.MCPElicit || req.Elicitation["message"] != "Choose" {
			t.Errorf("unexpected question: %+v", req)
		}
		answer, err := response.Decode(req, capri.ClientResponse{Result: object{"outcome": "accept", "content": content}})
		if err != nil {
			t.Error(err)
		}
		if err := reply(answer); err != nil {
			t.Error(err)
		}
	}}
	opened, _, err := driver.Open(ctx, protocol.OpenOptions{ID: "live", Cwd: t.TempDir(), Permission: agyFullAccessMode}, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	p := opened.(*peer)
	schema := object{"type": "object", "required": []string{"color", "targets"}, "properties": object{
		"color":   object{"type": "string", "enum": []string{"red", "blue"}},
		"targets": object{"type": "array", "items": object{"enum": []string{"a", "b"}}},
	}}
	params := object{"sessionId": p.id, "message": "Choose", "requestedSchema": schema}
	frame := object{"jsonrpc": "2.0", "id": "ask", "method": "elicitation/create", "params": params}
	want := object{"jsonrpc": "2.0", "id": "ask", "result": object{"action": "accept", "content": content}}
	if _, err := call(p.client, ctx, "fixture/ask", object{"requests": []object{{"frame": frame, "want": want}}}); err != nil {
		t.Fatal(err)
	}
}

func TestAGYFullAccessAutoApprovesPermissions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cwd := t.TempDir()
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=agy", "CAPRI_TEST_AGY_CWD=" + cwd, "CAPRI_TEST_AGY_FULL=1"}}
	asked := 0
	sink := protocol.Sink{
		Ask: func(req protocol.Interaction, reply func(protocol.Answer) error) {
			asked++
			_ = reply(protocol.Answer{OptionID: "deny"})
		},
	}
	opened, _, err := driver.Open(ctx, protocol.OpenOptions{ID: "live", Cwd: cwd, Permission: agyFullAccessMode}, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	p := opened.(*peer)
	// Full Access must prefer allow_once over allow_always and never prompt the user.
	permReq := object{
		"jsonrpc": "2.0", "id": "p-1", "method": "session/request_permission",
		"params": object{
			"sessionId": p.id,
			"toolCall":  object{"toolCallId": "tc-1", "title": "run echo"},
			"options": []any{
				object{"optionId": "always", "name": "Always", "kind": "allow_always"},
				object{"optionId": "allow", "name": "Allow", "kind": "allow_once"},
				object{"optionId": "deny", "name": "Deny", "kind": "reject_once"},
			},
		},
	}
	wantAllow := object{"jsonrpc": "2.0", "id": "p-1", "result": object{"outcome": object{"outcome": "selected", "optionId": "allow"}}}
	if _, err := call(p.client, ctx, "fixture/ask", object{"requests": []any{object{"frame": permReq, "want": wantAllow}}}); err != nil {
		t.Fatalf("Full Access did not auto-approve with allow_once: %v", err)
	}
	if asked != 0 {
		t.Fatalf("Full Access unexpectedly prompted user %d times", asked)
	}

	// Switching back to default must prompt the user again.
	if state, err := p.Modes(ctx, capri.ModePatch{Permission: "default"}); err != nil || state.Permission != "default" {
		t.Fatalf("failed to switch back to default: %+v %v", state, err)
	}
	wantDeny := object{"jsonrpc": "2.0", "id": "p-1", "result": object{"outcome": object{"outcome": "selected", "optionId": "deny"}}}
	if _, err := call(p.client, ctx, "fixture/ask", object{"requests": []any{object{"frame": permReq, "want": wantDeny}}}); err != nil {
		t.Fatalf("Default mode did not forward permission prompt: %v", err)
	}
	if asked != 1 {
		t.Fatalf("Default mode asked = %d, want 1", asked)
	}
}
