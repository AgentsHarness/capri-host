package grok

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestGrokCodeAdmission(t *testing.T) {
	d := &Driver{}
	for _, tc := range []struct {
		run  protocol.ProviderHandler
		body string
	}{
		{d.changes(false), `{"action":"all","decision":"reject"}`},
		{d.changes(true), `{"action":"turn","decision":"reject"}`},
		{d.changes(true), `{"action":"hunk","hunkId":"1","decision":"merge"}`},
		{d.changes(true), `{"action":"file","path":"../escape","decision":"accept"}`},
		{d.changes(true), `{"action":"comment","path":"file","startLine":2,"endLine":1,"promptIndex":0,"comment":"note"}`},
		{d.code, `{"action":"gotoDefinition","path":"file","row":-1,"column":1}`},
		{d.code, `{"action":"fuzzy","query":"x","path":"/elsewhere"}`},
		{d.code, `{"action":"billing"}`},
		{d.terminal(false), `{"action":"open","rows":1,"cols":2}`},
		{d.terminal(false), `{"action":"stop","streamId":"1"}`},
		{d.cloud(false), `{"action":"delete","environmentId":"shared"}`},
		{d.cloud(true), `{"action":"update","environmentId":"shared","token":"hidden"}`},
		{d.feedbackDrafts(false), `{"action":"delete","draftId":"1"}`},
		{d.plugins(false), `{"action":"syncBundle"}`},
		{d.plugins(true), `{"action":"marketUpdate","source":"local","path":"../escape"}`},
	} {
		if _, err := tc.run(t.Context(), cliInput(t.TempDir(), tc.body)); !errors.Is(err, protocol.ErrInvalid) {
			t.Fatalf("%s: %v", tc.body, err)
		}
	}
}

func TestEnvironmentSummary(t *testing.T) {
	row := map[string]any{"environment": map[string]any{
		"environmentId": "env", "name": "title", "repository": "https://user:fixture@example.org/team/repo?token=fixture",
		"teamId": "fixture", "userId": "fixture", "setupScript": "fixture", "workspaceDirectory": map[string]any{"leak": "fixture"},
	}, "secrets": []any{"fixture"}, "environmentVariables": []any{"fixture"}}
	got := environmentSummary(row)
	if got["environmentId"] != "env" || got["repository"] != "https://example.org/team/repo" || strings.Contains(fmt.Sprint(got), "fixture") {
		t.Fatal(got)
	}
}

func TestUnloadedTerminalListAndAgentHunksDoNotSpawnGrok(t *testing.T) {
	dir := t.TempDir()
	cwd := "/ws"
	const id = "sess-unloaded"
	encodedCwd := strings.ReplaceAll(cwd, "/", "%2F")
	sessDir := filepath.Join(dir, "sessions", encodedCwd, id)
	writeNativeFixture(t, filepath.Join(sessDir, "updates.jsonl"), `{"timestamp":1000,"method":"session/update","params":{"sessionId":"sess-unloaded","_meta":{"agentTimestampMs":1000},"update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"hi"}}}}`+"\n")
	d := &Driver{Bridge: acp.NewBridge(acp.GrokConfig{
		Bin:             "/nonexistent/grok",
		GrokHome:        dir,
		LastSessionFile: filepath.Join(dir, "last.json"),
		ResidentCap:     -1,
	})}
	t.Cleanup(d.Shutdown)
	res, err := d.ResumeSession(t.Context(), id, cwd)
	if err != nil || res["deferred"] != true {
		t.Fatalf("ResumeSession = %v, %v", res, err)
	}
	actions := map[string]protocol.ProviderHandler{}
	for _, op := range d.ProviderExtensions() {
		actions[op.Path] = op.Run
	}
	call := func(path, body string) (map[string]any, error) {
		req := cliInput(cwd, body)
		req.SessionID = id
		return actions[path](t.Context(), req)
	}
	terms, err := call(capri.GrokTerminalPath, `{"action":"list"}`)
	if err != nil || len(terms["result"].([]map[string]any)) != 0 {
		t.Fatalf("terminal list = %#v, %v", terms, err)
	}
	if _, err := call(capri.GrokTerminalPath, `{"action":"list","streamId":"t1"}`); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatalf("terminal list with streamId err = %v, want ErrNotFound", err)
	}
	hunks, err := call(capri.GrokChangesPath, `{"action":"hunks","source":"agent"}`)
	if err != nil || len(hunks["result"].(map[string]any)["hunks"].([]any)) != 0 {
		t.Fatalf("agent hunks = %#v, %v", hunks, err)
	}
	if len(d.AgentProcesses()) != 0 {
		t.Fatalf("read-only unloaded queries spawned Grok: %v", d.AgentProcesses())
	}
}

func TestGrokNativeCode(t *testing.T) {
	dir := t.TempDir()
	exe := nativeGrokExecutable(t, dir, "http://127.0.0.1:1")
	cwd := filepath.Join(dir, "repo")
	const baseline = "def test_capri():\n    return 42\n\nprint(test_capri())\n"
	file := filepath.Join(cwd, "capri.py")
	writeNativeFixture(t, file, baseline)
	writeNativeFixture(t, filepath.Join(cwd, "other.txt"), "old\n")
	for _, args := range [][]string{{"init", "-q"}, {"add", "."}, {"-c", "user.name=offline", "-c", "user.email=test@example.org", "commit", "-qm", "base"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = cwd
		cmd.Env = []string{"HOME=" + dir, "PATH=/usr/bin:/bin", "GIT_CONFIG_NOSYSTEM=1"}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatal(err, string(out))
		}
	}
	writeNativeFixture(t, file, strings.Replace(baseline, "42", "52", 1))
	writeNativeFixture(t, filepath.Join(cwd, "other.txt"), "new\n")
	t.Setenv("GROK_HUNK_TRACKER", "")
	t.Setenv("ACP_INIT_CLIENT_IDENTIFIER", "")
	d := &Driver{Bridge: acp.NewBridge(acp.GrokConfig{Bin: exe, WebClient: true, GrokHome: filepath.Join(dir, ".grok"), LastSessionFile: filepath.Join(dir, "last.json"), SpawnEnv: []string{"TEST_DIR=" + dir}})}
	defer d.Shutdown()
	ctx, cancel := context.WithTimeout(t.Context(), 24*time.Second)
	defer cancel()
	actions := map[string]protocol.ProviderHandler{}
	for _, op := range d.ProviderExtensions() {
		actions[op.Path] = op.Run
	}
	req := protocol.ExtensionRequest{Capabilities: d.Info().Capabilities, Body: []byte(`{"hunk_tracker_mode":"all_dirty"}`)}
	if _, err := actions[capri.GrokSettingsPath](ctx, req); err != nil {
		t.Fatal(err)
	}
	sid, err := d.CreateSession(ctx, acp.SessionConfig{Cwd: cwd})
	if err != nil {
		t.Fatal(err)
	}
	call := func(path, body string) map[string]any {
		t.Helper()
		req := cliInput(cwd, body)
		req.SessionID = sid
		reply, err := actions[path](ctx, req)
		if err != nil {
			t.Fatalf("%s: %s: %v", path, body, err)
		}
		return reply["result"].(map[string]any)
	}
	got := call(capri.GrokCodePath, `{"action":"content","query":"test_capri","includeGlobs":["*.py"]}`)
	if got["totalMatches"] != float64(2) {
		t.Fatal(got)
	}
	got = call(capri.GrokCodePath, `{"action":"fuzzy","query":"capri"}`)
	if len(got["matches"].([]any)) != 1 || !strings.Contains(fmt.Sprint(got["matches"]), "capri.py") {
		t.Fatal(got)
	}
	for _, body := range []string{`{"action":"definitions","symbol":"test_capri"}`, `{"action":"references","symbol":"test_capri"}`, `{"action":"gotoDefinition","path":"capri.py","row":4,"column":8}`} {
		location := call(capri.GrokCodePath, body)
		if !strings.Contains(fmt.Sprint(location["locations"]), "capri.py") {
			t.Fatal(body, location)
		}
	}
	got = call(capri.GrokChangesPath, `{"action":"hunks","path":"capri.py","source":"external"}`)
	hunks := got["hunks"].([]any)
	if len(hunks) != 1 || !strings.Contains(fmt.Sprint(hunks[0]), "return 52") {
		t.Fatal(got)
	}
	id := hunks[0].(map[string]any)["id"]
	call(capri.GrokChangesManagePath, fmt.Sprintf(`{"action":"hunk","decision":"reject","hunkId":%q}`, id))
	call(capri.GrokChangesManagePath, `{"action":"file","decision":"accept","path":"other.txt"}`)
	for path, expected := range map[string]string{file: baseline, filepath.Join(cwd, "other.txt"): "new\n"} {
		if content, err := os.ReadFile(path); err != nil || string(content) != expected {
			t.Fatal(path, string(content), err)
		}
	}
	if result := call(capri.GrokChangesPath, `{"action":"hunks"}`); len(result["hunks"].([]any)) != 0 {
		t.Fatal(result)
	}
	if got := call(capri.GrokPluginsInspectPath, `{"action":"loaded"}`); got["plugins"] == nil {
		t.Fatal(got)
	}
	if got := call(capri.GrokPluginsManagePath, `{"action":"reload"}`); got["ok"] != true {
		t.Fatal(got)
	}
	if got := call(capri.GrokSystemInspectPath, `{"action":"registries"}`); got["sessions"] != float64(1) {
		t.Fatal(got)
	}
	if got := call(capri.GrokSystemManagePath, `{"action":"armCompact"}`); got["armed"] != true {
		t.Fatal(got)
	}
	// Seed a native draft, then edit and remove it through the live actor.
	var sessionDir string
	err = filepath.WalkDir(filepath.Join(dir, ".grok"), func(path string, entry os.DirEntry, err error) error {
		if err == nil && entry.IsDir() && entry.Name() == sid {
			sessionDir = path
		}
		return err
	})
	if err != nil || sessionDir == "" {
		t.Fatalf("missing session directory: %v", err)
	}
	writeNativeFixture(t, filepath.Join(sessionDir, "feedback_drafts.json"), `{"schema_version":1,"drafts":[{"id":"f1","title":"dummy","details":"details","type":"idea","created_at":1000,"revision":1}]}`)
	if got := call(capri.GrokDraftsPath, `{"action":"list"}`); len(got["drafts"].([]any)) != 1 {
		t.Fatal(got)
	}
	call(capri.GrokDraftsManagePath, `{"action":"update","draftId":"f1","title":"new","type":"bug","details":"new details"}`)
	if got := call(capri.GrokDraftsPath, `{"action":"get","draftId":"f1"}`)["draft"].(map[string]any); got["revision"] != float64(2) || got["details"] != "new details" {
		t.Fatal(got)
	}
	call(capri.GrokDraftsManagePath, `{"action":"delete","draftId":"f1"}`)
	for _, body := range []string{
		`{"action":"delete","draftId":"f1"}`,
		`{"action":"update","draftId":"f1","title":"new","type":"bug","details":"new details"}`,
	} {
		req := cliInput(cwd, body)
		req.SessionID = sid
		var missing *protocol.HTTPError
		if value, err := actions[capri.GrokDraftsManagePath](ctx, req); !errors.As(err, &missing) || missing.Code != 404 {
			t.Errorf("deleted feedback draft: %v, %v", value, err)
		}
	}
	if got := call(capri.GrokDraftsPath, `{"action":"list"}`); len(got["drafts"].([]any)) != 0 {
		t.Fatal(got)
	}
}
