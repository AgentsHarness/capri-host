package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/config"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// newLocalServer builds a Server whose bridge never talks to a real
// process — enough for the local-disk endpoints (/api/extensions,
// /api/extensions/grok/settings), which never touch the agent.
func newLocalServer(t *testing.T) *Server {
	t.Helper()
	b := acp.NewBridge(acp.GrokConfig{
		Bin:             "/nonexistent/grok",
		LastSessionFile: filepath.Join(t.TempDir(), "last-session.json"),
	})
	t.Cleanup(b.Shutdown)
	return New(config.Config{Port: 0}, b)
}

// getJSON issues a GET against the server's mux and returns the recorder.
func getJSON(t *testing.T, s *Server, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest("GET", "http://127.0.0.1:8765"+path, nil)
	rec := httptest.NewRecorder()
	s.http.Handler.ServeHTTP(rec, req)
	return rec
}

// withFakeGrokHome redirects $HOME to a temp dir containing a .grok
// skeleton and returns the .grok path. os.UserHomeDir() reads $HOME on
// unix, so the handlers pick it up at request time.
func withFakeGrokHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	grok := filepath.Join(home, ".grok")
	if err := os.MkdirAll(grok, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", home)
	return grok
}

// ── GET /api/extensions/grok/plugins ─────────────────────────────────────────────

// An empty (or absent) ~/.grok yields 200 with empty arrays — never an
// error and never null lists.
func TestExtensionsEmptyHome(t *testing.T) {
	t.Setenv("HOME", t.TempDir()) // no .grok at all
	s := newLocalServer(t)

	rec := getJSON(t, s, capri.GrokPluginsPath)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	for _, k := range []string{"hooks", "plugins", "skills"} {
		arr, ok := m[k].([]any)
		if !ok || len(arr) != 0 {
			t.Fatalf("%s = %v, want empty array", k, m[k])
		}
	}
}

// A populated ~/.grok: config.toml [hooks.*] sections, hook dirs,
// installed plugins, and skills (user + bundled) with SKILL.md
// frontmatter names.
func TestExtensionsPopulatedHome(t *testing.T) {
	grok := withFakeGrokHome(t)
	s := newLocalServer(t)

	// config.toml with [hooks.<name>] sections (one enabled, one default).
	os.WriteFile(filepath.Join(grok, "config.toml"), []byte(`
[hooks.post-prompt]
command = "echo hi"
enabled = true

[hooks.other]
command = "echo bye"
`), 0o644)
	// SKILL.md-style hook dirs.
	os.MkdirAll(filepath.Join(grok, "hooks", "user-hook"), 0o755)
	// Installed plugins (marketplace-cache must NOT appear).
	os.MkdirAll(filepath.Join(grok, "installed-plugins", "myplug"), 0o755)
	os.MkdirAll(filepath.Join(grok, "installed-plugins", "marketplace-cache"), 0o755)
	// User skill with a frontmatter name.
	os.MkdirAll(filepath.Join(grok, "skills", "coder"), 0o755)
	os.WriteFile(filepath.Join(grok, "skills", "coder", "SKILL.md"),
		[]byte("---\nname: Coder Skill\ndescription: x\n---\nbody"), 0o644)
	// Bundled skill without a frontmatter name → dir name fallback.
	os.MkdirAll(filepath.Join(grok, "bundled", "skills", "bundled-skill"), 0o755)
	os.WriteFile(filepath.Join(grok, "bundled", "skills", "bundled-skill", "SKILL.md"),
		[]byte("# no frontmatter\n"), 0o644)

	rec := getJSON(t, s, capri.GrokPluginsPath)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)

	// hooks: [hooks.*] config sections first (alphabetical), then
	// user-dir hook dirs.
	hooks, _ := m["hooks"].([]any)
	if len(hooks) != 3 {
		t.Fatalf("hooks = %v, want 3 entries", m["hooks"])
	}
	other := hooks[0].(map[string]any)
	if other["name"] != "other" || other["command"] != "echo bye" || other["enabled"] != true {
		t.Errorf("hooks[0] = %v, want enabled defaults to true", other)
	}
	post := hooks[1].(map[string]any)
	if post["name"] != "post-prompt" || post["command"] != "echo hi" || post["enabled"] != true {
		t.Errorf("hooks[1] = %v, want {name:post-prompt command:echo hi enabled:true}", post)
	}
	dirHook := hooks[2].(map[string]any)
	if dirHook["name"] != "user-hook" || dirHook["source"] != "user-dir" {
		t.Errorf("hooks[2] = %v, want {name:user-hook source:user-dir}", dirHook)
	}

	// plugins: installed only — marketplace-cache is excluded.
	plugins, _ := m["plugins"].([]any)
	if len(plugins) != 1 {
		t.Fatalf("plugins = %v, want 1 entry (marketplace-cache excluded)", m["plugins"])
	}
	plug := plugins[0].(map[string]any)
	if plug["name"] != "myplug" || plug["enabled"] != true || plug["source"] != "installed" {
		t.Errorf("plugins[0] = %v, want {name:myplug enabled:true source:installed}", plug)
	}

	// skills: frontmatter name for user scope, dir-name fallback for
	// bundled scope.
	skills, _ := m["skills"].([]any)
	if len(skills) != 2 {
		t.Fatalf("skills = %v, want 2 entries", m["skills"])
	}
	coder := skills[0].(map[string]any)
	if coder["name"] != "Coder Skill" || coder["scope"] != "user" {
		t.Errorf("skills[0] = %v, want {name:Coder Skill scope:user}", coder)
	}
	bs := skills[1].(map[string]any)
	if bs["name"] != "bundled-skill" || bs["scope"] != "bundled" {
		t.Errorf("skills[1] = %v, want {name:bundled-skill scope:bundled}", bs)
	}
}

// ── GET /api/extensions/grok/settings ───────────────────────────────────────────────

// Missing config.toml → 200 with {} (never an error, never written).
func TestSettingsMissingFile(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	s := newLocalServer(t)

	rec := getJSON(t, s, capri.GrokSettingsPath)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if m := decodeBody(t, rec); len(m) != 0 {
		t.Fatalf("resp = %s, want {}", rec.Body.String())
	}
}

// A config.toml returns every scalar table keyed by its TOML path; custom
// model definitions ([model] / [model.<id>]) are filtered out.
func TestSettingsEndpoint(t *testing.T) {
	grok := withFakeGrokHome(t)
	s := newLocalServer(t)

	os.WriteFile(filepath.Join(grok, "config.toml"), []byte(`
[ui]
yolo = true
compact_mode = false
permission_mode = "ask"
theme = "dark"          # inline comment stripped

[models]
default = "grok-4"
default_reasoning_effort = "high"

[session]
keepalive = 30

[cli]
color = "always"

[features]
telemetry = false

[toolset.ask_user_question]
timeout_secs = 90

[model.deepseek]
api_key = "sk-secret"

[model."anthropic/claude"]
api_key = "sk-other"

[subagents.toggle]
minimal = true
`), 0o644)

	rec := getJSON(t, s, capri.GrokSettingsPath)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)

	ui, _ := m["ui"].(map[string]any)
	if ui["yolo"] != true || ui["compact_mode"] != false ||
		ui["permission_mode"] != "ask" || ui["theme"] != "dark" {
		t.Errorf("ui = %v", m["ui"])
	}
	models, _ := m["models"].(map[string]any)
	if models["default"] != "grok-4" || models["default_reasoning_effort"] != "high" {
		t.Errorf("models = %v", m["models"])
	}
	sess, _ := m["session"].(map[string]any)
	if sess["keepalive"] != float64(30) {
		t.Errorf("session = %v, want keepalive 30 (number)", m["session"])
	}
	cli, _ := m["cli"].(map[string]any)
	if cli["color"] != "always" {
		t.Errorf("cli = %v", m["cli"])
	}
	// Previously whitelisted sections are no longer the only ones returned.
	features, _ := m["features"].(map[string]any)
	if features["telemetry"] != false {
		t.Errorf("features = %v", m["features"])
	}
	sub, _ := m["subagents.toggle"].(map[string]any)
	if sub["minimal"] != true {
		t.Errorf("subagents.toggle = %v", m["subagents.toggle"])
	}
	// Custom-model definitions never leak (they carry API keys).
	for _, name := range []string{"model", "model.deepseek", `model."anthropic/claude"`} {
		if _, has := m[name]; has {
			t.Errorf("resp has %s, want custom-model tables filtered", name)
		}
	}
}

// POST /api/extensions/grok/settings writes only the FE-consumed [ui] scalars and
// returns the same GET payload. Other keys / sections survive.
func TestSettingsUpdateEndpoint(t *testing.T) {
	grok := withFakeGrokHome(t)
	s := newLocalServer(t)
	path := filepath.Join(grok, "config.toml")
	os.WriteFile(path, []byte(`
[ui]
yolo = true
permission_mode = "ask"
theme = "dark"

[models]
default = "grok-4"
`), 0o644)

	rec := postJSON(t, s, capri.GrokSettingsPath, `{
		"collapsed_edit_blocks": true,
		"page_flip_on_send": false,
		"remember_tool_approvals": true,
		"permission_mode": "always-approve"
	}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if m["ok"] != true {
		t.Fatalf("ok = %v, body=%s", m["ok"], rec.Body.String())
	}
	ui, _ := m["ui"].(map[string]any)
	if ui["collapsed_edit_blocks"] != true ||
		ui["page_flip_on_send"] != false ||
		ui["remember_tool_approvals"] != true ||
		ui["permission_mode"] != "always-approve" ||
		ui["theme"] != "dark" ||
		ui["yolo"] != true {
		t.Errorf("ui = %v", ui)
	}
	models, _ := m["models"].(map[string]any)
	if models["default"] != "grok-4" {
		t.Errorf("models = %v, want default preserved", models)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, want := range []string{
		"collapsed_edit_blocks",
		"page_flip_on_send",
		"remember_tool_approvals",
		"always-approve",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("config.toml missing %q:\n%s", want, text)
		}
	}
}

func TestSettingsUpdateRejectsUnknownAndEmpty(t *testing.T) {
	withFakeGrokHome(t)
	s := newLocalServer(t)

	rec := postJSON(t, s, capri.GrokSettingsPath, `{}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("empty: status = %d, want 400", rec.Code)
	}

	// Unknown keys get an explicit 400 up front (the struct decode would
	// silently drop them and look like a successful no-op).
	rec = postJSON(t, s, capri.GrokSettingsPath, `{"theme":"dark","yolo":true}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown-only: status = %d, want 400", rec.Code)
	}
	if m := decodeBody(t, rec); !strings.Contains(fmt.Sprint(m["error"]), "不允许的设置项") {
		t.Fatalf("unknown-only: error = %v, want 不允许的设置项", m["error"])
	}

	rec = postJSON(t, s, capri.GrokSettingsPath, `{"permission_mode":"yolo"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad mode: status = %d, want 400, body=%s", rec.Code, rec.Body.String())
	}
	rec = postJSON(t, s, capri.GrokSettingsPath, `{"follow_up_behavior":"yolo"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad follow_up_behavior: status = %d, want 400, body=%s", rec.Code, rec.Body.String())
	}
	rec = postJSON(t, s, capri.GrokSettingsPath, `{"tool_call_density":"verbose"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad tool_call_density: status = %d, want 400, body=%s", rec.Code, rec.Body.String())
	}
}

// POST tool_call_density writes [ui].tool_call_density, echoes it in the
// response and in the next GET (the settings modal's selected level comes
// from GET /api/extensions/grok/settings). The retired keys stay untouched.
func TestSettingsUpdateToolCallDensity(t *testing.T) {
	grok := withFakeGrokHome(t)
	s := newLocalServer(t)
	path := filepath.Join(grok, "config.toml")
	os.WriteFile(path, []byte(`
[ui]
theme = "dark"
group_tool_verbs = false
`), 0o644)

	// A retired key alone is not writable anymore.
	rec := postJSON(t, s, capri.GrokSettingsPath, `{"group_tool_verbs":true}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("retired key: status = %d, want 400, body=%s", rec.Code, rec.Body.String())
	}

	rec = postJSON(t, s, capri.GrokSettingsPath, `{"tool_call_density":"compact-grouped"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if m["ok"] != true {
		t.Fatalf("ok = %v, body=%s", m["ok"], rec.Body.String())
	}
	ui, _ := m["ui"].(map[string]any)
	if ui["tool_call_density"] != "compact-grouped" ||
		ui["group_tool_verbs"] != false ||
		ui["theme"] != "dark" {
		t.Fatalf("ui = %v, want density set with other keys preserved", m["ui"])
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `tool_call_density = "compact-grouped"`) {
		t.Errorf("config.toml missing [ui].tool_call_density:\n%s", raw)
	}

	rec = getJSON(t, s, capri.GrokSettingsPath)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if ui, _ = decodeBody(t, rec)["ui"].(map[string]any); ui["tool_call_density"] != "compact-grouped" {
		t.Fatalf("GET ui = %v, want tool_call_density compact-grouped", ui)
	}
}

// POST follow_up_behavior writes [ui].follow_up_behavior into config.toml,
// the POST response echoes it back, and a subsequent GET returns it too
// (the capsule's selected state comes from GET /api/extensions/grok/settings).
func TestSettingsUpdateFollowUpBehavior(t *testing.T) {
	grok := withFakeGrokHome(t)
	s := newLocalServer(t)
	path := filepath.Join(grok, "config.toml")
	os.WriteFile(path, []byte(`
[ui]
yolo = true
theme = "dark"
`), 0o644)

	rec := postJSON(t, s, capri.GrokSettingsPath, `{"follow_up_behavior":"steer"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if m["ok"] != true {
		t.Fatalf("ok = %v, body=%s", m["ok"], rec.Body.String())
	}
	ui, _ := m["ui"].(map[string]any)
	if ui["follow_up_behavior"] != "steer" || ui["yolo"] != true || ui["theme"] != "dark" {
		t.Fatalf("ui = %v, want follow_up_behavior steer with other keys preserved", m["ui"])
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `follow_up_behavior = "steer"`) {
		t.Errorf("config.toml missing [ui].follow_up_behavior:\n%s", raw)
	}

	// GET回读：胶囊选中态的数据源。
	rec = getJSON(t, s, capri.GrokSettingsPath)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if ui, _ = decodeBody(t, rec)["ui"].(map[string]any); ui["follow_up_behavior"] != "steer" {
		t.Fatalf("GET ui = %v, want follow_up_behavior steer", ui)
	}
}

// GET /api/extensions/grok/settings exposes [toolset.ask_user_question] as the `toolset`
// section with only the two timeout scalars; other [toolset.*] tables are
// shown under their own TOML path.
func TestSettingsToolsetRead(t *testing.T) {
	grok := withFakeGrokHome(t)
	s := newLocalServer(t)
	os.WriteFile(filepath.Join(grok, "config.toml"), []byte(`
[ui]
theme = "dark"

[toolset.ask_user_question]
timeout_enabled = true
timeout_secs = 45
secret_key = "nope"

[toolset.bash]
find_bfs = true
`), 0o644)

	rec := getJSON(t, s, capri.GrokSettingsPath)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	ts, _ := m["toolset"].(map[string]any)
	aq, _ := ts["ask_user_question"].(map[string]any)
	if aq["timeout_enabled"] != true || aq["timeout_secs"] != float64(45) {
		t.Fatalf("toolset = %v, want only the two timeout scalars", m["toolset"])
	}
	if _, has := aq["secret_key"]; has {
		t.Fatalf("toolset = %v, secret_key must be filtered", m["toolset"])
	}
	if _, has := ts["bash"]; has {
		t.Fatalf("toolset = %v, [toolset.bash] must not be folded into toolset", m["toolset"])
	}
	bash, _ := m["toolset.bash"].(map[string]any)
	if bash["find_bfs"] != true {
		t.Fatalf("toolset.bash = %v, want the table under its own path", m["toolset.bash"])
	}
	ui, _ := m["ui"].(map[string]any)
	if ui["theme"] != "dark" {
		t.Fatalf("ui = %v, want preserved", m["ui"])
	}
}

// POST /api/extensions/grok/settings writes [toolset.ask_user_question] timeout keys; the
// POST response echoes the section and a subsequent GET reads it back.
// Ill-typed / out-of-range / unknown values get a 400 before any write.
func TestSettingsToolsetUpdate(t *testing.T) {
	grok := withFakeGrokHome(t)
	s := newLocalServer(t)
	path := filepath.Join(grok, "config.toml")
	os.WriteFile(path, []byte(`
[ui]
yolo = true
theme = "dark"

[toolset.bash]
find_bfs = true
`), 0o644)

	rec := postJSON(t, s, capri.GrokSettingsPath, `{
		"toolset": {
			"ask_user_question": {
				"timeout_enabled": true,
				"timeout_secs": 45
			}
		}
	}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if m["ok"] != true {
		t.Fatalf("ok = %v, body=%s", m["ok"], rec.Body.String())
	}
	aq, _ := m["toolset"].(map[string]any)["ask_user_question"].(map[string]any)
	if aq["timeout_enabled"] != true || aq["timeout_secs"] != float64(45) {
		t.Fatalf("response toolset = %v", m["toolset"])
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"timeout_enabled", "timeout_secs = 45", "find_bfs"} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("config.toml missing %q:\n%s", want, raw)
		}
	}

	rec = getJSON(t, s, capri.GrokSettingsPath)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET status = %d", rec.Code)
	}
	aq, _ = decodeBody(t, rec)["toolset"].(map[string]any)["ask_user_question"].(map[string]any)
	if aq["timeout_enabled"] != true || aq["timeout_secs"] != float64(45) {
		t.Fatalf("GET toolset = %v", aq)
	}

	// Bad secs: negative / zero / over the 86400 ceiling / non-numeric.
	for _, body := range []string{
		`{"toolset":{"ask_user_question":{"timeout_secs":-5}}}`,
		`{"toolset":{"ask_user_question":{"timeout_secs":0}}}`,
		`{"toolset":{"ask_user_question":{"timeout_secs":86401}}}`,
		`{"toolset":{"ask_user_question":{"timeout_secs":"30"}}}`,
		`{"toolset":{"ask_user_question":{"timeout_secs":3.5}}}`,
		`{"toolset":{"ask_user_question":{"timeout_enabled":"yes"}}}`,
	} {
		rec = postJSON(t, s, capri.GrokSettingsPath, body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400", body, rec.Code)
		}
		if m := decodeBody(t, rec); !strings.Contains(fmt.Sprint(m["error"]), "必须") {
			t.Fatalf("%s: error = %v, want a Chinese rejection", body, m["error"])
		}
	}
	// Unknown nested keys / sub-tables are rejected up front.
	for _, body := range []string{
		`{"toolset":{"ask_user_question":{"timeout":30}}}`,
		`{"toolset":{"bash":{"find_bfs":false}}}`,
		`{"toolset":42}`,
		`{"toolset":{"ask_user_question":[]}}`,
	} {
		rec = postJSON(t, s, capri.GrokSettingsPath, body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400", body, rec.Code)
		}
	}
	// Nothing was written by the failed attempts.
	raw, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "timeout = 30") {
		t.Fatalf("config.toml must not contain rejected keys:\n%s", raw)
	}
}

// ── unit: hand-rolled parsers ───────────────────────────────────────

func TestParseConfigTOML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	os.WriteFile(path, []byte(`
bad = "no section, dropped"
# comment
[ui]
yolo = true
permission_mode = 'single-quoted'
ratio = 0.5

[hooks.post-prompt]
command = "echo \"hi\""
enabled = false

[models]
default = "grok-4"
list = [1, 2]            # arrays dropped
`), 0o644)

	got := parseConfigTOML(path)
	ui := got["ui"]
	if ui["yolo"] != true || ui["permission_mode"] != "single-quoted" || ui["ratio"] != 0.5 {
		t.Errorf("ui = %v", ui)
	}
	hooks := got["hooks.post-prompt"]
	if hooks["command"] != `echo "hi"` || hooks["enabled"] != false {
		t.Errorf("hooks.post-prompt = %v", hooks)
	}
	if _, has := got[""]["bad"]; has {
		t.Error("key before any section header must be dropped")
	}
	if _, has := got["models"]["list"]; has {
		t.Error("array values must be dropped")
	}
	if len(got) != 3 { // ui, hooks.post-prompt, models
		t.Errorf("sections = %v, want ui/hooks.post-prompt/models", got)
	}
}

func TestParseConfigTOMLMissingFile(t *testing.T) {
	if got := parseConfigTOML(filepath.Join(t.TempDir(), "nope.toml")); len(got) != 0 {
		t.Errorf("got %v, want empty map", got)
	}
}

func TestFrontmatterName(t *testing.T) {
	dir := t.TempDir()

	os.WriteFile(filepath.Join(dir, "a.md"), []byte("---\nname: My Skill\ndescription: x\n---\nbody"), 0o644)
	if name, ok := frontmatterName(filepath.Join(dir, "a.md")); !ok || name != "My Skill" {
		t.Errorf("a.md: got %q ok=%v, want My Skill", name, ok)
	}

	os.WriteFile(filepath.Join(dir, "b.md"), []byte("---\nname: \"Quoted\"\n---\n"), 0o644)
	if name, ok := frontmatterName(filepath.Join(dir, "b.md")); !ok || name != "Quoted" {
		t.Errorf("b.md: got %q ok=%v, want Quoted", name, ok)
	}

	// No frontmatter → not ok.
	os.WriteFile(filepath.Join(dir, "c.md"), []byte("plain body"), 0o644)
	if _, ok := frontmatterName(filepath.Join(dir, "c.md")); ok {
		t.Error("c.md: no frontmatter, want ok=false")
	}

	// Frontmatter without a name field → not ok.
	os.WriteFile(filepath.Join(dir, "d.md"), []byte("---\ndescription: x\n---\n"), 0o644)
	if _, ok := frontmatterName(filepath.Join(dir, "d.md")); ok {
		t.Error("d.md: no name field, want ok=false")
	}

	// Missing file → not ok.
	if _, ok := frontmatterName(filepath.Join(dir, "missing.md")); ok {
		t.Error("missing.md: want ok=false")
	}
}
