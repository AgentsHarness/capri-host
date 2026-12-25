package rpc

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func writeJSONFixture(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

func makeFakeAGYBin(t *testing.T, body string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "agy")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"+body+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	return bin
}

func TestAGYPluginsListMergeAndPrecedence(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)

	outer := t.TempDir()
	repo := filepath.Join(outer, "repo")
	sub := filepath.Join(repo, "apps", "web")
	if err := os.MkdirAll(filepath.Join(repo, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(sub, 0700); err != nil {
		t.Fatal(err)
	}

	// Plugin above .git must not be discovered.
	writeJSONFixture(t, filepath.Join(outer, ".agents", "plugins", "outside-repo", "plugin.json"), `{"name":"outside-repo"}`)

	// Project plugins across dot-dirs and manifest paths.
	writeJSONFixture(t, filepath.Join(sub, ".agents", "plugins", "shared-plug", "plugin.json"),
		`{"name":"Shared-Plug","description":"project wins","version":"3.0.0"}`)
	writeJSONFixture(t, filepath.Join(repo, "_agent", "plugins", "dir-fallback", ".antigravity-plugin", "plugin.json"),
		`{"description":"uses dir name"}`)
	writeJSONFixture(t, filepath.Join(repo, ".agent", "plugins", "gemini-plug", ".gemini-plugin", "plugin.json"),
		`{"name":"gemini-plug","version":"0.2.0"}`)
	// Non-plugin directory without manifest should be ignored.
	if err := os.MkdirAll(filepath.Join(repo, ".agents", "plugins", "not-a-plugin"), 0700); err != nil {
		t.Fatal(err)
	}

	// Global plugins (beats CLI and builtin, loses to project).
	writeJSONFixture(t, filepath.Join(home, ".gemini", "config", "plugins", "shared-plug", "plugin.json"),
		`{"name":"shared-plug","description":"global copy","version":"2.0.0"}`)
	writeJSONFixture(t, filepath.Join(home, ".gemini", "config", "plugins", "global-wins", "plugin.json"),
		`{"name":"global-wins","description":"from global","version":"1.5.0"}`)

	// Built-in plugins (lowest precedence).
	writeJSONFixture(t, filepath.Join(home, ".gemini", "antigravity-cli", "builtin", "plugins", "cli-wins", "plugin.json"),
		`{"name":"cli-wins","description":"builtin copy"}`)
	writeJSONFixture(t, filepath.Join(home, ".gemini", "antigravity", "builtin", "plugins", "builtin-only", "plugin.json"),
		`{"name":"builtin-only","description":"ships disabled","disabled":true}`)

	// CLI returns array JSON including secret URL and raw local paths to verify sanitization.
	cliPayload := `[
		{"name":"shared-plug","source":"/Users/alice/.gemini/plugins/shared-plug","enabled":false,"description":"cli copy"},
		{"name":"global-wins","source":"marketplace","enabled":false,"description":"cli copy"},
		{"id":"cli-wins","marketplace":"team-hub","source":"/Users/alice/local/cli-wins","enabled":true,"description":"see https://u:pw@example.com/docs?token=topsecret","version":"1.1.0","status":"loaded from /Users/alice/local/cli-wins"},
		{"name":"cli-only","source":"https://user:secret@plugins.example.com/kit?api_key=abc","disabled":true,"status":"disabled"}
	]`
	bin := makeFakeAGYBin(t, `cat <<'EOF'
`+cliPayload+`
EOF`)

	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"HOME=" + home}}
	raw, err := driver.agyPluginsList(t.Context(), protocol.HistorySource{Cwd: sub}, nil)
	if err != nil {
		t.Fatal(err)
	}

	encoded, err := json.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	text := string(encoded)
	for _, forbidden := range []string{"/Users/alice", "topsecret", "user:secret", "api_key=abc", home, repo, "outside-repo", "not-a-plugin"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("plugins list leaked or included forbidden value %q: %s", forbidden, text)
		}
	}

	rows, ok := raw.([]object)
	if !ok {
		t.Fatalf("expected []object, got %T", raw)
	}
	byName := make(map[string]object, len(rows))
	var names []string
	for _, row := range rows {
		for _, key := range []string{"name", "source", "enabled", "description", "version", "status"} {
			if _, exists := row[key]; !exists {
				t.Fatalf("row missing key %q: %#v", key, row)
			}
		}
		name := row["name"].(string)
		names = append(names, name)
		byName[strings.ToLower(name)] = row
	}
	wantOrder := []string{"builtin-only", "cli-only", "cli-wins", "dir-fallback", "gemini-plug", "global-wins", "Shared-Plug"}
	if strings.Join(names, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("unexpected sorted names:\ngot:  %v\nwant: %v", names, wantOrder)
	}

	if got := byName["shared-plug"]; got["source"] != "project" || got["description"] != "project wins" || got["enabled"] != true || got["version"] != "3.0.0" {
		t.Fatalf("project did not win for shared-plug: %#v", got)
	}
	if got := byName["global-wins"]; got["source"] != "global" || got["description"] != "from global" || got["enabled"] != true {
		t.Fatalf("global did not win for global-wins: %#v", got)
	}
	if got := byName["cli-wins"]; got["source"] != "team-hub" || got["enabled"] != true || got["version"] != "1.1.0" {
		t.Fatalf("CLI did not win over builtin for cli-wins: %#v", got)
	}
	if got := byName["cli-only"]; got["source"] != "https://plugins.example.com/kit" || got["enabled"] != false {
		t.Fatalf("unexpected cli-only row: %#v", got)
	}
	if got := byName["builtin-only"]; got["source"] != "builtin" || got["enabled"] != false {
		t.Fatalf("unexpected builtin-only row: %#v", got)
	}
	if got := byName["dir-fallback"]; got["name"] != "dir-fallback" || got["source"] != "project" {
		t.Fatalf("unexpected dir-fallback row: %#v", got)
	}
}

func TestAGYPluginsConfigOverride(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)

	// Built-in plugin ships disabled: true, config.json turns it ON.
	writeJSONFixture(t, filepath.Join(home, ".gemini", "antigravity-cli", "builtin", "plugins", "ship-off-dir", "plugin.json"),
		`{"name":"Shipped Off","disabled":true}`)
	// Global plugin ships enabled, config.json turns it OFF.
	writeJSONFixture(t, filepath.Join(home, ".gemini", "config", "plugins", "ship-on-dir", "plugin.json"),
		`{"name":"Shipped On"}`)
	// Built-in plugin ships disabled: true with no config override -> stays off.
	writeJSONFixture(t, filepath.Join(home, ".gemini", "antigravity-cli", "builtin", "plugins", "stay-off-dir", "plugin.json"),
		`{"name":"Stay Off","disabled":true}`)

	writeJSONFixture(t, filepath.Join(home, ".gemini", "config", "config.json"), `{
		"plugins": {
			"ship-off-dir": {"enabled": true},
			"ship-on-dir": {"enabled": false}
		}
	}`)

	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	raw, err := driver.agyPluginsList(t.Context(), protocol.HistorySource{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows := raw.([]object)
	got := make(map[string]bool, len(rows))
	for _, row := range rows {
		got[row["name"].(string)] = row["enabled"].(bool)
	}
	if !got["Shipped Off"] {
		t.Fatalf("expected config.json enabled:true to override plugin.json disabled:true: %#v", got)
	}
	if got["Shipped On"] {
		t.Fatalf("expected config.json enabled:false to disable plugin: %#v", got)
	}
	if got["Stay Off"] {
		t.Fatalf("expected Stay Off to remain disabled: %#v", got)
	}
}

func TestAGYPluginsJSONEntriesAndInherits(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)

	repo := t.TempDir()
	if err := os.MkdirAll(filepath.Join(repo, ".git"), 0700); err != nil {
		t.Fatal(err)
	}

	// Directory entries under repo/shared-plugins.
	writeJSONFixture(t, filepath.Join(repo, "shared-plugins", "keep-a", "plugin.json"), `{"name":"keep-a"}`)
	writeJSONFixture(t, filepath.Join(repo, "shared-plugins", "drop-b", "plugin.json"), `{"name":"drop-b"}`)
	writeJSONFixture(t, filepath.Join(repo, "shared-plugins", "team", "sub-c", "plugin.json"), `{"name":"sub-c"}`)
	writeJSONFixture(t, filepath.Join(repo, "shared-plugins", "team", "skip-d", "plugin.json"), `{"name":"skip-d"}`)

	// Home-relative entry under ~/personal-plugins.
	writeJSONFixture(t, filepath.Join(home, "personal-plugins", "home-ok", "plugin.json"), `{"name":"home-ok"}`)
	writeJSONFixture(t, filepath.Join(home, "personal-plugins", "home-excluded", "plugin.json"), `{"name":"home-excluded"}`)

	// Inherited config files with cycle (baseA -> baseB -> baseA).
	baseDir := t.TempDir()
	baseA := filepath.Join(baseDir, "a.json")
	baseB := filepath.Join(baseDir, "b.json")
	writeJSONFixture(t, filepath.Join(baseDir, "inh-plugins", "inh-keep", "plugin.json"), `{"name":"inh-keep"}`)
	writeJSONFixture(t, filepath.Join(baseDir, "inh-plugins", "inh-drop", "plugin.json"), `{"name":"inh-drop"}`)
	writeJSONFixture(t, baseA, `{
		"inherits": [{"path": "b.json"}],
		"entries": [{"path": "inh-plugins"}]
	}`)
	writeJSONFixture(t, baseB, `{
		"inherits": [{"path": "a.json"}]
	}`)

	writeJSONFixture(t, filepath.Join(repo, ".agents", "plugins.json"), `{
		"inherits": [
			{
				"path": "`+filepath.ToSlash(baseA)+`",
				"include_only": ["inh-keep", "inh-drop"],
				"exclude": ["inh-drop"]
			}
		],
		"entries": [
			{
				"path": "shared-plugins",
				"include_only": ["keep-a", "team/sub-c", "team/skip-d", "/abs/ignored", "../escape"],
				"exclude": ["team/skip-d"]
			},
			{
				"path": "~/personal-plugins",
				"exclude": ["home-excluded"]
			}
		]
	}`)

	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	raw, err := driver.agyPluginsList(t.Context(), protocol.HistorySource{Cwd: repo}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows := raw.([]object)
	var names []string
	for _, row := range rows {
		names = append(names, row["name"].(string))
	}
	want := []string{"home-ok", "inh-keep", "keep-a", "sub-c"}
	if strings.Join(names, ",") != strings.Join(want, ",") {
		t.Fatalf("unexpected plugins from plugins.json:\ngot:  %v\nwant: %v", names, want)
	}
}

func TestAGYPluginsListCLIObjShapeAndFallback(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)
	writeJSONFixture(t, filepath.Join(home, ".gemini", "config", "plugins", "local-p", "plugin.json"), `{"name":"local-p"}`)

	// Object wrapper shape {"plugins": [...]}.
	binObj := makeFakeAGYBin(t, `printf '{"plugins":[{"name":"wrapped-p","enabled":true,"version":"2.1.0"}]}'`)
	driver := &Driver{Kind: "agy", Bin: binObj, Env: []string{"HOME=" + home}}
	raw, err := driver.agyPluginsList(t.Context(), protocol.HistorySource{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows := raw.([]object)
	if len(rows) != 2 || rows[0]["name"] != "local-p" || rows[1]["name"] != "wrapped-p" || rows[1]["version"] != "2.1.0" {
		t.Fatalf("unexpected object-shape rows: %#v", rows)
	}

	// CLI non-JSON output falls back gracefully to local discovery.
	binBad := makeFakeAGYBin(t, `echo "not valid json"`)
	driverBad := &Driver{Kind: "agy", Bin: binBad, Env: []string{"HOME=" + home}}
	raw, err = driverBad.agyPluginsList(t.Context(), protocol.HistorySource{}, nil)
	if err != nil {
		t.Fatalf("expected graceful fallback on non-JSON CLI output, got %v", err)
	}
	rows = raw.([]object)
	if len(rows) != 1 || rows[0]["name"] != "local-p" {
		t.Fatalf("expected local plugin on CLI fallback, got %#v", rows)
	}

	// CLI error exit falls back gracefully to local discovery.
	binErr := makeFakeAGYBin(t, `echo "boom" >&2; exit 1`)
	driverErr := &Driver{Kind: "agy", Bin: binErr, Env: []string{"HOME=" + home}}
	raw, err = driverErr.agyPluginsList(t.Context(), protocol.HistorySource{}, nil)
	if err != nil {
		t.Fatalf("expected graceful fallback on CLI error, got %v", err)
	}
	rows = raw.([]object)
	if len(rows) != 1 || rows[0]["name"] != "local-p" {
		t.Fatalf("expected local plugin on CLI error fallback, got %#v", rows)
	}
}

func TestAGYPluginsManage(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)
	trace := filepath.Join(t.TempDir(), "args.txt")
	bin := makeFakeAGYBin(t, `printf '%s\n' "$@" > "`+trace+`"`)

	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"HOME=" + home}}
	src := protocol.HistorySource{Cwd: t.TempDir()}

	res, err := driver.agyPluginsManage(t.Context(), src, json.RawMessage(`{"action":"toggle","name":"demo-plug","enabled":true}`))
	if err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(trace)
	if strings.TrimSpace(string(got)) != "plugin\nenable\ndemo-plug" {
		t.Fatalf("unexpected enable argv: %q", string(got))
	}
	if obj, ok := res.(object); !ok || obj["name"] != "demo-plug" || obj["enabled"] != true || obj["ok"] != true {
		t.Fatalf("unexpected enable response: %#v", res)
	}

	res, err = driver.agyPluginsManage(t.Context(), src, json.RawMessage(`{"action":"toggle","name":"demo@team-market","enabled":false}`))
	if err != nil {
		t.Fatal(err)
	}
	got, _ = os.ReadFile(trace)
	if strings.TrimSpace(string(got)) != "plugin\ndisable\ndemo@team-market" {
		t.Fatalf("unexpected disable argv: %q", string(got))
	}
	if obj, ok := res.(object); !ok || obj["name"] != "demo@team-market" || obj["enabled"] != false || obj["ok"] != true {
		t.Fatalf("unexpected disable response: %#v", res)
	}

	noBin := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	if _, err := noBin.agyPluginsManage(t.Context(), src, json.RawMessage(`{"action":"toggle","name":"demo","enabled":true}`)); !errors.Is(err, protocol.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported without Bin, got %v", err)
	}

	for _, bad := range []string{
		``,
		`not-json`,
		`{"action":"install","name":"demo","enabled":true}`,
		`{"action":"remove","name":"demo","enabled":true}`,
		`{"action":"toggle","name":"demo"}`,
		`{"action":"toggle","name":"demo","enabled":"true"}`,
		`{"action":"toggle","name":"","enabled":true}`,
		`{"action":"toggle","name":"-flag","enabled":true}`,
		`{"action":"toggle","name":"a/b","enabled":true}`,
		`{"action":"toggle","name":"a\\b","enabled":true}`,
		`{"action":"toggle","name":"has space","enabled":true}`,
		`{"action":"toggle","name":"ctrl\nchar","enabled":true}`,
		`{"action":"toggle","name":"@market","enabled":true}`,
		`{"action":"toggle","name":"plug@","enabled":true}`,
		`{"action":"toggle","name":"a@b@c","enabled":true}`,
		`{"action":"toggle","name":"plug@-flag","enabled":true}`,
	} {
		if _, err := driver.agyPluginsManage(t.Context(), src, json.RawMessage(bad)); !errors.Is(err, protocol.ErrInvalid) {
			t.Fatalf("expected ErrInvalid for %q, got %v", bad, err)
		}
	}
}
