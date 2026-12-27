package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/adapters/grok"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/eventbus"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type readOnlyNative struct{ *grok.Driver }

func (d readOnlyNative) Info() capri.RuntimeInfo {
	info := d.Driver.Info()
	info.Capabilities = map[string]bool{
		capri.GrokPersonas: true, capri.HostGoal: true, capri.GrokMemory: true,
		capri.ModelCatalogCap: true, capri.ModelSwitch: true, capri.GrokSettings: false, capri.GrokSettingsManage: true,
	}
	return info
}

type foreignExtensions struct{ minimalDriver }

func (d foreignExtensions) Info() capri.RuntimeInfo {
	info := d.minimalDriver.Info()
	info.Capabilities[capri.HostGoal] = true
	info.Capabilities[capri.GrokSettings] = true
	return info
}

func TestExtensionTargetAndPrivateBypasses(t *testing.T) {
	t.Setenv(ACPHostFakeAgentEnv, "1")
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	bus := eventbus.NewEventBus()
	native := readOnlyNative{&grok.Driver{Bridge: acp.NewBridgeOn(acp.GrokConfig{Bin: os.Args[0], HostID: "h", GrokHome: dir, LastSessionFile: filepath.Join(dir, "last.json")}, bus)}}
	host := runtime.New(runtime.Config{HostID: "h", Dir: dir, Bus: bus}, native, foreignExtensions{})
	defer host.Shutdown()
	s := New(config.Config{}, host)
	id := createActiveSessionIn(t, s, dir, "grok")
	other := createActiveSessionIn(t, s, dir, "example")
	for _, info := range host.Snapshot().Runtimes {
		if info.CapabilityVersion != capri.CapabilityVersion || info.Capabilities[capri.GrokSettingsManage] || info.Capabilities[capri.GrokSettings] || info.Capabilities[capri.HostGoal] != (info.ID == "grok") {
			t.Fatal(info)
		}
	}
	for _, test := range []struct {
		path, body string
		code       int
	}{
		{capri.HostGoalStatusPath, `{"session_id":"` + id + `"}`, 400},
		{capri.HostGoalStatusPath, `{"sourceSessionId":"` + id + `"}`, 400},
		{capri.HostGoalStatusPath, `{"sessionId":"` + id + `","session_id":"` + other + `"}`, 400},
		{capri.HostGoalStatusPath, `{"sessionId":"` + other + `"}`, 422},
		{capri.HostGoalStatusPath, `{"sessionId":"` + id + `","cwd":"/wrong"}`, 404},
		{capri.HostGoalSetPath, `{"sessionId":"` + id + `","objective":"no"}`, 422},
		{capri.GrokMemoryListPath, `{"sessionId":"` + id + `"}`, 200},
		{capri.GrokMemoryTogglePath, `{"sessionId":"` + id + `","enabled":false}`, 422},
		{capri.GrokMemoryListPath, `{"sessionId":"` + other + `"}`, 422},
		{capri.GrokMemoryListPath, `{}`, 400},
		{capri.GrokSettingsPath, `{"permission_mode":"auto"}`, 422},
		{capri.GrokPersonasPath, `{"name":"test"}`, 422},
		{"/api/session", `{"cwd":"` + dir + `","runtimeId":"grok","meta":{"autoMode":true}}`, 422},
		{"/api/session", `{"cwd":"` + dir + `","runtimeId":"grok","mcpServers":[{}]}`, 422},
		{"/api/session-resume", `{"sessionId":"` + id + `","cwd":"` + dir + `","meta":{"yoloMode":true}}`, 422},
		{"/api/prompt", `{"sessionId":"` + other + `","blocks":[{"type":"image","data":"YWJj"}]}`, 422},
		{"/api/prompt", `{"sessionId":"` + other + `","blocks":[{"type":"text","text":"check","_meta":{"bash_command":"check"}}]}`, 422},
	} {
		if rec := postJSON(t, s, test.path, test.body); rec.Code != test.code {
			t.Errorf("%s %s: want %d, got %d %s", test.path, test.body, test.code, rec.Code, rec.Body)
		}
	}
	for query, code := range map[string]int{"session_id=" + other: 400, "sessionId=" + id + "&sourceSessionId=" + other: 400, "sessionId=" + id + "&sessionId=" + other: 400, "cwd=/wrong": 404, "sessionId=" + id: 200} {
		if rec := getJSON(t, s, capri.GrokPersonasPath+"?"+query); rec.Code != code {
			t.Errorf("%s: %d %s", query, rec.Code, rec.Body)
		}
	}
}

// The inventory can be reached through an individual read grant. Its
// response must still hide other sections, and settings cannot grant mode.
type limitedInventory struct{ *grok.Driver }

func (d limitedInventory) Info() capri.RuntimeInfo {
	info := d.Driver.Info()
	for _, key := range []string{capri.CatalogPlugins, capri.CatalogHooks, capri.Permissions, capri.ModelSwitch} {
		delete(info.Capabilities, key)
	}
	return info
}

func TestProviderInventoryAndWriteGuards(t *testing.T) {
	home := withFakeGrokHome(t)
	for _, section := range []string{"skills", "hooks", "installed-plugins"} {
		if err := os.MkdirAll(filepath.Join(home, section, "record"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	bus := eventbus.NewEventBus()
	driver := limitedInventory{&grok.Driver{Bridge: acp.NewBridgeOn(acp.GrokConfig{Bin: os.Args[0], GrokHome: home, LastSessionFile: filepath.Join(home, "last.json")}, bus)}}
	t.Setenv(ACPHostFakeAgentEnv, "1")
	host := runtime.New(runtime.Config{Dir: home, Bus: bus}, driver)
	defer host.Shutdown()
	s := New(config.Config{WorkspaceReadOnly: true}, host)
	if rec := postJSON(t, s, capri.CatalogPluginsPath, `{"runtimeId":"grok"}`); rec.Code != 422 {
		t.Fatalf("denied catalog.plugins: %d %s", rec.Code, rec.Body)
	}
	if rec := postJSON(t, s, capri.CatalogHooksPath, `{"runtimeId":"grok"}`); rec.Code != 422 {
		t.Fatalf("denied catalog.hooks: %d %s", rec.Code, rec.Body)
	}
	if rec := postJSON(t, s, capri.GrokPersonasPath, `{"scope":"project","name":"blocked"}`); rec.Code != 403 {
		t.Fatal(rec.Code, rec.Body)
	}
	if rec := postJSON(t, s, capri.GrokSettingsPath, `{"permission_mode":"auto"}`); rec.Code != 422 {
		t.Fatal(rec.Code, rec.Body)
	}
	id := createActiveSessionIn(t, s, home, "grok")
	if rec := postJSON(t, s, capri.GrokTerminalManagePath, `{"sessionId":"`+id+`","action":"stop","streamId":"t1"}`); rec.Code != 403 {
		t.Fatalf("readonly terminal manage: %d %s", rec.Code, rec.Body)
	}
	if rec := postJSON(t, s, capri.GrokModelsSetDefaultPath, `{"sessionId":"`+id+`","modelId":"unavailable"}`); rec.Code != 422 {
		t.Fatal(rec.Code, rec.Body)
	}
	if _, err := os.Stat(filepath.Join(home, "config.toml")); !os.IsNotExist(err) {
		t.Fatalf("denied change wrote config: %v", err)
	}
}
