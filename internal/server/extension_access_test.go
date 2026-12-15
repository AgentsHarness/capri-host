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
	s := NewWithExtensions(config.Config{}, host, native)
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
		{"/api/session-load", `{"sessionId":"` + id + `","cwd":"` + dir + `","meta":{"yoloMode":true}}`, 422},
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

func TestProjectPersonaDirectoryOwnership(t *testing.T) {
	user, project, other := t.TempDir(), t.TempDir(), t.TempDir()
	path, err := createPersona(user, other, "owned", "", "text", "project")
	if err != nil {
		t.Fatal(err)
	}
	if err := deletePersona(user, project, path); err == nil {
		t.Fatal("foreign deletion")
	}
	if err := os.Symlink(filepath.Join(other, ".grok"), filepath.Join(project, ".grok")); err != nil {
		t.Fatal(err)
	}
	if _, err := createPersona(user, project, "linked", "", "text", "project"); err == nil {
		t.Fatal("linked write")
	}
	if rows := listPersonas(user, project); len(rows) > 0 {
		t.Fatal(rows)
	}
	if err := deletePersona(user, project, filepath.Join(project, ".grok", "personas", "owned.toml")); err == nil {
		t.Fatal("linked deletion")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
}
