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
		capri.GrokExtensions: true, capri.GrokPersonas: true, capri.HostGoal: true, capri.GrokMemory: true,
		capri.ModelSwitch: true, capri.GrokSettings: false, capri.GrokSettingsManage: true,
	}
	return info
}

type foreignExtensions struct{ minimalDriver }

func (d foreignExtensions) Info() capri.RuntimeInfo {
	info := d.minimalDriver.Info()
	info.Capabilities[capri.HostGoal] = true
	info.Capabilities[capri.GrokExtensions] = true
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
		{"/api/goal/status", `{"session_id":"` + id + `"}`, 200},
		{"/api/goal/status", `{"sourceSessionId":"` + id + `"}`, 200},
		{"/api/goal/status", `{"sessionId":"` + id + `","session_id":"` + other + `"}`, 400},
		{"/api/goal/status", `{"sessionId":"` + other + `"}`, 422},
		{"/api/goal/status", `{"cwd":"/wrong"}`, 404},
		{"/api/goal/set", `{"objective":"no"}`, 422},
		{"/api/extensions/grok/memory/list", `{"sessionId":"` + id + `"}`, 200},
		{"/api/extensions/grok/memory/toggle", `{"sessionId":"` + id + `","enabled":false}`, 422},
		{"/api/memory-toggle", `{"sessionId":"` + id + `","enabled":false}`, 422},
		{"/api/extensions/grok/memory/list", `{"sessionId":"` + other + `"}`, 422},
		{"/api/extensions/grok/memory/list", `{}`, 400},
		{"/api/extensions/grok/settings", `{"permission_mode":"auto"}`, 422},
		{"/api/settings", `{"permission_mode":"auto"}`, 422},
		{"/api/session/config-option", `{"configId":"yoloMode","value":"true"}`, 422},
		{"/api/session/config-option", `{"configId":"reasoning_effort","value":"high"}`, 422},
		{"/api/personas", `{"name":"test"}`, 422},
		{"/api/session", `{"cwd":"` + dir + `","runtimeId":"grok","meta":{"autoMode":true}}`, 422},
		{"/api/session", `{"cwd":"` + dir + `","runtimeId":"grok","mcpServers":[{}]}`, 422},
		{"/api/session-load", `{"sessionId":"` + id + `","cwd":"` + dir + `","meta":{"yoloMode":true}}`, 422},
		{"/api/xai-call", `{"method":"x.ai/session/state"}`, 422},
		{"/api/prompt", `{"sessionId":"` + other + `","blocks":[{"type":"image","data":"YWJj"}]}`, 422},
		{"/api/prompt", `{"sessionId":"` + other + `","blocks":[{"type":"text","text":"check","_meta":{"bash_command":"check"}}]}`, 422},
	} {
		if rec := postJSON(t, s, test.path, test.body); rec.Code != test.code {
			t.Errorf("%s %s: want %d, got %d %s", test.path, test.body, test.code, rec.Code, rec.Body)
		}
	}
	for _, method := range []string{"x.ai/session/fork", "_x.ai/rewind/execute", "x.ai/permissions/reset", "x.ai/fs/write_file", "x.ai/task/kill", "x.ai/mcp/call"} {
		if rec := postJSON(t, s, "/api/xai-call", `{"method":"`+method+`"}`); rec.Code != 422 {
			t.Errorf("%s: %d %s", method, rec.Code, rec.Body)
		}
	}
	for query, code := range map[string]int{"session_id=" + other: 422, "sessionId=" + id + "&sourceSessionId=" + other: 400, "sessionId=" + id + "&sessionId=" + other: 400, "cwd=/wrong": 404, "sessionId=" + id: 200} {
		if rec := getJSON(t, s, "/api/personas?"+query); rec.Code != code {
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
