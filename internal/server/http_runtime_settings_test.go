package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/adapters"
	"github.com/AgentsHarness/capri-host/internal/adapters/catalog"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/eventbus"
	host "github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestRuntimeAutoDetectAndPersistSwitches(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(config.HomeEnv, dir)
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
	t.Setenv("SHELL", filepath.Join(dir, "missing-shell"))
	t.Setenv("PATH", dir)
	t.Setenv("CAPRI_CODEX_BIN", "")
	t.Setenv("CAPRI_DSH_BIN", filepath.Join(dir, "custom-dsh"))
	t.Setenv("CAPRI_DEFAULT_RUNTIME", "")
	install := func(id string) string {
		t.Helper()
		bin := filepath.Join(dir, id)
		if runtime.GOOS == "windows" {
			bin += ".exe"
		}
		if err := os.WriteFile(bin, []byte("#!/bin/sh\nexit 1\n"), 0755); err != nil {
			t.Fatal(err)
		}
		return bin
	}
	codex := install("codex")
	install("pi")
	manual := install("my-pi")
	if err := config.SaveFile(config.File{PiBin: manual, DefaultRuntime: "codex", RuntimeEnabled: map[string]bool{"codex": false}}); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.AutoDetect(t.Context()); err != nil {
		t.Fatal(err)
	}
	file, err := config.LoadFile()
	if err != nil || file.CodexBin != codex || file.PiBin != manual {
		t.Fatalf("startup paths: %+v, %v", file, err)
	}
	cfg := config.Config{HostID: "local"}.WithRuntimeCommands(file)
	bus := eventbus.NewEventBus()
	m := host.New(host.Config{Dir: dir, Bus: bus, Discover: adapters.Discover(cfg, bus), Preferred: cfg.DefaultRuntime, Enabled: cfg.RuntimeEnabled},
		adapters.Builtin(cfg, bus, "codex"), adapters.Builtin(cfg, bus, "dsh"))
	defer m.Shutdown()
	s := New(cfg, m)
	if status := m.Snapshot(); status.Runtimes[0].Available || m.RuntimeExecutable("codex") != "" {
		t.Fatal(status)
	}
	installed := decodeBody(t, getJSON(t, s, capri.RuntimesPath))["installed"].(map[string]any)
	if installed["codex"] != true {
		t.Fatal(installed)
	}
	post := func(body string) {
		t.Helper()
		rec := postJSON(t, s, capri.HostConfigPath, body)
		if rec.Code != 200 || decodeBody(t, rec)["runtimeSwitches"] != true {
			t.Fatal(rec.Body)
		}
	}
	post(`{"runtime_enabled":{"dsh":false}}`)
	dsh := install("custom-dsh")
	post(`{"detect_runtimes":true}`)
	file, err = config.LoadFile()
	if err != nil || file.DSHBin != dsh || file.PiBin != manual || len(file.RuntimeEnabled) != 2 || m.Snapshot().DefaultRuntimeID != "" {
		t.Fatalf("refresh: %+v, %v", file, err)
	}
	post(`{"runtime_enabled":{"codex":true}}`)
	if m.Snapshot().DefaultRuntimeID != "codex" || m.RuntimeExecutable("codex") != codex || m.RuntimeExecutable("dsh") != "" {
		t.Fatal(m.Snapshot())
	}
}

func TestRuntimeSettingsApplyWithoutRestart(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(config.HomeEnv, dir)
	t.Setenv("GROK_HOME", dir)
	t.Setenv("GROK_BIN", "")
	t.Setenv("CAPRI_DEFAULT_RUNTIME", "")
	t.Setenv(ACPHostFakeAgentEnv, "1")
	bus := eventbus.NewEventBus()
	cfg := config.Config{HostID: "local", GrokBin: filepath.Join(dir, "missing")}
	manager := host.New(host.Config{Dir: dir, Bus: bus, Discover: adapters.Discover(cfg, bus)}, minimalDriver{}, adapters.Builtin(cfg, bus, "grok"))
	defer manager.Shutdown()
	s := New(cfg, manager)
	current := createActiveSessionIn(t, s, dir, "example")
	before := decodeBody(t, getJSON(t, s, capri.RuntimesPath))
	if before["defaultRuntimeId"] != "example" {
		t.Fatal(before)
	}
	save := func(patch map[string]string) {
		t.Helper()
		body, err := json.Marshal(patch)
		if err != nil {
			t.Fatal(err)
		}
		rec := postJSON(t, s, capri.HostConfigPath, string(body))
		if rec.Code != http.StatusOK || decodeBody(t, rec)["runtimeHotReload"] != true {
			t.Fatal(rec.Body)
		}
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	initial := bin
	if runtime.GOOS != "windows" {
		initial = filepath.Join(dir, "old-grok")
		if err := os.WriteFile(initial, []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	save(map[string]string{"grok_bin": initial, "default_runtime": "grok"})
	after := decodeBody(t, getJSON(t, s, capri.RuntimesPath))
	if after["instanceId"] != before["instanceId"] || after["defaultRuntimeId"] != "grok" || !manager.HasSession(current) {
		t.Fatal(after)
	}
	save(map[string]string{"grok_bin": bin})
	configured := postJSON(t, s, capri.DetectRuntimePath, `{"target":"grok","configured":true}`)
	if decodeBody(t, configured)["path"] != bin {
		t.Fatal(configured.Body)
	}
	id := createActiveSessionIn(t, s, dir, "grok")
	save(map[string]string{"default_runtime": ""})
	if manager.Snapshot().DefaultRuntimeID != "example" || !manager.HasSession(id) {
		t.Fatal(manager.Snapshot())
	}
}

func TestRuntimeSettingsSaveClearAndRestart(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(config.HomeEnv, dir)
	t.Setenv("CAPRI_DEFAULT_RUNTIME", "codex")
	t.Setenv("CAPRI_PI_APPROVAL_EXTENSION", "")
	t.Setenv("PI_BIN", "")
	if err := os.WriteFile(config.Path(), []byte(`{"unrelated":{"id":123456789123456789},"keep_awake":true,"agent_env":{"OTHER":"keep"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	s, _ := newFakeAgentServer(t)
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	extension := filepath.Join(dir, "pi-approval.ts")
	if err := os.WriteFile(extension, []byte("export default () => {}"), 0600); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]string{
		"default_runtime": " pi ", "pi_bin": " " + bin, "codex_bin": bin, "dsh_bin": bin, "agy_bin": bin, "opencode_bin": bin,
		"pi_sessions_dir": dir, "pi_approval_extension": extension,
	})
	rec := postJSON(t, s, "/api/host/config", string(body))
	if rec.Code != http.StatusOK {
		t.Fatal(rec.Body.String())
	}
	var response hostConfigResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.CapabilityVersion != capri.CapabilityVersion || response.Running.InstanceID == "" || !strings.Contains(strings.Join(response.RuntimeEnv, ","), "CAPRI_DEFAULT_RUNTIME") {
		t.Fatalf("missing settings metadata: %s", rec.Body.String())
	}
	f := response.Config
	if f.PiBin != bin || f.DefaultRuntime != "pi" || f.CodexBin != bin || f.DSHBin != bin || f.AGYBin != bin || f.OpenCodeBin != bin || f.PiSessionsDir != dir || f.PiApprovalExtension != extension {
		t.Fatalf("incomplete response: %+v", f)
	}
	if loaded := config.Load(); loaded.DefaultRuntime != "codex" || loaded.PiBin != bin || loaded.PiApprovalExtension != extension {
		t.Fatalf("unexpected effective settings: %+v", loaded)
	}
	if s.cfg.PiBin != "" || s.cfg.DefaultRuntime != "" {
		t.Fatal("saving changed the active Host")
	}
	status := httptest.NewRecorder()
	s.Handler().ServeHTTP(status, httptest.NewRequest("GET", "http://127.0.0.1/api/runtimes", nil))
	if decodeBody(t, status)["instanceId"] != response.Running.InstanceID {
		t.Fatal("config and capabilities do not identify the same process")
	}
	clear := postJSON(t, s, "/api/host/config", `{"default_runtime":"", "pi_approval_extension":"  ","codex_bin":""}`)
	if clear.Code != http.StatusOK {
		t.Fatal(clear.Body.String())
	}
	saved, err := config.LoadFile()
	if err != nil || saved.DefaultRuntime != "" || saved.PiApprovalExtension != "" || saved.CodexBin != "" || saved.PiSessionsDir != dir || saved.DSHBin != bin || saved.AGYBin != bin || saved.AgentEnv["OTHER"] != "keep" || !saved.ShouldKeepAwake() {
		t.Fatalf("incorrect partial update: %+v, %v", saved, err)
	}
	raw, err := os.ReadFile(config.Path())
	if err != nil || !strings.Contains(string(raw), "123456789123456789") {
		t.Fatalf("lost unrecognized settings: %s, %v", raw, err)
	}
}

func TestRuntimeSettingsInvalidPatchIsAtomic(t *testing.T) {
	t.Setenv(config.HomeEnv, t.TempDir())
	if err := config.SaveFile(config.File{DefaultRuntime: "pi", DSHBin: "/no/longer/installed"}); err != nil {
		t.Fatal(err)
	}
	s, _ := newFakeAgentServer(t)
	for _, body := range []string{
		`{"runtime_enabled":{"pi":false,"unknown":true}}`,
		`{"detect_runtimes":true,"runtime_enabled":{"pi":false}}`,
		`{"default_runtime":"another"}`,
		`{"default_runtime":"dsh","pi_bin":"./relative"}`,
		`{"default_runtime":"codex","pi_approval_extension":"not-absolute"}`,
		`{"default_runtime":"grok","pi_sessions_dir":"./not-a-directory"}`,
		`{"default_runtime":"grok","codex_bin":"/no/such/binary"}`,
		`{"default_runtime":"grok","bind":"0.0.0.0"}`,
	} {
		rec := postJSON(t, s, "/api/host/config", body)
		if rec.Code != http.StatusBadRequest || decodeBody(t, rec)["error"] == "" {
			t.Fatalf("unexpected response to %q: %d %s", body, rec.Code, rec.Body.String())
		}
	}
	// The old settings page echoes all saved fields, including stale paths.
	rec := postJSON(t, s, "/api/host/config", `{"dsh_bin":"/no/longer/installed","keep_awake":true}`)
	f, err := config.LoadFile()
	if rec.Code != 200 || err != nil || f.DefaultRuntime != "pi" || len(f.RuntimeEnabled) != 0 || !f.ShouldKeepAwake() || f.DSHBin != "/no/longer/installed" {
		t.Fatalf("unrelated edit changed runtime configuration: %+v, %v", f, err)
	}
}

func TestDetectRuntimeUsesAllowlistAndOnlyLooksUpExecutables(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(config.HomeEnv, dir)
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
	s, b := newFakeAgentServer(t)
	protected := New(config.Config{AccessToken: "secret"}, b)
	const path = "/api/host/detect-runtime"
	if rec := postJSON(t, protected, path, `{"target":"pi"}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated probe: %d", rec.Code)
	}
	if rec := postJSON(t, s, path, `{"target":"/bin/sh"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("arbitrary target: %d", rec.Code)
	}
	if rec := postJSON(t, s, path, `{"target":"/bin/sh","configured":true}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("arbitrary configured target: %d", rec.Code)
	}
	// Finder-launched apps do not inherit the login shell's asdf PATH.
	shims := filepath.Join(dir, ".asdf", "shims")
	if err := os.MkdirAll(shims, 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", filepath.Join(dir, "system-bin"))
	marker := filepath.Join(dir, "ran")
	t.Setenv("SHELL", filepath.Join(dir, "missing-shell"))
	for _, id := range []string{"pi", "codex", "dsh", "opencode"} {
		bin := filepath.Join(shims, id)
		if runtime.GOOS == "windows" {
			bin += ".exe"
		}
		if err := os.WriteFile(bin, []byte("#!/bin/sh\n: > '"+marker+"'\n"), 0755); err != nil {
			t.Fatal(err)
		}
		rec := postJSON(t, s, path, `{"target":"`+id+`"}`)
		if rec.Code != http.StatusOK || decodeBody(t, rec)["path"] != bin {
			t.Fatalf("probe failed: %s", rec.Body.String())
		}
	}
	// The CUA MCP profile must use the DSH selected by this Host, even if a
	// different version is installed on the default search path.
	s.cfg.DSHBin = ""
	if rec := postJSON(t, s, path, `{"target":"dsh","configured":true}`); decodeBody(t, rec)["ok"] != false {
		t.Fatalf("unexpected fallback to PATH: %s", rec.Body.String())
	}
	active, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.DSHBin = active
	if rec := postJSON(t, s, path, `{"target":"dsh","configured":true}`); decodeBody(t, rec)["path"] != active {
		t.Fatalf("configured path: %s", rec.Body.String())
	}
	for _, name := range []string{marker, config.Path()} {
		if _, err := os.Stat(name); !os.IsNotExist(err) {
			t.Fatalf("probe unexpectedly created %s", name)
		}
	}
}

func TestBundledPiApproval(t *testing.T) {
	for _, pair := range [][2]string{{"capri-host", "pi-approval.ts"}, {"bin/Capri-host.exe", "bin/pi-approval.ts"}, {"Capri.app/Contents/MacOS/Capri-host", "Capri.app/Contents/Resources/pi-approval.ts"}} {
		dir := t.TempDir()
		exe := filepath.Join(dir, pair[0])
		file := filepath.Join(dir, pair[1])
		if got := bundledPiApproval(exe); got != "" {
			t.Fatalf("accepted missing extension: %q", got)
		}
		if err := os.MkdirAll(filepath.Dir(file), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		if got := bundledPiApproval(exe); got != file {
			t.Fatalf("bundledPiApproval(%s) = %q, want %q", exe, got, file)
		}
	}
}
