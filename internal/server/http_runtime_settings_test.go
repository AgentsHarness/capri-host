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

	"github.com/AgentsHarness/capri-host/internal/config"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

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
	if rec.Code != 200 || err != nil || f.DefaultRuntime != "pi" || !f.ShouldKeepAwake() || f.DSHBin != "/no/longer/installed" {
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
	for _, id := range []string{"pi", "codex", "dsh"} {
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
	if rec := postJSON(t, s, path, `{"target":"opencode"}`); rec.Code != http.StatusOK || decodeBody(t, rec)["ok"] != true {
		t.Fatalf("opencode probe failed: %s", rec.Body.String())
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
