package config

import (
	"path/filepath"
	"testing"
	"time"
)

func isolateConfig(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv(HomeEnv, dir)
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
	return dir
}

func TestRuntimeCommands(t *testing.T) {
	isolateConfig(t)
	t.Setenv("CAPRI_CODEX_BIN", "")
	t.Setenv("CAPRI_DSH_BIN", "")
	t.Setenv("CAPRI_AGY_BIN", "")
	t.Setenv("CAPRI_OPENCODE_BIN", "")
	if cfg := Load(); cfg.CodexBin != "codex" || cfg.DSHBin != "dsh" || cfg.AGYBin != "agy" || cfg.OpenCodeBin != "opencode" {
		t.Fatalf("default commands = %q, %q, %q, %q", cfg.CodexBin, cfg.DSHBin, cfg.AGYBin, cfg.OpenCodeBin)
	}
	t.Setenv("CAPRI_CODEX_BIN", "env-codex")
	t.Setenv("CAPRI_AGY_BIN", "env-agy")
	t.Setenv("CAPRI_OPENCODE_BIN", "env-opencode")
	cfg := merge(File{CodexBin: "file-codex", DSHBin: "file-dsh", AGYBin: "file-agy", OpenCodeBin: "file-opencode"})
	if cfg.CodexBin != "env-codex" || cfg.DSHBin != "file-dsh" || cfg.AGYBin != "env-agy" || cfg.OpenCodeBin != "env-opencode" {
		t.Fatalf("configured commands = %q, %q, %q, %q", cfg.CodexBin, cfg.DSHBin, cfg.AGYBin, cfg.OpenCodeBin)
	}
}

func TestGrokProcessIdleTimeout(t *testing.T) {
	isolateConfig(t)
	t.Setenv("RESIDENT_CAP", "0")
	for raw, want := range map[string]time.Duration{
		"": 15 * time.Minute, "0": 0, " 2m30s ": 150 * time.Second, "-1m": 15 * time.Minute, "bad": 15 * time.Minute,
	} {
		t.Setenv("GROK_PROCESS_IDLE_TIMEOUT", raw)
		if got := Load().GrokProcessIdleTimeout; got != want {
			t.Errorf("timeout %q = %v, want %v", raw, got, want)
		}
	}
}

// 默认只听回环；BIND / HOST_BIND 显式改写。
func TestLoadBindAddr(t *testing.T) {
	isolateConfig(t)
	t.Setenv("BIND", "")
	t.Setenv("HOST_BIND", "")
	if got := Load().BindAddr; got != DefaultBindAddr {
		t.Fatalf("default BindAddr = %q, want %q", got, DefaultBindAddr)
	}

	t.Setenv("BIND", "0.0.0.0")
	if got := Load().BindAddr; got != "0.0.0.0" {
		t.Fatalf("BIND=0.0.0.0 → BindAddr = %q", got)
	}

	t.Setenv("BIND", "")
	t.Setenv("HOST_BIND", "::1")
	cfg := Load()
	if cfg.BindAddr != "::1" {
		t.Fatalf("HOST_BIND alias → BindAddr = %q", cfg.BindAddr)
	}
	if !cfg.BindIsLoopback() {
		t.Error("::1 must count as loopback")
	}
}

func TestIdemFilePath(t *testing.T) {
	dir := isolateConfig(t)
	t.Setenv("RELAY_IDEMPOTENCY_FILE", "")
	if got, want := Load().IdemFile, filepath.Join(dir, "relay-idempotency.jsonl"); got != want {
		t.Fatalf("default IdemFile = %q, want %q", got, want)
	}
	t.Setenv("RELAY_IDEMPOTENCY_FILE", "/tmp/custom-idem.jsonl")
	if got := Load().IdemFile; got != "/tmp/custom-idem.jsonl" {
		t.Fatalf("RELAY_IDEMPOTENCY_FILE → IdemFile = %q", got)
	}
}

func TestBindIsLoopback(t *testing.T) {
	cases := []struct {
		addr string
		want bool
	}{
		{"", true},          // 空 = Load() 的默认（回环）
		{"127.0.0.1", true}, //
		{"::1", true},       //
		{"localhost", true}, //
		{"0.0.0.0", false},  //
		{"::", false},       //
		{"192.168.1.3", false},
	}
	for _, tc := range cases {
		if got := (Config{BindAddr: tc.addr}).BindIsLoopback(); got != tc.want {
			t.Errorf("BindIsLoopback(%q) = %v, want %v", tc.addr, got, tc.want)
		}
	}
}

// 非回环 + 没有 FE_TOKEN = 把能驱动 agent 的 API 开到网段上，直接拒启动。
// 这是 host 侧对 hub 的 REQUIRE_FE_TOKEN 的等价物，只在非回环时要求。
func TestCheckBindPolicy(t *testing.T) {
	cases := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{"loopback open", Config{BindAddr: "127.0.0.1"}, false},
		{"loopback tokened", Config{BindAddr: "127.0.0.1", AccessToken: "k"}, false},
		{"all ifaces open", Config{BindAddr: "0.0.0.0"}, true},
		{"all ifaces tokened", Config{BindAddr: "0.0.0.0", AccessToken: "k"}, false},
		{"lan ip open", Config{BindAddr: "192.168.1.3"}, true},
		{"lan ip tokened", Config{BindAddr: "192.168.1.3", AccessToken: "k"}, false},
		{"whitespace token open", Config{BindAddr: "0.0.0.0", AccessToken: "  "}, true},
	}
	for _, tc := range cases {
		err := CheckBindPolicy(tc.cfg)
		if tc.wantErr && err == nil {
			t.Errorf("%s: want error, got nil", tc.name)
		}
		if !tc.wantErr && err != nil {
			t.Errorf("%s: want nil, got %v", tc.name, err)
		}
	}
}

func TestEnvResidentCap(t *testing.T) {
	isolateConfig(t)
	t.Setenv("RESIDENT_CAP", "")
	if got := envResidentCap(); got != 0 {
		t.Fatalf("unset → %d, want 0 (bridge default)", got)
	}
	t.Setenv("RESIDENT_CAP", "8")
	if got := envResidentCap(); got != 8 {
		t.Fatalf("RESIDENT_CAP=8 → %d", got)
	}
	t.Setenv("RESIDENT_CAP", "0")
	if got := envResidentCap(); got != -1 {
		t.Fatalf("RESIDENT_CAP=0 → %d, want -1 (disable)", got)
	}
	t.Setenv("RESIDENT_CAP", "nope")
	if got := envResidentCap(); got != -1 {
		t.Fatalf("garbage → %d, want -1", got)
	}
}
