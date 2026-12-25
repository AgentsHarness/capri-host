package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/config"
)

// agent_env 必须能通过设置接口写入 config.json；设置页保存时会回传整份
// 配置，不能把这个字段丢掉。
func TestHostConfigAgentEnvRoundTrip(t *testing.T) {
	t.Setenv(config.HomeEnv, t.TempDir())
	s, _ := newFakeAgentServer(t)

	rec := postJSON(t, s, "/api/host/config",
		`{"agent_env":{"XAI_API_KEY":"sk-test","GROK_LOG":"debug"}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("save status = %d, body=%s", rec.Code, rec.Body.String())
	}

	got, err := config.LoadFile()
	if err != nil {
		t.Fatal(err)
	}
	if got.AgentEnv["XAI_API_KEY"] != "sk-test" || got.AgentEnv["GROK_LOG"] != "debug" {
		t.Fatalf("saved agent_env = %v", got.AgentEnv)
	}

	// GET 也带上该字段，设置页再次保存时才能原样带回。
	req := httptest.NewRequest("GET", "http://127.0.0.1:8765/api/host/config", nil)
	resp := httptest.NewRecorder()
	s.http.Handler.ServeHTTP(resp, req)
	if resp.Code != http.StatusOK {
		t.Fatalf("get status = %d, body=%s", resp.Code, resp.Body.String())
	}
	m := decodeBody(t, resp)
	cfg, _ := m["config"].(map[string]any)
	env, _ := cfg["agent_env"].(map[string]any)
	if env["XAI_API_KEY"] != "sk-test" {
		t.Fatalf("GET agent_env = %v", cfg["agent_env"])
	}
}

func TestHostConfigHubQUICRoundTrip(t *testing.T) {
	t.Setenv(config.HomeEnv, t.TempDir())
	if err := config.UpdateFile(func(f *config.File) {
		f.HubQUICDisable = true
	}); err != nil {
		t.Fatal(err)
	}
	s, _ := newFakeAgentServer(t)
	rec := postJSON(t, s, "/api/host/config", `{"hub_quic":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("save status = %d, body=%s", rec.Code, rec.Body.String())
	}
	got, err := config.LoadFile()
	if err != nil {
		t.Fatal(err)
	}
	if !got.HubQUIC || got.HubQUICDisable {
		t.Fatalf("expected hub_quic=true and hub_quic_disable=false, got %+v", got)
	}
	req := httptest.NewRequest("GET", "http://127.0.0.1:8765/api/host/config", nil)
	resp := httptest.NewRecorder()
	s.http.Handler.ServeHTTP(resp, req)
	m := decodeBody(t, resp)
	cfg, _ := m["config"].(map[string]any)
	if cfg["hub_quic"] != true {
		t.Fatalf("GET hub_quic = %v, want true", cfg["hub_quic"])
	}
}
