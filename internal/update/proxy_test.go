package update

import (
	"testing"

	"github.com/AgentsHarness/capri-host/internal/config"
)

func TestWindowsUpdateProxy(t *testing.T) {
	for _, tc := range []struct{ servers, want string }{
		{"", ""},
		{"ftp=ftp.example:21", ""},
		{"127.0.0.1:7890", "http://127.0.0.1:7890"},
		{"http=one:80; HTTPS=two:8080;socks=three:1080", "http://two:8080"},
		{"http=one:80 https=two:8080", "http://two:8080"},
		{"https=https://secure.example:443", "https://secure.example:443"},
		{"http=one:80", "http://one:80"},
		{"socks=three:1080", "socks5://three:1080"},
	} {
		got := withWindowsProxy(config.Config{}, tc.servers, "*.github.com;github.com")
		wantBypass := "*.github.com,github.com"
		if tc.want == "" {
			wantBypass = ""
		}
		if got.Proxy != tc.want || got.NoProxy != wantBypass {
			t.Errorf("servers %q: proxy %q, bypass %q", tc.servers, got.Proxy, got.NoProxy)
		}
	}
	cfg := withWindowsProxy(config.Config{NoProxy: "api.github.com"}, "proxy:80", "github.com")
	if cfg.NoProxy != "api.github.com" {
		t.Errorf("explicit NO_PROXY overwritten: %q", cfg.NoProxy)
	}
}

func TestUpdateProxyExplicitConfig(t *testing.T) {
	t.Setenv("CAPRI_HOME", t.TempDir())
	t.Setenv("PROXY", "custom.example:7890")
	t.Setenv("NO_PROXY", "github.com")
	t.Setenv("AGENT_PROXY", "0")
	t.Setenv("HUB_PROXY", "0")
	cfg := proxyConfig()
	if cfg.Proxy != "http://custom.example:7890" || cfg.NoProxy != "github.com" {
		t.Fatalf("proxy %q, bypass %q", cfg.Proxy, cfg.NoProxy)
	}
}
