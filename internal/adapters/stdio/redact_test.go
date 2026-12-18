package stdio

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestNativeConfigurationBoundary(t *testing.T) {
	config := map[string]any{
		"nextPageToken": "next-page", "accessToken": "hidden",
		"layers": []map[string]any{{
			"env": []any{"ANY=hidden"}, "customHeaders": map[string]any{"X-Key": "hidden"},
			"providers": []any{map[string]any{
				"auth": map[string]any{"id": "hidden"}, "github_token": "hidden", "x-api-key": "hidden",
				"args": []any{"--password", "hidden"}, "accountBalance": "hidden", "billing": "hidden",
				"baseUrl": "https://name:hidden@example.invalid/v1?key=hidden#hidden", "max_tokens": 8192,
			}},
		}},
		"warnings": []any{"failed with Authorization: Bearer hidden", "Invalid api_key=hidden", "invalid password: hidden"},
	}
	raw, err := json.Marshal(RedactConfig(config))
	if config["nextPageToken"] != "next-page" {
		t.Fatal("dropped a pagination cursor")
	}
	if err != nil || strings.Contains(string(raw), "hidden") || !strings.Contains(string(raw), "https://example.invalid/v1") || !strings.Contains(string(raw), `"max_tokens":8192`) {
		t.Fatal(string(raw), err)
	}
	for _, name := range []string{"providerAccounts", "quotas:refresh", "getRateLimits", "request_credits", "account-status", "daily/usage"} {
		if !protocol.AccountOperation(name) {
			t.Errorf("unexpectedly exposed %q", name)
		}
	}
	for _, name := range []string{"max_output_tokens", "contextWindow", "mcp-auth", "permissionProfile", "skill:accounting"} {
		if protocol.AccountOperation(name) {
			t.Errorf("unexpectedly hidden %q", name)
		}
	}
}
