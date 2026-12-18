package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

const preferencesPath = capri.ExtensionPrefix + "example/preferences"

type deviceProvider struct {
	minimalDriver
	active                            string
	calls                             int
	disabled, revokeRead, revokeWrite bool
}

func (d *deviceProvider) Info() capri.RuntimeInfo {
	info := d.minimalDriver.Info()
	info.Available = !d.disabled
	info.Capabilities["example.preferences"] = !d.revokeRead
	info.Capabilities["example.preferences.manage"] = !d.revokeWrite
	info.Capabilities["example.prompt"] = true
	info.Capabilities["example.unbound"] = true
	info.Capabilities[capri.GrokBilling] = true
	info.Capabilities[capri.Billing] = true
	return info
}

func (d *deviceProvider) PromptExtensions() []string { return []string{"example.prompt"} }

func (d *deviceProvider) ProviderExtensions() []protocol.ProviderAction {
	return []protocol.ProviderAction{
		{Get: true, Path: preferencesPath, Capability: "example.preferences", ActiveSession: func(string) string { return d.active }, Run: d.preferences},
		{Path: preferencesPath, Capability: "example.preferences.manage", SessionRequired: true, WorkspaceWrite: true, GitSyncActions: []string{"sync"}, Run: d.preferences},
	}
}

func (d *deviceProvider) preferences(_ context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	d.calls++
	return map[string]any{"owner": req.RuntimeID, "id": req.SessionID, "cwd": req.SessionCwd}, nil
}

func TestProviderExtensionsWithoutACP(t *testing.T) {
	dir := t.TempDir()
	d := new(deviceProvider)
	host := runtime.New(runtime.Config{Dir: dir}, commandDriver{id: "other"}, d)
	defer host.Shutdown()
	s := New(config.Config{}, host)
	own := createActiveSessionIn(t, s, dir, "example")
	other := createActiveSessionIn(t, s, dir, "other")
	for _, info := range host.Snapshot().Runtimes {
		grants := info.Capabilities
		if grants[capri.GrokBilling] || grants[capri.Billing] || grants["example.unbound"] || grants["example.prompt"] != (info.ID == "example") {
			t.Fatal(info)
		}
	}
	mux := s.routeMux()
	for _, path := range []string{capri.GrokPlanPath, capri.GrokMemoryListPath, capri.ExtensionPrefix + "example/prompt"} {
		if _, pattern := mux.Handler(httptest.NewRequest("POST", path, nil)); pattern != "" {
			t.Fatal("unexpected route", pattern)
		}
	}
	if rec := getJSON(t, s, capri.GrokPluginsPath); rec.Code != 404 {
		t.Fatal(rec.Code)
	}
	if out := decodeBody(t, getJSON(t, s, preferencesPath)); out["owner"] != "example" || out["id"] != "" {
		t.Fatal(out)
	}
	d.active = own
	query := "?cwd=" + url.QueryEscape(dir)
	if out := decodeBody(t, getJSON(t, s, preferencesPath+query)); out["id"] != own || out["cwd"] != dir {
		t.Fatal(out)
	}
	body := `{"sessionId":"` + own + `","runtimeId":"example"}`
	if out := decodeBody(t, postJSON(t, s, preferencesPath, body)); out["id"] != own || out["cwd"] != dir {
		t.Fatal(out)
	}
	d.active = other
	head := httptest.NewRecorder()
	s.Handler().ServeHTTP(head, httptest.NewRequest(http.MethodHead, "http://127.0.0.1"+preferencesPath+"?sessionId="+other, nil))
	if head.Code != 422 {
		t.Fatalf("HEAD ignored target: %d", head.Code)
	}
	for suffix, code := range map[string]int{query: 422, "?runtimeId=other": 404, "?sessionId=" + own + "&cwd=/wrong": 404, "?sessionId=" + own + "&sessionId=" + other: 400} {
		if rec := getJSON(t, s, preferencesPath+suffix); rec.Code != code {
			t.Errorf("GET %s: %d %s", suffix, rec.Code, rec.Body)
		}
	}
	for input, code := range map[string]int{
		`{}`: 400, `null`: 400, `{"sessionId":"missing"}`: 404,
		`{"sessionId":"` + other + `"}`:                                 422,
		`{"sessionId":"` + own + `","sourceSessionId":"` + other + `"}`: 400,
		`{"SessionId":"` + other + `","sessionId":"` + own + `"}`:       400,
		`{"sessionId":"` + own + `","sourceCwd":"/wrong"}`:              404,
		`{"sessionId":"` + own + `","newSessionId":"` + other + `"}`:    409,
		`{"sessionId":"` + own + `","runtimeId":"other"}`:               404,
	} {
		if rec := postJSON(t, s, preferencesPath, input); rec.Code != code {
			t.Errorf("POST %s: %d %s", input, rec.Code, rec.Body)
		}
	}
	oversized := strings.Repeat(" ", 5<<20) + body
	if rec := postJSON(t, s, preferencesPath, oversized); rec.Code != 400 {
		t.Fatal(rec.Code)
	}
	denied := New(config.Config{WorkspaceReadOnly: true}, host)
	if rec := postJSON(t, denied, preferencesPath, body); rec.Code != 403 {
		t.Fatal(rec.Code)
	}
	offline := New(config.Config{WorkspaceOffline: true}, host)
	for fields, code := range map[string]int{
		`"action":"sync"`: 403, `"action":"sync","Action":"local"`: 400, `"action":"local"`: 200,
	} {
		if rec := postJSON(t, offline, preferencesPath, strings.TrimSuffix(body, "}")+","+fields+"}"); rec.Code != code {
			t.Fatalf("offline %s: %d", fields, rec.Code)
		}
	}
	for _, deny := range []*bool{&d.revokeRead, &d.revokeWrite, &d.disabled} {
		*deny = true
		if rec := postJSON(t, s, preferencesPath, body); rec.Code != 422 {
			t.Fatal(rec.Code, rec.Body)
		}
		*deny = false
	}
	if d.calls != 4 {
		t.Fatalf("denied request reached the driver: %d calls", d.calls)
	}
}

type invalidProvider struct {
	exampleProvider
	action protocol.ProviderAction
}

func (d *invalidProvider) ProviderExtensions() []protocol.ProviderAction {
	return []protocol.ProviderAction{d.action}
}

func TestProviderExtensionRegistration(t *testing.T) {
	for name, mutate := range map[string]func(*protocol.ProviderAction){
		"other path":       func(a *protocol.ProviderAction) { a.Path = capri.GrokPlanPath },
		"other capability": func(a *protocol.ProviderAction) { a.Capability = capri.GrokPlan },
		"other read grant": func(a *protocol.ProviderAction) { a.ReadAlternatives = []string{capri.GrokPlan} },
		"path traversal":   func(a *protocol.ProviderAction) { a.Path += "/../other" },
		"duplicate session binding": func(a *protocol.ProviderAction) {
			a.Get = false
			a.Path = capri.ExtensionPrefix + "example/notes/read"
		},
		"write via GET": func(a *protocol.ProviderAction) { a.WorkspaceWrite = true },
		"nil handler":   func(a *protocol.ProviderAction) { a.Run = nil },
	} {
		t.Run(name, func(t *testing.T) {
			action := new(deviceProvider).ProviderExtensions()[0]
			mutate(&action)
			defer func() {
				if recover() == nil {
					t.Fatal("accepted invalid extension")
				}
			}()
			manager := runtime.New(runtime.Config{Dir: t.TempDir()}, &invalidProvider{action: action})
			manager.Shutdown()
		})
	}
}
