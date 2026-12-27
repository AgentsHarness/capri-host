package server

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestAgentsAndPersonasRoundTrip(t *testing.T) {
	grok := withFakeGrokHome(t)
	if err := os.MkdirAll(filepath.Join(grok, "agents"), 0o755); err != nil {
		t.Fatal(err)
	}
	agent := "---\nname: reviewer\ndescription: reviews diffs\n---\n# body\n"
	if err := os.WriteFile(filepath.Join(grok, "agents", "reviewer.md"), []byte(agent), 0o644); err != nil {
		t.Fatal(err)
	}
	proj := t.TempDir()
	if err := os.MkdirAll(filepath.Join(proj, ".grok", "agents"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(proj, ".grok", "agents", "local.md"), []byte("---\nname: local\ndescription: project\n---\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	s := newLocalServer(t)
	rec := postJSON(t, s, capri.CatalogAgentsPath, `{"runtimeId":"grok","cwd":"`+proj+`"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("list %d %s", rec.Code, rec.Body.String())
	}
	body := decodeBody(t, rec)
	rows, _ := body["result"].([]any)
	names := map[string]bool{}
	for _, row := range rows {
		m, _ := row.(map[string]any)
		names[m["name"].(string)] = true
		if m["name"] == "grok-build" && m["isDefault"] != true {
			t.Fatalf("grok-build should be the implicit default: %v", m)
		}
	}
	if !names["reviewer"] || !names["local"] || !names["explore"] {
		t.Fatalf("agents = %v", names)
	}
	for _, row := range rows {
		m := row.(map[string]any)
		if m["name"] != "reviewer" {
			continue
		}
		if m["model"] != "inherit" || m["promptMode"] != "extend" || m["toolsDeclared"] == true {
			t.Fatalf("reviewer defaults: %v", m)
		}
		if m["promptBody"] != "# body" {
			t.Fatalf("reviewer prompt: %v", m["promptBody"])
		}
	}

	rec = postJSON(t, s, capri.CatalogAgentsManagePath, `{"runtimeId":"grok","action":"setDefault","name":"reviewer"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("default %d %s", rec.Code, rec.Body.String())
	}
	rec = postJSON(t, s, capri.CatalogAgentsManagePath, `{"runtimeId":"grok","action":"toggle","name":"explore","enabled":false}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("toggle %d %s", rec.Code, rec.Body.String())
	}
	rec = postJSON(t, s, capri.CatalogAgentsPath, `{"runtimeId":"grok"}`)
	body = decodeBody(t, rec)
	for _, row := range body["result"].([]any) {
		m := row.(map[string]any)
		if m["name"] == "reviewer" && m["isDefault"] != true {
			t.Fatalf("reviewer not default: %v", m)
		}
		if m["name"] == "explore" && m["enabled"] != false {
			t.Fatalf("explore still enabled: %v", m)
		}
	}

	rec = postJSON(t, s, capri.GrokPersonasPath, `{"name":"Careful","description":"slow","instructions":"think","scope":"user"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("create %d %s", rec.Code, rec.Body.String())
	}
	created := decodeBody(t, rec)["path"].(string)
	rec = getJSON(t, s, capri.GrokPersonasPath)
	found := false
	for _, row := range decodeBody(t, rec)["personas"].([]any) {
		m := row.(map[string]any)
		if m["name"] == "Careful" && m["deletable"] == true {
			found = true
		}
	}
	if !found {
		t.Fatalf("persona missing: %s", rec.Body.String())
	}
	rec = postJSON(t, s, capri.GrokPersonasDeletePath, `{"path":"`+created+`"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete %d %s", rec.Code, rec.Body.String())
	}
	if _, err := os.Stat(created); !os.IsNotExist(err) {
		t.Fatalf("file still there: %v", err)
	}

	bundled := filepath.Join(grok, "bundled", "personas")
	if err := os.MkdirAll(bundled, 0o755); err != nil {
		t.Fatal(err)
	}
	bundledFile := filepath.Join(bundled, "stock.toml")
	if err := os.WriteFile(bundledFile, []byte("description = \"stock\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	rec = postJSON(t, s, capri.GrokPersonasDeletePath, `{"path":"`+bundledFile+`"}`)
	if rec.Code == http.StatusOK {
		t.Fatal("bundled persona must not delete")
	}
}
