package adapters

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	host "github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"

	"github.com/AgentsHarness/capri-host/internal/adapters/catalog"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/eventbus"
)

func TestBuiltinRuntimeSettings(t *testing.T) {
	t.Setenv(config.HomeEnv, t.TempDir())
	for _, driver := range Builtins(config.Config{}, eventbus.NewEventBus()) {
		id := driver.Info().ID
		if _, known := catalog.Detect(t.Context(), id); !known {
			t.Errorf("missing binary detection for %q", id)
		}
		var file config.File
		patch := catalog.RuntimePatch{DefaultRuntime: &id}
		if err := patch.Apply(&file); err != nil || file.DefaultRuntime != id {
			t.Errorf("cannot select registered driver %q: %v", id, err)
		}
	}
}

func TestDraftControlsNeverLaunchBuiltins(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell launch sentinel")
	}
	home := t.TempDir()
	t.Setenv(config.HomeEnv, home)
	for _, key := range []string{"GROK_HOME", "CODEX_HOME", "DSH_HOME", "PI_CODING_AGENT_DIR"} {
		t.Setenv(key, home)
	}
	bin := filepath.Join(home, "agent")
	marker := filepath.Join(home, "started")
	t.Setenv("CAPRI_TEST_LAUNCH", marker)
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(home, name), []byte(content), 0700); err != nil {
			t.Fatal(err)
		}
	}
	write("agent", "#!/bin/sh\necho start >> \"$CAPRI_TEST_LAUNCH\"\nexit 1\n")
	write("config.toml", `model_catalog_json = "catalog.json"`)
	if err := os.Mkdir(filepath.Join(home, "grok"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GROK_HOME", filepath.Join(home, "grok"))
	write("grok/config.toml", `[models]
default = "local"
[model.local]
name = "Grok"
model = "sample"
api_key = "sensitive"
reasoning_efforts = ["low","high"]`)
	write("catalog.json", `{"models":[{"slug":"local","display_name":"Codex","supported_reasoning_levels":[{"effort":"high"}]},{"slug":"hidden","visibility":"hide"}]}`)
	write("models.json", `{"providers":{"p":{"apiKey":"sensitive","models":[{"id":"local","name":"Pi","reasoning":true}]}}}`)
	write("cordis.patch.yml", `- id: llm-pi-ai
  config:
    providers:
      p:
        apiKey: sensitive
        models: [{id: local, name: DSH, reasoningEfforts: {high: high}}]`)
	cfg := config.Config{CodexBin: bin, DSHBin: bin, GrokBin: bin, PiBin: bin}
	bus := eventbus.NewEventBus()
	m := host.New(host.Config{Dir: home, Bus: bus}, Builtins(cfg, bus)...)
	defer m.Shutdown()
	for id, name := range map[string]string{"pi": "Pi", "grok": "Grok", "dsh": "DSH", "codex": "Codex"} {
		models, err := m.RuntimeModels(t.Context(), id, "")
		if err != nil || len(models.AvailableModels) != 1 || models.AvailableModels[0].Name != name || len(models.AvailableModels[0].ReasoningEfforts) == 0 {
			t.Fatalf("%s: %+v %v", id, models, err)
		}
		if raw, _ := json.Marshal(models); strings.Contains(string(raw), "sensitive") {
			t.Fatal("private config exposed")
		}
		if id == "dsh" || id == "codex" {
			if modes, err := m.RuntimeModes(t.Context(), capri.RuntimeModesRequest{RuntimeID: id}, nil); err != nil || len(modes.Options) == 0 {
				t.Fatal(id, modes, err)
			}
		}
	}
	write("catalog.json", `{"models":[{"slug":"changed"}]}`)
	if models, err := m.RuntimeModels(t.Context(), "codex", ""); err != nil || len(models.AvailableModels) != 1 || models.AvailableModels[0].ModelID != "changed" {
		t.Fatal(models, err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatal("draft launched an Agent")
	}
}
