package adapters

import (
	"testing"

	"github.com/AgentsHarness/capri-host/internal/adapters/catalog"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/eventbus"
)

func TestBuiltinRuntimeSettings(t *testing.T) {
	t.Setenv(config.HomeEnv, t.TempDir())
	for _, driver := range Builtins(config.Config{}, eventbus.NewEventBus()) {
		id := driver.Info().ID
		if _, known := catalog.Detect(id); !known {
			t.Errorf("missing binary detection for %q", id)
		}
		var file config.File
		patch := catalog.RuntimePatch{DefaultRuntime: &id}
		if err := patch.Apply(&file); err != nil || file.DefaultRuntime != id {
			t.Errorf("cannot select registered driver %q: %v", id, err)
		}
	}
}
