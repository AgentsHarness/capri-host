package pi

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (driver Driver) Preview(ctx context.Context) (capri.ModelCatalog, error) {
	if err := ctx.Err(); err != nil {
		return capri.ModelCatalog{}, err
	}
	var settings struct{ DefaultProvider, DefaultModel, DefaultThinkingLevel string }
	var config struct {
		Providers map[string]struct{ Models []object }
	}
	for name, target := range map[string]any{"settings.json": &settings, "models.json": &config} {
		raw, err := os.ReadFile(filepath.Join(driver.agentDir(), name))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return capri.ModelCatalog{}, err
		}
		if err := json.Unmarshal(raw, target); err != nil {
			return capri.ModelCatalog{}, err
		}
	}
	var models []any
	for _, provider := range slices.Sorted(maps.Keys(config.Providers)) {
		for _, model := range config.Providers[provider].Models {
			if model == nil {
				continue
			}
			model["provider"] = provider
			models = append(models, model)
		}
	}
	// Only the live RPC supplies separate levels for the current model.
	catalog := modelCatalog(nil, object{"models": models}, nil)
	catalog.CurrentModelID = modelID(object{"provider": settings.DefaultProvider, "id": settings.DefaultModel})
	catalog.ReasoningEffort = settings.DefaultThinkingLevel
	return catalog, nil
}

func (driver Driver) PreviewSources() []string {
	return []string{driver.Executable(), filepath.Join(driver.agentDir(), "settings.json"), filepath.Join(driver.agentDir(), "models.json")}
}
