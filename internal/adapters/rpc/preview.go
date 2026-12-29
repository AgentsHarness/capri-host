package rpc

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
	"github.com/BurntSushi/toml"
)

// Preview is also used to fill inactive DSH rows on an attached session.
// It must never start a process or change the active model.
func (driver *Driver) Preview(ctx context.Context) (capri.ModelCatalog, error) {
	if err := ctx.Err(); err != nil {
		return capri.ModelCatalog{}, err
	}
	// agy has no local model cache file. Keep Preview non-spawning; the Host
	// merges the cached snapshot and falls back to DiscoverModels when empty.
	if driver.Kind == "agy" {
		return capri.ModelCatalog{}, nil
	}
	home, err := driver.archiveHome()
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	if driver.Kind == "dsh" {
		return dshPreview(home)
	}
	return codexPreview(home)
}

func codexPreview(home string) (capri.ModelCatalog, error) {
	var config struct {
		Model   string
		Effort  string `toml:"model_reasoning_effort"`
		Tier    string `toml:"service_tier"`
		Catalog string `toml:"model_catalog_json"`
	}
	if _, err := toml.DecodeFile(filepath.Join(home, "config.toml"), &config); err != nil && !os.IsNotExist(err) {
		return capri.ModelCatalog{}, err
	}
	catalog := capri.ModelCatalog{CurrentModelID: config.Model, ReasoningEffort: config.Effort, Fast: codexFastTier(config.Tier)}
	path := config.Catalog
	if path == "" {
		path = "models_cache.json"
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(home, path)
	}
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return catalog, nil
	}
	if err != nil {
		return catalog, err
	}
	var data struct{ Models []object }
	if err := json.Unmarshal(raw, &data); err != nil {
		return catalog, err
	}
	catalog.AvailableModels = make([]capri.CatalogModel, 0, len(data.Models))
	for _, model := range data.Models {
		if visibility := stdio.Text(model["visibility"]); visibility != "" && visibility != "list" || model["hidden"] == true {
			continue
		}
		row := capri.CatalogModel{ModelID: stdio.Text(model["slug"]), Name: stdio.Text(model["display_name"]),
			Description: stdio.Text(model["description"]), DefaultEffort: stdio.Text(model["default_reasoning_level"]),
			ContextWindow: number(model["context_window"]), SupportsFast: codexSupportsFast(object{
				"serviceTiers": model["service_tiers"], "additionalSpeedTiers": model["additional_speed_tiers"],
			})}
		if inputs, ok := model["input_modalities"].([]any); ok {
			row.SupportsImages = new(slices.Contains(inputs, any("image")))
		}
		for _, entry := range stdio.List(model["supported_reasoning_levels"]) {
			if level := stdio.Text(stdio.Map(entry)["effort"]); level != "" {
				row.ReasoningEfforts = append(row.ReasoningEfforts, level)
			}
		}
		row.SupportsReasoning = new(len(row.ReasoningEfforts) > 0)
		if row.ModelID != "" {
			catalog.AvailableModels = append(catalog.AvailableModels, row)
		}
	}
	return catalog, nil
}

func (connection *peer) dshCatalog(ctx context.Context) (capri.ModelCatalog, error) {
	live, err := connection.currentDSHModels(ctx)
	if err != nil || len(live.AvailableModels) < 2 {
		return live, err
	}
	preview, err := connection.driver.Preview(ctx)
	if err != nil {
		// A failed secondary probe must not hide the live session's controls.
		return live, ctx.Err()
	}
	byID := make(map[string]capri.CatalogModel, len(preview.AvailableModels))
	for _, row := range preview.AvailableModels {
		byID[row.ModelID] = row
	}
	for i := range live.AvailableModels {
		row := &live.AvailableModels[i]
		info, ok := byID[row.ModelID]
		if !ok {
			continue
		}
		if row.ModelID == live.CurrentModelID {
			// A cached provider-default alias may now name a native effort.
			if row.DefaultEffort == "" && slices.Equal(row.EffortOptions, info.EffortOptions) {
				row.DefaultEffort = info.DefaultEffort
			}
			continue
		}
		row.DefaultEffort = info.DefaultEffort
		row.ContextWindow = info.ContextWindow
		row.SupportsImages = new(connection.images && info.SupportsImages != nil && *info.SupportsImages)
		row.SupportsReasoning = info.SupportsReasoning
		row.ReasoningEfforts = info.ReasoningEfforts
		row.EffortOptions = info.EffortOptions
	}
	return live, nil
}

// An explicit Codex catalog replaces the full list, including visibility
// filters. DSH patches can describe just one of several installed providers.
func (driver *Driver) CompleteModelPreview() bool { return driver.Kind == "codex" }

func (driver *Driver) PreviewSources() []string {
	if driver.Kind == "agy" {
		return []string{driver.Executable()}
	}
	home, err := driver.archiveHome()
	if err != nil {
		return nil
	}
	if driver.Kind == "dsh" {
		return append([]string{driver.Executable(), filepath.Join(home, ".agent-presets")}, dshPatchPaths(home)...)
	}
	return []string{driver.Executable(), filepath.Join(home, "config.toml")}
}
