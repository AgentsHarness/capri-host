package rpc

import (
	"cmp"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
	"gopkg.in/yaml.v3"
)

type dshPatch struct {
	Insert   []dshPatch
	ID       string
	Name     string
	Disabled bool
	Config   struct {
		Default         string
		SelectedDefault string `yaml:"selectedDefault"`
		ID              string
		Name            string
		Description     string
		Plugins         []struct{ Name string }
		Provider        string
		Model           string
		Providers       map[string]struct {
			Models []struct {
				ID            string
				Name          string
				Input         []string
				ContextWindow int64          `yaml:"contextWindow"`
				Efforts       map[string]any `yaml:"reasoningEfforts"`
			}
		}
	}
}

func dshPatchPaths(home string) []string {
	return []string{filepath.Join(home, "profiles", "acp", "cordis.patch.yml"), filepath.Join(home, "cordis.patch.yml")}
}

func dshPatches(home string) ([]dshPatch, error) {
	var patches []dshPatch
	for _, path := range dshPatchPaths(home) {
		data, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var rows []dshPatch
		if err := yaml.Unmarshal(data, &rows); err != nil {
			return nil, err
		}
		for _, row := range rows {
			patches = append(patches, row)
			patches = append(patches, row.Insert...)
		}
	}
	return patches, nil
}

func dshPreview(home string) (capri.ModelCatalog, error) {
	patches, err := dshPatches(home)
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	byProvider := map[string][]capri.CatalogModel{}
	var catalog capri.ModelCatalog
	for _, patch := range patches {
		cfg := patch.Config
		switch patch.ID {
		case "acp", "agent-default-model":
			if !patch.Disabled && cfg.Provider != "" && cfg.Model != "" {
				catalog = dshSelection(object{"provider": cfg.Provider, "model": cfg.Model})
			}
		case "llm-pi-ai":
			if patch.Disabled {
				clear(byProvider)
				continue
			}
			for provider, entry := range cfg.Providers {
				if entry.Models == nil {
					continue
				}
				byProvider[provider] = nil
				for _, m := range entry.Models {
					if m.ID == "" {
						continue
					}
					id := dshSelection(object{"provider": provider, "model": m.ID}).CurrentModelID
					row := capri.CatalogModel{ModelID: id, Name: m.Name, ContextWindow: m.ContextWindow,
						SupportsImages: new(slices.Contains(m.Input, "image")), SupportsReasoning: new(len(m.Efforts) > 0)}
					if row.Name == "" {
						row.Name = m.ID
					}
					if len(m.Efforts) > 0 {
						options := []any{object{"value": "", "name": "Provider default"}}
						levels := slices.Sorted(maps.Keys(m.Efforts))
						order := []string{"off", "minimal", "low", "medium", "high", "xhigh", "max"}
						slices.SortStableFunc(levels, func(a, b string) int { return cmp.Compare(slices.Index(order, a), slices.Index(order, b)) })
						for _, value := range levels {
							options = append(options, object{"value": value, "name": value})
						}
						readDSHEfforts(&row, []any{object{"id": "reasoning_effort", "options": options}})
					}
					byProvider[provider] = append(byProvider[provider], row)
				}
			}
		}
	}
	for _, provider := range slices.Sorted(maps.Keys(byProvider)) {
		catalog.AvailableModels = append(catalog.AvailableModels, byProvider[provider]...)
	}
	for _, row := range catalog.AvailableModels {
		if row.SupportsImages != nil && *row.SupportsImages {
			catalog.SupportsImages = new(true)
		}
		if row.ModelID == catalog.CurrentModelID {
			catalog.ReasoningEffort = row.DefaultEffort
		}
	}
	// Draft images are still checked against the negotiated ACP capabilities at send.
	return catalog, nil
}

func (driver *Driver) dshModes(home string, modes capri.RuntimeModes) (capri.RuntimeModes, error) {
	for i, option := range modes.Options {
		if option.Value == "auto" {
			modes.Options[i].Description = "不限制文件访问，模型逐次审查工具调用，拒绝时请求人工审批"
		}
	}
	if permission := driver.env("DSH_PERMISSION_MODE"); permission != "" {
		modes.Permission = permission
	}
	modes.AgentPreset = "standard"
	modes.AgentPresets = []capri.AgentPresetOption{
		{ID: "standard", SupportsPlan: true},
		{ID: "chat"},
		{ID: "ptc", SupportsPlan: true},
		{ID: "minimal"},
		{ID: "cordis", SupportsPlan: true},
	}
	patches, err := dshPatches(home)
	if err != nil {
		return capri.RuntimeModes{}, err
	}
	for _, patch := range patches {
		cfg := patch.Config
		if patch.ID == "agent-preset-registry" {
			if cfg.Default != "" {
				modes.AgentPreset = cfg.Default
			}
			if cfg.SelectedDefault != "" {
				modes.AgentPreset = cfg.SelectedDefault
			}
		}
		if patch.Name == "@deepseek-ai/dsh-agent-preset" && cfg.ID != "" && !patch.Disabled {
			option := capri.AgentPresetOption{ID: cfg.ID, Name: cfg.Name, Description: cfg.Description}
			for _, plugin := range cfg.Plugins {
				if plugin.Name == "@deepseek-ai/dsh-plan-mode" {
					option.SupportsPlan = true
				}
			}
			addPreset(&modes, option)
		}
	}
	dir := filepath.Join(home, ".agent-presets")
	entries, _ := os.ReadDir(dir)
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, entry.Name(), "preset.yml"))
		var preset struct{ Name, Description string }
		if err != nil || yaml.Unmarshal(raw, &preset) != nil {
			continue
		}
		option := capri.AgentPresetOption{ID: entry.Name(), Name: preset.Name, Description: preset.Description,
			SupportsPlan: strings.Contains(string(raw), "@deepseek-ai/dsh-plan-mode")}
		addPreset(&modes, option)
	}
	for _, preset := range modes.AgentPresets {
		if preset.ID == modes.AgentPreset && !preset.SupportsPlan {
			modes.Plan = nil
		}
	}
	return modes, nil
}

func addPreset(modes *capri.RuntimeModes, option capri.AgentPresetOption) {
	if i := slices.IndexFunc(modes.AgentPresets, func(p capri.AgentPresetOption) bool { return p.ID == option.ID }); i >= 0 {
		modes.AgentPresets[i] = option
	} else {
		modes.AgentPresets = append(modes.AgentPresets, option)
	}
}
