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
			DisplayName string `yaml:"displayName"`
			Reasoning   string `yaml:"reasoning"`
			Models      []struct {
				ID            string
				Name          string
				Input         []string
				ContextWindow int64          `yaml:"contextWindow"`
				Efforts       map[string]any `yaml:"reasoningEfforts"`
			}
		}
	}
}

func dshPatchFiles(home string) []string {
	return []string{filepath.Join(home, "profiles", "acp", "cordis.patch.yml"), filepath.Join(home, "cordis.patch.yml")}
}

// dshPatchPaths feeds Driver.PreviewSources() for runtime preview cache
// invalidation. Include the ACP profile manifest (profiles/acp/package.json),
// which pins DSH's provider bundles and out-of-tree plugins (and is not
// rewritten on normal startup), so bundle changes and upgrades past
// pre-disambiguation dsh.json snapshots automatically bust stale cached catalogs.
func dshPatchPaths(home string) []string {
	return append(dshPatchFiles(home), filepath.Join(home, "profiles", "acp", "package.json"))
}

func dshPatches(home string) ([]dshPatch, error) {
	var patches []dshPatch
	for _, path := range dshPatchFiles(home) {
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
	providerNames := map[string]string{}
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
				clear(providerNames)
				continue
			}
			for provider, entry := range cfg.Providers {
				if entry.Models == nil {
					continue
				}
				byProvider[provider] = nil
				providerNames[provider] = dshProviderDisplayName(entry.DisplayName, provider)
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
						levels := slices.Sorted(maps.Keys(m.Efforts))
						order := []string{"off", "minimal", "low", "medium", "high", "xhigh", "max"}
						slices.SortStableFunc(levels, func(a, b string) int { return cmp.Compare(slices.Index(order, a), slices.Index(order, b)) })
						// Mirror dsh-llm-pi-ai's impliedReasoningLevel: when "off" or a
						// provider-level reasoning default is present, DSH ACP omits the
						// synthetic "Provider default" ("") choice.
						defaultEffort := ""
						if entry.Reasoning != "" && slices.Contains(levels, entry.Reasoning) {
							defaultEffort = entry.Reasoning
						} else if slices.Contains(levels, "off") {
							defaultEffort = "off"
						}
						var options []any
						if defaultEffort == "" {
							options = append(options, object{"value": "", "name": "Provider default"})
						}
						for _, value := range levels {
							label := value
							if len(label) > 0 {
								label = strings.ToUpper(label[:1]) + label[1:]
							}
							options = append(options, object{"value": value, "name": label})
						}
						readDSHEfforts(&row, []any{object{"id": "reasoning_effort", "options": options}})
						if defaultEffort != "" {
							row.DefaultEffort = defaultEffort
							for i := range row.EffortOptions {
								if row.EffortOptions[i].Value == defaultEffort {
									row.EffortOptions[i].Default = true
								}
							}
						}
					}
					byProvider[provider] = append(byProvider[provider], row)
				}
			}
		}
	}
	var groups []string
	for _, provider := range slices.Sorted(maps.Keys(byProvider)) {
		label := dshProviderDisplayName(providerNames[provider], provider)
		for _, row := range byProvider[provider] {
			catalog.AvailableModels = append(catalog.AvailableModels, row)
			groups = append(groups, label)
		}
	}
	disambiguateDSHModels(catalog.AvailableModels, groups)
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
