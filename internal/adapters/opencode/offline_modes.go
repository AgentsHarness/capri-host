package opencode

import (
	"bytes"
	"cmp"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
	"gopkg.in/yaml.v3"
)

type offlineAgentSpec struct {
	ID          string
	Name        string
	Description string
	Mode        string
	Color       string
	Hidden      bool
	Disabled    bool
}

type offlineAgentPatch struct {
	Name        *string `json:"name" yaml:"name"`
	Description *string `json:"description" yaml:"description"`
	Mode        *string `json:"mode" yaml:"mode"`
	Color       *string `json:"color" yaml:"color"`
	Hidden      *bool   `json:"hidden" yaml:"hidden"`
	Disabled    *bool   `json:"disabled" yaml:"disabled"`
	Disable     *bool   `json:"disable" yaml:"disable"`
}

// stripJSONC removes // line comments, /* ... */ block comments, and trailing
// commas before } or ] while leaving string literals intact.
func stripJSONC(src []byte) []byte {
	var out bytes.Buffer
	out.Grow(len(src))
	inStr := false
	escaped := false
	for i := 0; i < len(src); i++ {
		c := src[i]
		if inStr {
			out.WriteByte(c)
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		if c == '"' {
			inStr = true
			out.WriteByte(c)
			continue
		}
		if c == '/' && i+1 < len(src) {
			if src[i+1] == '/' {
				i += 2
				for i < len(src) && src[i] != '\n' {
					i++
				}
				if i < len(src) {
					out.WriteByte('\n')
				}
				continue
			}
			if src[i+1] == '*' {
				i += 2
				for i+1 < len(src) && !(src[i] == '*' && src[i+1] == '/') {
					i++
				}
				i++
				continue
			}
		}
		out.WriteByte(c)
	}
	raw := out.Bytes()
	var clean bytes.Buffer
	clean.Grow(len(raw))
	inStr = false
	escaped = false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if inStr {
			clean.WriteByte(c)
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		if c == '"' {
			inStr = true
			clean.WriteByte(c)
			continue
		}
		if c == ',' {
			j := i + 1
			for j < len(raw) && (raw[j] == ' ' || raw[j] == '\t' || raw[j] == '\r' || raw[j] == '\n') {
				j++
			}
			if j < len(raw) && (raw[j] == '}' || raw[j] == ']') {
				continue
			}
		}
		clean.WriteByte(c)
	}
	return clean.Bytes()
}

func parseAgentMarkdown(data []byte) (offlineAgentPatch, bool) {
	trimmed := bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf})
	if !bytes.HasPrefix(trimmed, []byte("---")) {
		return offlineAgentPatch{}, false
	}
	rest := trimmed[3:]
	if len(rest) == 0 || (rest[0] != '\n' && rest[0] != '\r') {
		return offlineAgentPatch{}, false
	}
	if rest[0] == '\r' {
		rest = rest[1:]
	}
	if len(rest) == 0 || rest[0] != '\n' {
		return offlineAgentPatch{}, false
	}
	rest = rest[1:]

	lines := strings.Split(string(rest), "\n")
	end := -1
	for i, line := range lines {
		if strings.TrimSpace(line) == "---" {
			end = i
			break
		}
	}
	if end < 0 {
		return offlineAgentPatch{}, false
	}
	var patch offlineAgentPatch
	if err := yaml.Unmarshal([]byte(strings.Join(lines[:end], "\n")), &patch); err != nil {
		return offlineAgentPatch{}, false
	}
	return patch, true
}

func applyAgentPatch(agents map[string]offlineAgentSpec, id string, patch offlineAgentPatch) {
	id = strings.TrimSpace(id)
	if id == "" {
		return
	}
	spec, exists := agents[id]
	if !exists {
		spec = offlineAgentSpec{ID: id, Mode: "all"}
	}
	if patch.Name != nil && strings.TrimSpace(*patch.Name) != "" {
		spec.Name = strings.TrimSpace(*patch.Name)
	}
	if patch.Description != nil {
		spec.Description = strings.TrimSpace(*patch.Description)
	}
	if patch.Mode != nil && strings.TrimSpace(*patch.Mode) != "" {
		spec.Mode = strings.TrimSpace(*patch.Mode)
	}
	if patch.Color != nil {
		spec.Color = strings.TrimSpace(*patch.Color)
	}
	if patch.Hidden != nil {
		spec.Hidden = *patch.Hidden
	}
	if patch.Disabled != nil {
		spec.Disabled = *patch.Disabled
	} else if patch.Disable != nil {
		spec.Disabled = *patch.Disable
	}
	agents[id] = spec
}

func mergeConfigFile(path string, agents map[string]offlineAgentSpec, defaultAgent *string) {
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var doc struct {
		DefaultAgent string                       `json:"default_agent"`
		Agents       map[string]offlineAgentPatch `json:"agents"`
		Agent        map[string]offlineAgentPatch `json:"agent"`
	}
	if json.Unmarshal(stripJSONC(data), &doc) != nil {
		return
	}
	if strings.TrimSpace(doc.DefaultAgent) != "" {
		*defaultAgent = strings.TrimSpace(doc.DefaultAgent)
	}
	for id, patch := range doc.Agent {
		applyAgentPatch(agents, id, patch)
	}
	for id, patch := range doc.Agents {
		applyAgentPatch(agents, id, patch)
	}
}

func mergeAgentMarkdownDir(dir string, agents map[string]offlineAgentSpec) {
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return
	}
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if !strings.EqualFold(filepath.Ext(path), ".md") {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return nil
		}
		id := strings.TrimSuffix(filepath.ToSlash(rel), filepath.Ext(rel))
		if id == "" {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		if patch, ok := parseAgentMarkdown(data); ok {
			applyAgentPatch(agents, id, patch)
		} else {
			applyAgentPatch(agents, id, offlineAgentPatch{})
		}
		return nil
	})
}

func workspaceChain(cwd string) []string {
	if cwd == "" || !filepath.IsAbs(cwd) {
		return nil
	}
	clean := filepath.Clean(cwd)
	var chain []string
	cur := clean
	foundGit := false
	for {
		chain = append(chain, cur)
		if _, err := os.Stat(filepath.Join(cur, ".git")); err == nil {
			foundGit = true
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	if !foundGit {
		return []string{clean}
	}
	slices.Reverse(chain)
	return chain
}

func (d *Driver) readOfflineAgentPresets(cwd string) ([]capri.AgentPresetOption, string) {
	agents := map[string]offlineAgentSpec{
		"build": {
			ID:          "build",
			Name:        "Build",
			Description: "The default agent. Executes tools based on configured permissions.",
			Mode:        "primary",
		},
		"plan": {
			ID:          "plan",
			Name:        "Plan",
			Description: "Read-only agent for exploring the codebase and planning work before implementation.",
			Mode:        "primary",
		},
		"general":    {ID: "general", Name: "General", Mode: "subagent"},
		"explore":    {ID: "explore", Name: "Explore", Mode: "subagent"},
		"compaction": {ID: "compaction", Name: "Compaction", Mode: "primary", Hidden: true},
		"title":      {ID: "title", Name: "Title", Mode: "primary", Hidden: true},
		"summary":    {ID: "summary", Name: "Summary", Mode: "primary", Hidden: true},
	}
	var defaultAgent string

	// 1. Global config dirs (ascending precedence).
	cfgDirs := d.configDirs()
	slices.Reverse(cfgDirs)
	for _, dir := range cfgDirs {
		mergeConfigFile(filepath.Join(dir, "opencode.json"), agents, &defaultAgent)
		mergeConfigFile(filepath.Join(dir, "opencode.jsonc"), agents, &defaultAgent)
		mergeAgentMarkdownDir(filepath.Join(dir, "agent"), agents)
		mergeAgentMarkdownDir(filepath.Join(dir, "agents"), agents)
	}
	if home := strings.TrimSpace(d.env("HOME")); filepath.IsAbs(home) {
		mergeAgentMarkdownDir(filepath.Join(home, ".opencode", "agent"), agents)
		mergeAgentMarkdownDir(filepath.Join(home, ".opencode", "agents"), agents)
	} else if home, err := os.UserHomeDir(); err == nil && filepath.IsAbs(home) {
		mergeAgentMarkdownDir(filepath.Join(home, ".opencode", "agent"), agents)
		mergeAgentMarkdownDir(filepath.Join(home, ".opencode", "agents"), agents)
	}

	// 2. Workspace chain from git root down to cwd.
	for _, dir := range workspaceChain(cwd) {
		mergeConfigFile(filepath.Join(dir, "opencode.json"), agents, &defaultAgent)
		mergeConfigFile(filepath.Join(dir, "opencode.jsonc"), agents, &defaultAgent)
		mergeConfigFile(filepath.Join(dir, ".opencode", "opencode.json"), agents, &defaultAgent)
		mergeConfigFile(filepath.Join(dir, ".opencode", "opencode.jsonc"), agents, &defaultAgent)
		mergeAgentMarkdownDir(filepath.Join(dir, ".opencode", "agent"), agents)
		mergeAgentMarkdownDir(filepath.Join(dir, ".opencode", "agents"), agents)
	}

	var presets []capri.AgentPresetOption
	for _, a := range agents {
		if a.Hidden || a.Disabled || (a.Mode != "primary" && a.Mode != "all") {
			continue
		}
		presets = append(presets, capri.AgentPresetOption{
			ID:           a.ID,
			Name:         cmp.Or(a.Name, a.ID),
			Description:  a.Description,
			Color:        a.Color,
			SupportsPlan: false,
		})
	}
	if len(presets) == 0 {
		presets = defaultAgentPresets()
	}
	slices.SortStableFunc(presets, func(a, b capri.AgentPresetOption) int {
		if ra, rb := agentPresetRank(a.ID), agentPresetRank(b.ID); ra != rb {
			return cmp.Compare(ra, rb)
		}
		return cmp.Compare(a.ID, b.ID)
	})

	active := presets[0].ID
	if defaultAgent != "" && slices.ContainsFunc(presets, func(p capri.AgentPresetOption) bool { return p.ID == defaultAgent }) {
		active = defaultAgent
	} else if slices.ContainsFunc(presets, func(p capri.AgentPresetOption) bool { return p.ID == "build" }) {
		active = "build"
	}
	return presets, active
}
