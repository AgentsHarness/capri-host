package grok

// Local ~/.grok inventory + config.toml reading. Everything here is
// read-only host-side disk access (never routed through the agent) with
// silent tolerance for missing/unreadable paths.

import (
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
)

// scanExtensions builds the local extension inventory:
// {hooks:[…], plugins:[…], skills:[…]}. Missing directories and
// unreadable files are skipped silently; the result never contains nil
// arrays (JSON null) — always at least an empty list.
func scanExtensions(home string) map[string]any {
	grokDir := filepath.Join(home, ".grok")
	return map[string]any{
		"hooks":   scanHooks(grokDir),
		"plugins": scanPlugins(grokDir),
		"skills":  scanSkills(grokDir),
	}
}

// scanHooks collects hooks from two sources:
//   - [hooks.<name>] sections of config.toml → {name, command?, enabled}
//   - ~/.grok/hooks/<name> directories (SKILL.md-style hook dirs) →
//     {name, source:"user-dir"}
//
// config.toml may have no hooks section and the hooks dir may not exist;
// both cases yield no entries.
func scanHooks(grokDir string) []map[string]any {
	out := make([]map[string]any, 0)
	sections := parseConfigTOML(filepath.Join(grokDir, "config.toml"))
	names := make([]string, 0, len(sections))
	for sec := range sections {
		const prefix = "hooks."
		if strings.HasPrefix(sec, prefix) && !strings.Contains(strings.TrimPrefix(sec, prefix), ".") {
			names = append(names, strings.TrimPrefix(sec, prefix))
		}
	}
	sort.Strings(names)
	for _, name := range names {
		kv := sections["hooks."+name]
		h := map[string]any{"name": name}
		if cmd, ok := kv["command"].(string); ok && cmd != "" {
			h["command"] = cmd
		}
		enabled := true // a configured hook is enabled unless disabled
		if e, ok := kv["enabled"].(bool); ok {
			enabled = e
		}
		h["enabled"] = enabled
		out = append(out, h)
	}
	for _, name := range listSubdirs(filepath.Join(grokDir, "hooks")) {
		out = append(out, map[string]any{"name": name, "source": "user-dir"})
	}
	return out
}

// scanPlugins lists ~/.grok/installed-plugins/* directories →
// {name, enabled:true, source:"installed"}. marketplace-cache is
// internal and intentionally not part of the inventory.
func scanPlugins(grokDir string) []map[string]any {
	out := make([]map[string]any, 0)
	for _, name := range listSubdirs(filepath.Join(grokDir, "installed-plugins")) {
		if name == "marketplace-cache" {
			continue // internal cache, not a user plugin
		}
		out = append(out, map[string]any{"name": name, "enabled": true, "source": "installed"})
	}
	return out
}

// scanSkills lists ~/.grok/skills/* (scope "user") and
// ~/.grok/bundled/skills/* (scope "bundled"). Each skill's name comes
// from the `name` field of its SKILL.md frontmatter when present, else
// the directory name.
func scanSkills(grokDir string) []map[string]any {
	out := make([]map[string]any, 0)
	for _, scope := range []struct{ dir, scope string }{
		{"skills", "user"},
		{"bundled/skills", "bundled"},
	} {
		base := filepath.Join(grokDir, scope.dir)
		for _, dir := range listSubdirs(base) {
			out = append(out, map[string]any{
				"name":  skillName(filepath.Join(base, dir)),
				"scope": scope.scope,
			})
		}
	}
	return out
}

// skillName returns the frontmatter `name` of dir/SKILL.md, falling back
// to the directory's base name when the file is missing or has no usable
// frontmatter name.
func skillName(dir string) string {
	if name, ok := frontmatterName(filepath.Join(dir, "SKILL.md")); ok && name != "" {
		return name
	}
	return filepath.Base(dir)
}

// frontmatterName extracts the `name` field from a `---`-delimited YAML
// frontmatter block at the top of a file. Hand-rolled on purpose: only
// the first `name:` line inside the block is considered; quotes are
// stripped; anything else is ignored.
func frontmatterName(path string) (string, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", false
	}
	lines := strings.Split(string(data), "\n")
	i := 0
	for i < len(lines) && strings.TrimSpace(lines[i]) != "---" {
		i++
	}
	if i >= len(lines) {
		return "", false
	}
	i++
	for i < len(lines) {
		line := strings.TrimSpace(lines[i])
		if line == "---" {
			return "", false // block closed before any name
		}
		if strings.HasPrefix(line, "name:") {
			v := strings.TrimSpace(strings.TrimPrefix(line, "name:"))
			if v == "" {
				return "", false
			}
			v = strings.Trim(v, `"'`)
			return v, true
		}
		i++
	}
	return "", false
}

// listSubdirs returns the sorted base names of the direct subdirectories
// of dir (dot-directories excluded). A missing or unreadable dir yields
// an empty list.
func listSubdirs(dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasPrefix(name, ".") {
			continue
		}
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Keep the scalar section shape used by the inventory and settings views.
// Parse real TOML before applying the settings filters: a commented table
// header or a dotted key can otherwise put secrets in the previous section.
func parseConfigTOML(path string) map[string]map[string]any {
	out := map[string]map[string]any{}
	var table map[string]any
	if _, err := toml.DecodeFile(path, &table); err != nil {
		return out
	}
	var walk func(toml.Key, map[string]any)
	walk = func(path toml.Key, rows map[string]any) {
		section := path.String()
		for name, value := range rows {
			switch value := value.(type) {
			case map[string]any:
				walk(append(path, name), value)
			case bool, string, int64, float64:
				if len(path) == 0 {
					continue
				}
				if out[section] == nil {
					out[section] = map[string]any{}
				}
				out[section][name] = value
			}
		}
	}
	walk(nil, table)
	return out
}
