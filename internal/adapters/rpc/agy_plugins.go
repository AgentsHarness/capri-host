package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

const (
	agyPluginRankBuiltin = 1
	agyPluginRankCLI     = 2
	agyPluginRankGlobal  = 3
	agyPluginRankProject = 4
)

var agyWorkspaceDotDirs = []string{".agents", ".agent", "_agents", "_agent"}

var agyPluginManifestPaths = []string{
	"plugin.json",
	filepath.Join(".antigravity-plugin", "plugin.json"),
	filepath.Join(".gemini-plugin", "plugin.json"),
}

var agyEmbeddedLocalPath = regexp.MustCompile(`(?i)(?:file://[^\s"'<>]+|(?:^|[\s(:=])(?:/(?:Users|home|var|tmp|private|etc|opt|usr|Volumes|mnt|root)/[^\s"'<>)]+|~/[^\s"'<>)]+|[a-z]:[\\/][^\s"'<>)]+))`)

type agyDiscoveredPlugin struct {
	name        string
	source      string
	enabled     bool
	description string
	version     string
	status      string
	rank        int
	dirName     string
	dirPath     string
}

type agyPluginManifest struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Version     string `json:"version"`
	Disabled    bool   `json:"disabled"`
}

type agyPluginsConfigFile struct {
	Inherits []agyPluginsConfigEntry `json:"inherits"`
	Entries  []agyPluginsConfigEntry `json:"entries"`
}

type agyPluginsConfigEntry struct {
	Path        string   `json:"path"`
	IncludeOnly []string `json:"include_only"`
	Exclude     []string `json:"exclude"`
}

func (d *Driver) agyPluginsList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	home, homeErr := d.agyHome()
	var cfgOverrides map[string]bool
	var localItems []agyDiscoveredPlugin
	localErr := homeErr
	if homeErr == nil {
		cfgOverrides = readAGYPluginConfigOverrides(filepath.Join(home, ".gemini", "config", "config.json"))
		localItems = discoverAGYLocalPlugins(home, src.Cwd, cfgOverrides)
	}

	var cliItems []agyDiscoveredPlugin
	var cliErr error
	if d.Bin != "" {
		runDir := home
		if src.Cwd != "" && filepath.IsAbs(src.Cwd) && isExistingDir(src.Cwd) {
			runDir = src.Cwd
		} else if homeErr != nil {
			runDir = ""
		}
		cliItems, cliErr = d.queryAGYCLIPlugins(ctx, runDir, cfgOverrides)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if localErr != nil && (d.Bin == "" || cliErr != nil) {
		if cliErr != nil {
			return nil, cliErr
		}
		return nil, localErr
	}

	merged := mergeAGYPlugins(localItems, cliItems)
	rows := make([]object, 0, len(merged))
	for _, item := range merged {
		rows = append(rows, object{
			"name":        stdio.RedactText(item.name),
			"source":      item.source,
			"enabled":     item.enabled,
			"description": stdio.RedactText(item.description),
			"version":     stdio.RedactText(item.version),
			"status":      item.status,
		})
	}
	slices.SortFunc(rows, func(a, b object) int {
		na, nb := stdio.Text(a["name"]), stdio.Text(b["name"])
		if diff := strings.Compare(strings.ToLower(na), strings.ToLower(nb)); diff != 0 {
			return diff
		}
		return strings.Compare(na, nb)
	})
	return rows, nil
}

func (d *Driver) queryAGYCLIPlugins(ctx context.Context, runDir string, cfgOverrides map[string]bool) ([]agyDiscoveredPlugin, error) {
	callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	bin := d.Executable()
	out, err := stdio.RunCommand(callCtx, bin, stdio.WithBinPath(bin, d.Env), runDir, "plugin", "list", "--json")
	if err != nil {
		return nil, agyError(err)
	}
	return parseAGYCLIPlugins(out, cfgOverrides)
}

func parseAGYCLIPlugins(raw any, cfgOverrides map[string]bool) ([]agyDiscoveredPlugin, error) {
	if text, ok := raw.(string); ok {
		trimmed := strings.TrimSpace(text)
		if trimmed == "" {
			return nil, errors.New("agy plugin list 未返回有效 JSON")
		}
		var decoded any
		if err := json.Unmarshal([]byte(trimmed), &decoded); err != nil {
			return nil, errors.New("agy plugin list 输出格式无效")
		}
		raw = decoded
	}

	var list []any
	switch v := raw.(type) {
	case []any:
		list = v
	case map[string]any:
		arr, ok := v["plugins"].([]any)
		if !ok {
			return nil, errors.New("agy plugin list 输出格式无效")
		}
		list = arr
	default:
		return nil, errors.New("agy plugin list 输出格式无效")
	}

	items := make([]agyDiscoveredPlugin, 0, len(list))
	for _, entry := range list {
		obj := stdio.Map(entry)
		if obj == nil {
			continue
		}
		name := strings.TrimSpace(stdio.Text(obj["name"]))
		id := strings.TrimSpace(stdio.Text(obj["id"]))
		if name == "" {
			name = id
		}
		if name == "" {
			continue
		}
		marketplace := strings.TrimSpace(stdio.Text(obj["marketplace"]))
		rawSource := strings.TrimSpace(stdio.Text(obj["source"]))
		rawStatus := strings.TrimSpace(stdio.Text(obj["status"]))

		enabled := true
		if flag, ok := obj["enabled"].(bool); ok {
			enabled = flag
		} else if disabled, ok := obj["disabled"].(bool); ok {
			enabled = !disabled
		} else if strings.EqualFold(rawStatus, "disabled") {
			enabled = false
		} else if ov, ok := cfgOverrides[name]; ok {
			enabled = ov
		} else if id != "" {
			if ov, ok := cfgOverrides[id]; ok {
				enabled = ov
			}
		}

		items = append(items, agyDiscoveredPlugin{
			name:        name,
			source:      agySanitizePluginSource(rawSource, marketplace),
			enabled:     enabled,
			description: strings.TrimSpace(stdio.Text(obj["description"])),
			version:     strings.TrimSpace(stdio.Text(obj["version"])),
			status:      agySanitizePluginStatus(rawStatus),
			rank:        agyPluginRankCLI,
		})
	}
	return items, nil
}

func discoverAGYLocalPlugins(home, cwd string, cfgOverrides map[string]bool) []agyDiscoveredPlugin {
	var out []agyDiscoveredPlugin
	var repoRoot string

	if cwd != "" && filepath.IsAbs(cwd) {
		walkDirs, foundRoot := agyWorkspaceDirs(cwd)
		repoRoot = foundRoot
		for _, dir := range walkDirs {
			for _, dot := range agyWorkspaceDotDirs {
				dotDir := filepath.Join(dir, dot)
				out = append(out, scanAGYPluginsDir(filepath.Join(dotDir, "plugins"), "project", agyPluginRankProject, cfgOverrides)...)
				out = append(out, loadAGYPluginsJSON(
					filepath.Join(dotDir, "plugins.json"),
					dir,
					repoRoot,
					home,
					"project",
					agyPluginRankProject,
					cfgOverrides,
					map[string]bool{},
					0,
				)...)
			}
		}
	}

	globalCfgDir := filepath.Join(home, ".gemini", "config")
	out = append(out, scanAGYPluginsDir(filepath.Join(globalCfgDir, "plugins"), "global", agyPluginRankGlobal, cfgOverrides)...)
	out = append(out, loadAGYPluginsJSON(
		filepath.Join(globalCfgDir, "plugins.json"),
		globalCfgDir,
		repoRoot,
		home,
		"global",
		agyPluginRankGlobal,
		cfgOverrides,
		map[string]bool{},
		0,
	)...)

	for _, builtinDir := range []string{
		filepath.Join(home, ".gemini", "antigravity-cli", "builtin", "plugins"),
		filepath.Join(home, ".gemini", "antigravity", "builtin", "plugins"),
	} {
		out = append(out, scanAGYPluginsDir(builtinDir, "builtin", agyPluginRankBuiltin, cfgOverrides)...)
	}
	return out
}

func agyWorkspaceDirs(cwd string) (dirs []string, repoRoot string) {
	cur := filepath.Clean(cwd)
	for range 64 {
		dirs = append(dirs, cur)
		if _, err := os.Stat(filepath.Join(cur, ".git")); err == nil {
			return dirs, cur
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return dirs, filepath.Clean(cwd)
}

func readAGYPluginConfigOverrides(path string) map[string]bool {
	data, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(data)) == "" {
		return nil
	}
	var doc struct {
		Plugins map[string]struct {
			Enabled *bool `json:"enabled"`
		} `json:"plugins"`
	}
	if json.Unmarshal(data, &doc) != nil || len(doc.Plugins) == 0 {
		return nil
	}
	out := make(map[string]bool, len(doc.Plugins))
	for name, entry := range doc.Plugins {
		if entry.Enabled != nil {
			out[name] = *entry.Enabled
		}
	}
	return out
}

func scanAGYPluginsDir(dir, source string, rank int, cfgOverrides map[string]bool) []agyDiscoveredPlugin {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var out []agyDiscoveredPlugin
	for _, entry := range entries {
		cand := filepath.Join(dir, entry.Name())
		if !isExistingDir(cand) {
			continue
		}
		if plugin, ok := loadAGYPluginDir(cand, source, rank, cfgOverrides); ok {
			out = append(out, plugin)
		}
	}
	return out
}

func loadAGYPluginDir(dir, source string, rank int, cfgOverrides map[string]bool) (agyDiscoveredPlugin, bool) {
	var manifestBytes []byte
	for _, rel := range agyPluginManifestPaths {
		p := filepath.Join(dir, rel)
		info, err := os.Stat(p)
		if err != nil || info.IsDir() {
			continue
		}
		data, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		manifestBytes = data
		break
	}
	if manifestBytes == nil {
		return agyDiscoveredPlugin{}, false
	}

	var manifest agyPluginManifest
	if strings.TrimSpace(string(manifestBytes)) != "" {
		if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
			return agyDiscoveredPlugin{}, false
		}
	}

	dirName := filepath.Base(dir)
	name := strings.TrimSpace(manifest.Name)
	if name == "" {
		name = dirName
	}
	enabled := !manifest.Disabled
	if ov, ok := cfgOverrides[dirName]; ok {
		enabled = ov
	}

	return agyDiscoveredPlugin{
		name:        name,
		source:      source,
		enabled:     enabled,
		description: strings.TrimSpace(manifest.Description),
		version:     strings.TrimSpace(manifest.Version),
		status:      "",
		rank:        rank,
		dirName:     dirName,
		dirPath:     filepath.Clean(dir),
	}, true
}

func loadAGYPluginsJSON(
	path, baseDir, repoRoot, home, source string,
	rank int,
	cfgOverrides map[string]bool,
	inStack map[string]bool,
	depth int,
) []agyDiscoveredPlugin {
	if depth > 16 {
		return nil
	}
	canon := agyCanonicalPath(path)
	if inStack[canon] {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(data)) == "" {
		return nil
	}
	var cfg agyPluginsConfigFile
	if json.Unmarshal(data, &cfg) != nil {
		return nil
	}

	inStack[canon] = true
	defer delete(inStack, canon)

	var out []agyDiscoveredPlugin
	for _, inh := range cfg.Inherits {
		inhPath := resolveAGYConfigPath(inh.Path, baseDir, repoRoot, home)
		if inhPath == "" {
			continue
		}
		inherited := loadAGYPluginsJSON(
			inhPath,
			filepath.Dir(inhPath),
			repoRoot,
			home,
			source,
			rank,
			cfgOverrides,
			inStack,
			depth+1,
		)
		for _, item := range inherited {
			if len(inh.IncludeOnly) > 0 && !agyMatchesPatterns(item.dirName, item.dirPath, inh.IncludeOnly) {
				continue
			}
			if agyMatchesPatterns(item.dirName, item.dirPath, inh.Exclude) {
				continue
			}
			out = append(out, item)
		}
	}

	for _, entry := range cfg.Entries {
		entryDir := resolveAGYConfigPath(entry.Path, baseDir, repoRoot, home)
		if entryDir == "" || !isExistingDir(entryDir) {
			continue
		}
		if len(entry.IncludeOnly) > 0 {
			for _, pat := range entry.IncludeOnly {
				if !validAGYEntryInclude(pat) {
					continue
				}
				cand := filepath.Join(entryDir, filepath.FromSlash(pat))
				if !pathWithinDir(entryDir, cand) || !isExistingDir(cand) {
					continue
				}
				plugin, ok := loadAGYPluginDir(cand, source, rank, cfgOverrides)
				if !ok || agyMatchesPatterns(plugin.dirName, plugin.dirPath, entry.Exclude) {
					continue
				}
				out = append(out, plugin)
			}
			continue
		}
		for _, plugin := range scanAGYPluginsDir(entryDir, source, rank, cfgOverrides) {
			if agyMatchesPatterns(plugin.dirName, plugin.dirPath, entry.Exclude) {
				continue
			}
			out = append(out, plugin)
		}
	}

	return out
}

func resolveAGYConfigPath(raw, baseDir, repoRoot, home string) string {
	p := strings.TrimSpace(raw)
	if p == "" {
		return ""
	}
	if p == "~" {
		return filepath.Clean(home)
	}
	if rest, ok := strings.CutPrefix(p, "~/"); ok {
		return filepath.Join(home, filepath.FromSlash(rest))
	}
	if filepath.IsAbs(p) {
		return filepath.Clean(p)
	}
	primary := filepath.Join(baseDir, filepath.FromSlash(p))
	if _, err := os.Stat(primary); err == nil {
		return filepath.Clean(primary)
	}
	if repoRoot != "" {
		fallback := filepath.Join(repoRoot, filepath.FromSlash(p))
		if _, err := os.Stat(fallback); err == nil {
			return filepath.Clean(fallback)
		}
	}
	return filepath.Clean(primary)
}

func validAGYEntryInclude(pat string) bool {
	if pat == "" || strings.HasPrefix(pat, "/") || strings.HasPrefix(pat, "\\") {
		return false
	}
	for seg := range strings.SplitSeq(filepath.ToSlash(pat), "/") {
		if seg == ".." || seg == "" {
			return false
		}
	}
	return true
}

func pathWithinDir(base, target string) bool {
	rel, err := filepath.Rel(filepath.Clean(base), filepath.Clean(target))
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

func agyMatchesPatterns(dirName, dirPath string, patterns []string) bool {
	slashPath := filepath.ToSlash(dirPath)
	for _, pat := range patterns {
		if pat == "" {
			continue
		}
		slashPat := filepath.ToSlash(pat)
		if strings.Contains(slashPat, "/") {
			if strings.HasSuffix(slashPath, slashPat) {
				return true
			}
			continue
		}
		if dirName == pat {
			return true
		}
	}
	return false
}

func agyCanonicalPath(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return filepath.Clean(resolved)
	}
	return filepath.Clean(path)
}

func isExistingDir(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func mergeAGYPlugins(groups ...[]agyDiscoveredPlugin) []agyDiscoveredPlugin {
	byName := make(map[string]agyDiscoveredPlugin)
	order := make([]string, 0)
	for _, group := range groups {
		for _, item := range group {
			key := strings.ToLower(strings.TrimSpace(item.name))
			if key == "" {
				continue
			}
			prev, exists := byName[key]
			if !exists {
				byName[key] = item
				order = append(order, key)
				continue
			}
			if item.rank > prev.rank {
				byName[key] = item
			}
		}
	}
	out := make([]agyDiscoveredPlugin, 0, len(order))
	for _, key := range order {
		out = append(out, byName[key])
	}
	return out
}

func isLocalFilesystemPath(value string) bool {
	s := strings.TrimSpace(value)
	if s == "" {
		return false
	}
	lower := strings.ToLower(s)
	if filepath.IsAbs(s) ||
		strings.HasPrefix(s, "/") ||
		strings.HasPrefix(s, "\\") ||
		strings.HasPrefix(s, "~/") ||
		strings.HasPrefix(s, `~\`) ||
		strings.HasPrefix(s, "./") ||
		strings.HasPrefix(s, `.\`) ||
		strings.HasPrefix(s, "../") ||
		strings.HasPrefix(s, `..\`) ||
		strings.HasPrefix(lower, "file://") ||
		strings.Contains(s, `\`) {
		return true
	}
	return len(s) >= 2 && ((s[0] >= 'A' && s[0] <= 'Z') || (s[0] >= 'a' && s[0] <= 'z')) && s[1] == ':'
}

func agySanitizePluginSource(source, marketplace string) string {
	s := strings.TrimSpace(source)
	m := strings.TrimSpace(marketplace)
	if s != "" && !isLocalFilesystemPath(s) {
		return stdio.RedactText(s)
	}
	if m != "" && !isLocalFilesystemPath(m) {
		return stdio.RedactText(m)
	}
	return "installed"
}

func agySanitizePluginStatus(status string) string {
	s := strings.TrimSpace(status)
	if s == "" || isLocalFilesystemPath(s) {
		return ""
	}
	s = agyEmbeddedLocalPath.ReplaceAllString(s, "")
	s = strings.TrimSpace(stdio.RedactText(s))
	return s
}

func validAGYPluginName(name string) bool {
	if !stdio.Positional(name) {
		return false
	}
	if strings.ContainsAny(name, `/\`) {
		return false
	}
	if strings.IndexFunc(name, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return false
	}
	if strings.Contains(name, "@") {
		if strings.Count(name, "@") != 1 {
			return false
		}
		plugin, marketplace, _ := strings.Cut(name, "@")
		if plugin == "" || marketplace == "" || strings.HasPrefix(marketplace, "-") {
			return false
		}
	}
	return true
}

func (d *Driver) agyPluginsManage(ctx context.Context, _ protocol.HistorySource, raw json.RawMessage) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var body object
	if len(raw) == 0 || json.Unmarshal(raw, &body) != nil {
		return nil, protocol.ErrInvalid
	}
	bin := d.Executable()
	if bin == "" {
		return nil, protocol.ErrUnsupported
	}
	if actionName(body) != "toggle" {
		return nil, protocol.ErrInvalid
	}
	name := stdio.Text(body["name"])
	if !validAGYPluginName(name) {
		return nil, protocol.ErrInvalid
	}
	enabled, ok := body["enabled"].(bool)
	if !ok {
		return nil, protocol.ErrInvalid
	}
	sub := "disable"
	if enabled {
		sub = "enable"
	}
	home, err := d.agyHome()
	if err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if _, err := stdio.RunCommand(callCtx, bin, stdio.WithBinPath(bin, d.Env), home, "plugin", sub, name); err != nil {
		return nil, agyError(err)
	}
	return object{"name": name, "enabled": enabled, "ok": true}, nil
}
