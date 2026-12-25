package rpc

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"gopkg.in/yaml.v3"
)

var agyCustDotDirs = []string{".agents", ".agent", "_agents", "_agent"}

const (
	agyCustMaxAncestors   = 64
	agyCustMaxConfigDepth = 16
	agyCustMaxConfigReads = 128
	agySkillMaxReadBytes    = 256 * 1024
	agySkillContentMaxBytes = 32 * 1024
	agySkillDescMaxRunes    = 512
	agyAgentMaxReadBytes    = 256 * 1024
	agyAgentBodyMaxBytes    = 32 * 1024
)

type agyCustJSONConfig struct {
	Inherits []agyCustPathEntry `json:"inherits"`
	Entries  []agyCustPathEntry `json:"entries"`
}

type agyCustPathEntry struct {
	Path        string   `json:"path"`
	IncludeOnly []string `json:"include_only"`
	Exclude     []string `json:"exclude"`
}

type agyCustUserConfig struct {
	Plugins map[string]struct {
		Enabled *bool `json:"enabled"`
	} `json:"plugins"`
}

type agyCustPluginManifest struct {
	Name     string `json:"name"`
	Disabled bool   `json:"disabled"`
}

type agyCustPlugin struct {
	dir      string
	dirName  string
	name     string
	disabled bool
}

type agySkillRecord struct {
	name        string
	scope       string
	description string
	content     string
}

type agyHookHandler struct {
	Type    string  `json:"type"`
	Command string  `json:"command"`
	Timeout float64 `json:"timeout"`
}

type agyHookMatcherGroup struct {
	Matcher string           `json:"matcher"`
	Hooks   []agyHookHandler `json:"hooks"`
}

type agyHookSpec struct {
	Enabled        *bool                 `json:"enabled"`
	SessionStart   []agyHookHandler      `json:"SessionStart"`
	PreToolUse     []agyHookMatcherGroup `json:"PreToolUse"`
	PostToolUse    []agyHookMatcherGroup `json:"PostToolUse"`
	PreInvocation  []agyHookHandler      `json:"PreInvocation"`
	PostInvocation []agyHookHandler      `json:"PostInvocation"`
	Stop           []agyHookHandler      `json:"Stop"`
}

func (d *Driver) agySkillsList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	home, err := d.agyHome()
	if err != nil {
		return nil, err
	}

	ancestors, repoRoot := agyCustWorkspaceAncestors(src.Cwd)
	seenNames := make(map[string]bool)
	seenDirs := make(map[string]bool)
	var skills []agySkillRecord

	addSkillDir := func(skillDir, scope string) {
		canon := agyCustCanonicalPath(skillDir)
		if seenDirs[canon] {
			return
		}
		seenDirs[canon] = true
		skill, ok := agySkillLoadDir(skillDir, scope)
		if !ok || seenNames[skill.name] {
			return
		}
		seenNames[skill.name] = true
		skills = append(skills, skill)
	}

	addSkillsUnder := func(rootDir, scope string) {
		for _, skillDir := range agyCustSubdirs(rootDir) {
			addSkillDir(skillDir, scope)
		}
	}

	addFromConfig := func(cfgPath, scope string) {
		for _, skillDir := range agyCustLoadConfigDirs(cfgPath, home, repoRoot) {
			addSkillDir(skillDir, scope)
		}
	}

	// 1. Workspace hierarchical walk (project scope).
	for _, ancestor := range ancestors {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, dot := range agyCustDotDirs {
			dotDir := filepath.Join(ancestor, dot)
			addSkillsUnder(filepath.Join(dotDir, "skills"), "project")
			addFromConfig(filepath.Join(dotDir, "skills.json"), "project")
		}
	}

	// 2. Global discovery (user scope).
	globalConfigDir := filepath.Join(home, ".gemini", "config")
	addSkillsUnder(filepath.Join(globalConfigDir, "skills"), "user")
	addFromConfig(filepath.Join(globalConfigDir, "skills.json"), "user")

	// 3. Enabled plugins' bundled skills (plugin scope).
	for _, plugin := range agyCustDiscoverPlugins(home, ancestors, repoRoot) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if plugin.disabled {
			continue
		}
		addSkillsUnder(filepath.Join(plugin.dir, "skills"), "plugin")
	}

	// 4. Built-in skills (bundled scope).
	addSkillsUnder(filepath.Join(home, ".gemini", "antigravity-cli", "builtin", "skills"), "bundled")
	addSkillsUnder(filepath.Join(home, ".gemini", "antigravity", "builtin", "skills"), "bundled")

	slices.SortFunc(skills, func(a, b agySkillRecord) int {
		if c := cmp.Compare(agySkillScopeRank(a.scope), agySkillScopeRank(b.scope)); c != 0 {
			return c
		}
		if c := strings.Compare(strings.ToLower(a.name), strings.ToLower(b.name)); c != 0 {
			return c
		}
		return strings.Compare(a.name, b.name)
	})

	rows := make([]object, 0, len(skills))
	for _, s := range skills {
		row := object{
			"name":        s.name,
			"source":      "skill",
			"scope":       s.scope,
			"description": s.description,
			"enabled":     true,
		}
		if s.content != "" {
			row["content"] = s.content
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (d *Driver) agyHooksList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	home, err := d.agyHome()
	if err != nil {
		return nil, err
	}

	ancestors, repoRoot := agyCustWorkspaceAncestors(src.Cwd)
	hooks := []object{}
	loadErrors := []string{}
	seenFiles := make(map[string]bool)

	loadHooksFile := func(path, source, pluginName string, pluginDisabled bool) {
		canon := agyCustCanonicalPath(path)
		if seenFiles[canon] {
			return
		}
		seenFiles[canon] = true
		parsed, loadErr := agyHookLoadFile(path, home, repoRoot, source, pluginName, pluginDisabled)
		if loadErr != "" {
			loadErrors = append(loadErrors, loadErr)
		}
		hooks = append(hooks, parsed...)
	}

	// 1. Workspace hierarchical walk (project hooks).
	for _, ancestor := range ancestors {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, dot := range agyCustDotDirs {
			loadHooksFile(filepath.Join(ancestor, dot, "hooks.json"), "project", "", false)
		}
	}

	// 2. Global hooks.
	loadHooksFile(filepath.Join(home, ".gemini", "config", "hooks.json"), "global", "", false)

	// 3. Plugin hooks (disabled plugins still list hooks with disabled: true).
	for _, plugin := range agyCustDiscoverPlugins(home, ancestors, repoRoot) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		loadHooksFile(filepath.Join(plugin.dir, "hooks.json"), "plugin", plugin.name, plugin.disabled)
	}

	return object{
		"hooks":      hooks,
		"loadErrors": loadErrors,
	}, nil
}

func agySkillScopeRank(scope string) int {
	switch scope {
	case "project":
		return 0
	case "user":
		return 1
	case "plugin":
		return 2
	case "bundled":
		return 3
	default:
		return 4
	}
}

func agyCustWorkspaceAncestors(cwd string) (ancestors []string, repoRoot string) {
	cwd = strings.TrimSpace(cwd)
	if cwd == "" || !filepath.IsAbs(cwd) {
		return nil, ""
	}
	cur := filepath.Clean(cwd)
	for range agyCustMaxAncestors {
		ancestors = append(ancestors, cur)
		if _, err := os.Stat(filepath.Join(cur, ".git")); err == nil {
			repoRoot = cur
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	if repoRoot == "" {
		repoRoot = filepath.Clean(cwd)
	}
	return ancestors, repoRoot
}

func agyCustCanonicalPath(path string) string {
	clean := filepath.Clean(path)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		return resolved
	}
	return clean
}

func agyCustIsDir(parent string, entry os.DirEntry) bool {
	if entry.IsDir() {
		return true
	}
	if entry.Type()&os.ModeSymlink != 0 {
		info, err := os.Stat(filepath.Join(parent, entry.Name()))
		return err == nil && info.IsDir()
	}
	return false
}

func agyCustSubdirs(root string) []string {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil
	}
	dirs := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") || !agyCustIsDir(root, entry) {
			continue
		}
		dirs = append(dirs, filepath.Join(root, name))
	}
	slices.Sort(dirs)
	return dirs
}

func agyCustConfigPrimaryBase(configPath string) string {
	dir := filepath.Dir(configPath)
	if slices.Contains(agyCustDotDirs, filepath.Base(dir)) {
		return filepath.Dir(dir)
	}
	return dir
}

func agyCustResolvePath(rawPath, home, primaryBase, fallbackBase string) string {
	p := strings.TrimSpace(rawPath)
	if p == "" {
		return ""
	}
	if p == "~" {
		if home == "" {
			return ""
		}
		return filepath.Clean(home)
	}
	if strings.HasPrefix(p, "~/") || strings.HasPrefix(p, `~\`) {
		if home == "" {
			return ""
		}
		return filepath.Clean(filepath.Join(home, filepath.FromSlash(strings.ReplaceAll(p[2:], `\`, "/"))))
	}
	if filepath.IsAbs(p) {
		return filepath.Clean(p)
	}
	rel := filepath.FromSlash(strings.ReplaceAll(p, `\`, "/"))
	if primaryBase != "" {
		candidate := filepath.Clean(filepath.Join(primaryBase, rel))
		if fallbackBase == "" || fallbackBase == primaryBase {
			return candidate
		}
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
		fallback := filepath.Clean(filepath.Join(fallbackBase, rel))
		if _, err := os.Stat(fallback); err == nil {
			return fallback
		}
		return candidate
	}
	if fallbackBase != "" {
		return filepath.Clean(filepath.Join(fallbackBase, rel))
	}
	return ""
}

func agyCustLoadConfigDirs(configPath, home, repoRoot string) []string {
	reads := 0
	inStack := make(map[string]bool)
	return agyCustWalkConfig(configPath, home, repoRoot, 0, &reads, inStack)
}

func agyCustWalkConfig(configPath, home, repoRoot string, depth int, reads *int, inStack map[string]bool) []string {
	if depth > agyCustMaxConfigDepth || *reads >= agyCustMaxConfigReads {
		return nil
	}
	canon := agyCustCanonicalPath(configPath)
	if inStack[canon] {
		return nil
	}
	data, err := os.ReadFile(configPath)
	if err != nil || strings.TrimSpace(string(data)) == "" {
		return nil
	}
	*reads++
	var cfg agyCustJSONConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil
	}

	inStack[canon] = true
	defer delete(inStack, canon)

	primaryBase := agyCustConfigPrimaryBase(configPath)
	var out []string

	// Local entries take precedence over inherited entries.
	for _, entry := range cfg.Entries {
		dir := agyCustResolvePath(entry.Path, home, primaryBase, repoRoot)
		if dir == "" {
			continue
		}
		out = append(out, agyCustScanConfigEntry(dir, entry)...)
	}

	for _, inh := range cfg.Inherits {
		childPath := agyCustResolvePath(inh.Path, home, primaryBase, repoRoot)
		if childPath == "" {
			continue
		}
		inherited := agyCustWalkConfig(childPath, home, repoRoot, depth+1, reads, inStack)
		for _, itemDir := range inherited {
			dirName := filepath.Base(itemDir)
			if len(inh.IncludeOnly) > 0 && !agyCustMatchesPathFilter(dirName, itemDir, inh.IncludeOnly) {
				continue
			}
			if agyCustMatchesPathFilter(dirName, itemDir, inh.Exclude) {
				continue
			}
			out = append(out, itemDir)
		}
	}

	return out
}

func agyCustScanConfigEntry(rootDir string, entry agyCustPathEntry) []string {
	var out []string
	if len(entry.IncludeOnly) == 0 {
		for _, itemDir := range agyCustSubdirs(rootDir) {
			if agyCustMatchesPathFilter(filepath.Base(itemDir), itemDir, entry.Exclude) {
				continue
			}
			out = append(out, itemDir)
		}
		return out
	}

	seen := make(map[string]bool)
	for _, rawPat := range entry.IncludeOnly {
		pat := strings.ReplaceAll(rawPat, `\`, "/")
		pat = strings.TrimSuffix(pat, "/")
		if pat == "" || strings.HasPrefix(pat, "/") || agyCustHasParentSegment(pat) {
			continue
		}
		itemDir := filepath.Clean(filepath.Join(rootDir, filepath.FromSlash(pat)))
		info, err := os.Stat(itemDir)
		if err != nil || !info.IsDir() {
			continue
		}
		canon := agyCustCanonicalPath(itemDir)
		if seen[canon] {
			continue
		}
		seen[canon] = true
		if agyCustMatchesPathFilter(filepath.Base(itemDir), itemDir, entry.Exclude) {
			continue
		}
		out = append(out, itemDir)
	}
	return out
}

func agyCustHasParentSegment(slashPath string) bool {
	for part := range strings.SplitSeq(slashPath, "/") {
		if part == ".." {
			return true
		}
	}
	return false
}

func agyCustMatchesPathFilter(dirName, itemDir string, patterns []string) bool {
	if len(patterns) == 0 {
		return false
	}
	slashPath := filepath.ToSlash(filepath.Clean(itemDir))
	for _, rawPat := range patterns {
		if rawPat == "" {
			continue
		}
		pat := strings.ReplaceAll(rawPat, `\`, "/")
		if pat != "/" {
			pat = strings.TrimSuffix(pat, "/")
		}
		if pat == "" {
			continue
		}
		if !strings.Contains(pat, "/") {
			if dirName == pat {
				return true
			}
			continue
		}
		if strings.HasSuffix(slashPath, pat) {
			return true
		}
	}
	return false
}

func agyCustLoadUserConfig(home string) agyCustUserConfig {
	data, err := os.ReadFile(filepath.Join(home, ".gemini", "config", "config.json"))
	if err != nil || strings.TrimSpace(string(data)) == "" {
		return agyCustUserConfig{}
	}
	var cfg agyCustUserConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return agyCustUserConfig{}
	}
	return cfg
}

func agyCustReadPluginManifest(pluginDir string) agyCustPluginManifest {
	candidates := []string{
		filepath.Join(pluginDir, "plugin.json"),
		filepath.Join(pluginDir, ".antigravity-plugin", "plugin.json"),
		filepath.Join(pluginDir, ".gemini-plugin", "plugin.json"),
	}
	for _, path := range candidates {
		data, err := os.ReadFile(path)
		if err != nil || strings.TrimSpace(string(data)) == "" {
			continue
		}
		var manifest agyCustPluginManifest
		if err := json.Unmarshal(data, &manifest); err == nil {
			return manifest
		}
	}
	return agyCustPluginManifest{}
}

func agyCustDiscoverPlugins(home string, ancestors []string, repoRoot string) []agyCustPlugin {
	userCfg := agyCustLoadUserConfig(home)
	seenPaths := make(map[string]bool)
	seenDirNames := make(map[string]bool)
	var plugins []agyCustPlugin

	addPluginDir := func(pluginDir string) {
		canon := agyCustCanonicalPath(pluginDir)
		dirName := filepath.Base(pluginDir)
		if dirName == "" || dirName == "." || dirName == string(filepath.Separator) {
			return
		}
		if seenPaths[canon] || seenDirNames[dirName] {
			return
		}
		seenPaths[canon] = true
		seenDirNames[dirName] = true

		manifest := agyCustReadPluginManifest(pluginDir)
		name := strings.TrimSpace(manifest.Name)
		if name == "" || strings.ContainsAny(name, "/\\\r\n\x00") {
			name = dirName
		}

		disabled := manifest.Disabled
		if override, ok := userCfg.Plugins[dirName]; ok && override.Enabled != nil {
			disabled = !*override.Enabled
		}

		plugins = append(plugins, agyCustPlugin{
			dir:      pluginDir,
			dirName:  dirName,
			name:     name,
			disabled: disabled,
		})
	}

	addPluginsUnder := func(rootDir string) {
		for _, pluginDir := range agyCustSubdirs(rootDir) {
			addPluginDir(pluginDir)
		}
	}

	addPluginsFromConfig := func(cfgPath string) {
		for _, pluginDir := range agyCustLoadConfigDirs(cfgPath, home, repoRoot) {
			addPluginDir(pluginDir)
		}
	}

	// 1. Workspace dot-dirs.
	for _, ancestor := range ancestors {
		for _, dot := range agyCustDotDirs {
			dotDir := filepath.Join(ancestor, dot)
			addPluginsUnder(filepath.Join(dotDir, "plugins"))
			addPluginsFromConfig(filepath.Join(dotDir, "plugins.json"))
		}
	}

	// 2. Global plugins.
	globalConfigDir := filepath.Join(home, ".gemini", "config")
	addPluginsUnder(filepath.Join(globalConfigDir, "plugins"))
	addPluginsFromConfig(filepath.Join(globalConfigDir, "plugins.json"))

	// 3. Built-in plugins (antigravity-cli takes precedence over antigravity).
	addPluginsUnder(filepath.Join(home, ".gemini", "antigravity-cli", "builtin", "plugins"))
	addPluginsUnder(filepath.Join(home, ".gemini", "antigravity", "builtin", "plugins"))

	return plugins
}

func agySkillLoadDir(skillDir, scope string) (agySkillRecord, bool) {
	skillPath := filepath.Join(skillDir, "SKILL.md")
	f, err := os.Open(skillPath)
	if err != nil {
		return agySkillRecord{}, false
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, agySkillMaxReadBytes))
	if err != nil {
		return agySkillRecord{}, false
	}
	name, desc := agySkillParseFrontmatter(string(raw))
	if name == "" {
		name = filepath.Base(skillDir)
	}
	if !agySkillValidToken(name) {
		return agySkillRecord{}, false
	}
	content := agyTruncateUTF8(stdio.RedactText(string(raw)), agySkillContentMaxBytes)
	return agySkillRecord{
		name:        name,
		scope:       scope,
		description: agySkillClipDescription(desc),
		content:     content,
	}, true
}

func agyTruncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func agySkillValidToken(name string) bool {
	if name == "" || strings.ContainsAny(name, "/\\") {
		return false
	}
	return strings.IndexFunc(name, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) < 0
}

func agySkillClipDescription(desc string) string {
	desc = strings.TrimSpace(desc)
	if desc == "" {
		return ""
	}
	runes := []rune(desc)
	if len(runes) <= agySkillDescMaxRunes {
		return desc
	}
	return strings.TrimRightFunc(string(runes[:agySkillDescMaxRunes-1]), unicode.IsSpace) + "…"
}

func agySkillExtractFrontmatter(text string) (string, bool) {
	text = strings.TrimPrefix(text, "\uFEFF")
	text = strings.ReplaceAll(text, "\r\n", "\n")
	text = strings.TrimLeft(text, "\n")
	lines := strings.Split(text, "\n")
	if len(lines) < 2 || strings.TrimSpace(lines[0]) != "---" {
		return "", false
	}
	for i := 1; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed == "---" || trimmed == "..." {
			return strings.Join(lines[1:i], "\n"), true
		}
	}
	return "", false
}

func agySkillParseFrontmatter(text string) (name, description string) {
	yamlText, ok := agySkillExtractFrontmatter(text)
	if !ok {
		return "", ""
	}
	var front struct {
		Name        string `yaml:"name"`
		Description string `yaml:"description"`
	}
	if err := yaml.Unmarshal([]byte(yamlText), &front); err == nil {
		return strings.TrimSpace(front.Name), strings.TrimSpace(front.Description)
	}
	return agySkillParseLooseFrontmatter(yamlText)
}

// agySkillParseLooseFrontmatter recovers name/description when hand-written
// YAML frontmatter contains unquoted colons or minor syntax issues.
func agySkillParseLooseFrontmatter(yamlText string) (name, description string) {
	lines := strings.Split(yamlText, "\n")
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		if len(line) == 0 || line[0] == ' ' || line[0] == '\t' || strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		if key != "name" && key != "description" {
			continue
		}
		val = strings.TrimSpace(val)
		parsed := ""
		switch val {
		case ">", ">-", ">+", "|", "|-", "|+":
			literal := strings.HasPrefix(val, "|")
			var block []string
			minIndent := -1
			for j := i + 1; j < len(lines); j++ {
				next := lines[j]
				if strings.TrimSpace(next) == "" {
					block = append(block, "")
					i = j
					continue
				}
				indent := len(next) - len(strings.TrimLeft(next, " "))
				if indent == 0 {
					break
				}
				if minIndent < 0 || indent < minIndent {
					minIndent = indent
				}
				block = append(block, next)
				i = j
			}
			for k, b := range block {
				if minIndent > 0 && len(b) >= minIndent {
					block[k] = b[minIndent:]
				} else {
					block[k] = strings.TrimLeft(b, " ")
				}
			}
			if literal {
				parsed = strings.TrimSpace(strings.Join(block, "\n"))
			} else {
				var parts []string
				for _, b := range block {
					if t := strings.TrimSpace(b); t != "" {
						parts = append(parts, t)
					}
				}
				parsed = strings.Join(parts, " ")
			}
		default:
			parsed = agySkillUnquoteScalar(val)
		}
		if key == "name" {
			name = strings.TrimSpace(parsed)
		} else {
			description = strings.TrimSpace(parsed)
		}
	}
	return name, description
}

func agySkillUnquoteScalar(val string) string {
	if len(val) >= 2 {
		if val[0] == '"' && val[len(val)-1] == '"' {
			if unquoted, err := agySkillUnquoteDouble(val); err == nil {
				return unquoted
			}
			return val[1 : len(val)-1]
		}
		if val[0] == '\'' && val[len(val)-1] == '\'' {
			return strings.ReplaceAll(val[1:len(val)-1], "''", "'")
		}
	}
	return val
}

func agySkillUnquoteDouble(val string) (string, error) {
	var s string
	if err := json.Unmarshal([]byte(val), &s); err != nil {
		return "", err
	}
	return s, nil
}

func agyCustDisplayPath(path, home, repoRoot string) string {
	clean := filepath.Clean(path)
	if home != "" {
		cleanHome := filepath.Clean(home)
		if rel, err := filepath.Rel(cleanHome, clean); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return "~/" + filepath.ToSlash(rel)
		}
	}
	if repoRoot != "" {
		cleanRoot := filepath.Clean(repoRoot)
		if rel, err := filepath.Rel(cleanRoot, clean); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return filepath.ToSlash(rel)
		}
	}
	return filepath.ToSlash(filepath.Join(filepath.Base(filepath.Dir(clean)), filepath.Base(clean)))
}

func agyHookLoadFile(path, home, repoRoot, source, pluginName string, pluginDisabled bool) ([]object, string) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ""
	}
	displayPath := agyCustDisplayPath(path, home, repoRoot)
	if err != nil {
		var pe *os.PathError
		if errors.As(err, &pe) && pe.Err != nil {
			err = pe.Err
		}
		return nil, stdio.RedactText(fmt.Sprintf("无法读取 %s: %v", displayPath, err))
	}
	if strings.TrimSpace(string(data)) == "" {
		return nil, ""
	}
	var specs map[string]agyHookSpec
	if err := json.Unmarshal(data, &specs); err != nil {
		return nil, stdio.RedactText(fmt.Sprintf("无法解析 %s: %v", displayPath, err))
	}

	var rows []object
	appendHandler := func(fullName, event, matcher string, disabled bool, handler agyHookHandler) {
		handlerType := strings.TrimSpace(handler.Type)
		command := stdio.RedactText(strings.TrimSpace(handler.Command))
		if handlerType == "" && command == "" {
			return
		}
		if handlerType == "" {
			handlerType = "command"
		}
		row := object{
			"name":        fullName,
			"event":       event,
			"handlerType": handlerType,
			"command":     command,
			"source":      source,
			"disabled":    disabled,
			"canToggle":   source == "project" || source == "global",
		}
		if matcher = strings.TrimSpace(matcher); matcher != "" {
			row["matcher"] = matcher
		}
		if source == "plugin" && pluginName != "" {
			row["pluginId"] = pluginName
		}
		if handler.Timeout > 0 {
			row["timeoutMs"] = int64(math.Round(handler.Timeout * 1000))
		}
		rows = append(rows, row)
	}

	for _, hookName := range slices.Sorted(maps.Keys(specs)) {
		trimmedName := strings.TrimSpace(hookName)
		if trimmedName == "" {
			continue
		}
		spec := specs[hookName]
		disabled := pluginDisabled || (spec.Enabled != nil && !*spec.Enabled)

		fullName := ""
		switch source {
		case "project":
			fullName = "project/" + trimmedName
		case "global":
			fullName = "global/" + trimmedName
		case "plugin":
			fullName = "plugin/" + pluginName + "/" + trimmedName
		default:
			fullName = trimmedName
		}

		for _, h := range spec.SessionStart {
			appendHandler(fullName, "SessionStart", "", disabled, h)
		}
		for _, group := range spec.PreToolUse {
			for _, h := range group.Hooks {
				appendHandler(fullName, "PreToolUse", group.Matcher, disabled, h)
			}
		}
		for _, group := range spec.PostToolUse {
			for _, h := range group.Hooks {
				appendHandler(fullName, "PostToolUse", group.Matcher, disabled, h)
			}
		}
		for _, h := range spec.PreInvocation {
			appendHandler(fullName, "PreInvocation", "", disabled, h)
		}
		for _, h := range spec.PostInvocation {
			appendHandler(fullName, "PostInvocation", "", disabled, h)
		}
		for _, h := range spec.Stop {
			appendHandler(fullName, "Stop", "", disabled, h)
		}
	}

	return rows, ""
}

func (d *Driver) agyHooksManage(ctx context.Context, src protocol.HistorySource, raw json.RawMessage) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var body object
	if len(raw) == 0 || json.Unmarshal(raw, &body) != nil {
		return nil, protocol.ErrInvalid
	}
	action := actionName(body)
	if action == "reload" {
		return object{"ok": true, "reloaded": true}, nil
	}
	if action != "toggle" {
		return nil, protocol.ErrInvalid
	}
	fullName := strings.TrimSpace(stdio.Text(body["name"]))
	enabled, ok := body["enabled"].(bool)
	if fullName == "" || !ok {
		return nil, protocol.ErrInvalid
	}
	if strings.HasPrefix(fullName, "plugin/") {
		return nil, protocol.ErrUnsupported
	}
	home, err := d.agyHome()
	if err != nil {
		return nil, err
	}
	var targetPath, hookKey string
	switch {
	case strings.HasPrefix(fullName, "global/"):
		hookKey = strings.TrimPrefix(fullName, "global/")
		targetPath = filepath.Join(home, ".gemini", "config", "hooks.json")
	case strings.HasPrefix(fullName, "project/"):
		hookKey = strings.TrimPrefix(fullName, "project/")
		ancestors, _ := agyCustWorkspaceAncestors(src.Cwd)
		for _, ancestor := range ancestors {
			for _, dot := range agyCustDotDirs {
				candidate := filepath.Join(ancestor, dot, "hooks.json")
				if agyHookFileContainsKey(candidate, hookKey) {
					targetPath = candidate
					break
				}
			}
			if targetPath != "" {
				break
			}
		}
		if targetPath == "" {
			return nil, protocol.ErrNotFound
		}
	default:
		return nil, protocol.ErrInvalid
	}
	if hookKey == "" {
		return nil, protocol.ErrInvalid
	}
	if err := agyHookSetEnabled(targetPath, hookKey, enabled); err != nil {
		return nil, err
	}
	return object{"ok": true, "name": fullName, "enabled": enabled}, nil
}

func agyHookFileContainsKey(path, key string) bool {
	data, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(data)) == "" {
		return false
	}
	var raw map[string]json.RawMessage
	if json.Unmarshal(data, &raw) != nil {
		return false
	}
	for k := range raw {
		if strings.TrimSpace(k) == key {
			return true
		}
	}
	return false
}

func agyHookSetEnabled(path, hookKey string, enabled bool) error {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return protocol.ErrNotFound
		}
		return err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var specs map[string]json.RawMessage
	if err := json.Unmarshal(data, &specs); err != nil {
		return fmt.Errorf("无法解析 hooks.json: %w", err)
	}
	foundKey := ""
	for k := range specs {
		if strings.TrimSpace(k) == hookKey {
			foundKey = k
			break
		}
	}
	if foundKey == "" {
		return protocol.ErrNotFound
	}
	var entry map[string]any
	if err := json.Unmarshal(specs[foundKey], &entry); err != nil || entry == nil {
		return fmt.Errorf("无法解析 hook 条目 %s", hookKey)
	}
	entry["enabled"] = enabled
	encodedEntry, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	specs[foundKey] = encodedEntry
	encoded, err := json.MarshalIndent(specs, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".hooks-*.json.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(info.Mode().Perm()); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpPath, path)
}

func (d *Driver) agyAgentsList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	home, err := d.agyHome()
	if err != nil {
		return nil, err
	}
	ancestors, repoRoot := agyCustWorkspaceAncestors(src.Cwd)
	seenPaths := make(map[string]bool)
	seenNames := make(map[string]bool)
	rows := []object{}

	addFile := func(filePath, scope string) {
		if !strings.EqualFold(filepath.Ext(filePath), ".md") {
			return
		}
		canon := agyCustCanonicalPath(filePath)
		if seenPaths[canon] {
			return
		}
		seenPaths[canon] = true
		row, ok := agyLoadAgentFile(filePath, home, repoRoot, scope)
		if !ok {
			return
		}
		key := strings.ToLower(stdio.Text(row["name"]))
		if seenNames[key] {
			return
		}
		seenNames[key] = true
		rows = append(rows, row)
	}

	addDir := func(dir, scope string) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return
		}
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".") || entry.IsDir() {
				continue
			}
			names = append(names, entry.Name())
		}
		slices.Sort(names)
		for _, name := range names {
			addFile(filepath.Join(dir, name), scope)
		}
	}

	addFromConfig := func(cfgPath, scope string) {
		reads := 0
		inStack := make(map[string]bool)
		for _, p := range agyCustWalkAgentConfig(cfgPath, home, repoRoot, 0, &reads, inStack) {
			info, err := os.Stat(p)
			if err != nil {
				continue
			}
			if info.IsDir() {
				addDir(p, scope)
			} else {
				addFile(p, scope)
			}
		}
	}

	for _, ancestor := range ancestors {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, dot := range agyCustDotDirs {
			dotDir := filepath.Join(ancestor, dot)
			addDir(filepath.Join(dotDir, "agents"), "project")
			addFromConfig(filepath.Join(dotDir, "agents.json"), "project")
		}
	}
	globalConfigDir := filepath.Join(home, ".gemini", "config")
	addDir(filepath.Join(globalConfigDir, "agents"), "user")
	addFromConfig(filepath.Join(globalConfigDir, "agents.json"), "user")

	for _, plugin := range agyCustDiscoverPlugins(home, ancestors, repoRoot) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if plugin.disabled {
			continue
		}
		addDir(filepath.Join(plugin.dir, "agents"), "plugin")
		addFromConfig(filepath.Join(plugin.dir, "agents.json"), "plugin")
	}

	addDir(filepath.Join(home, ".gemini", "antigravity-cli", "builtin", "agents"), "bundled")
	addDir(filepath.Join(home, ".gemini", "antigravity", "builtin", "agents"), "bundled")

	return rows, nil
}

func agyCustWalkAgentConfig(configPath, home, repoRoot string, depth int, reads *int, inStack map[string]bool) []string {
	if depth > agyCustMaxConfigDepth || *reads >= agyCustMaxConfigReads {
		return nil
	}
	canon := agyCustCanonicalPath(configPath)
	if inStack[canon] {
		return nil
	}
	data, err := os.ReadFile(configPath)
	if err != nil || strings.TrimSpace(string(data)) == "" {
		return nil
	}
	*reads++
	var cfg agyCustJSONConfig
	if json.Unmarshal(data, &cfg) != nil {
		return nil
	}
	inStack[canon] = true
	defer delete(inStack, canon)
	primaryBase := agyCustConfigPrimaryBase(configPath)
	var out []string
	for _, entry := range cfg.Entries {
		target := agyCustResolvePath(entry.Path, home, primaryBase, repoRoot)
		if target == "" {
			continue
		}
		info, err := os.Stat(target)
		if err != nil {
			continue
		}
		if !info.IsDir() {
			if len(entry.IncludeOnly) > 0 && !agyCustMatchesPathFilter(filepath.Base(target), target, entry.IncludeOnly) {
				continue
			}
			if agyCustMatchesPathFilter(filepath.Base(target), target, entry.Exclude) {
				continue
			}
			out = append(out, target)
			continue
		}
		dirEntries, err := os.ReadDir(target)
		if err != nil {
			continue
		}
		for _, de := range dirEntries {
			if strings.HasPrefix(de.Name(), ".") || de.IsDir() {
				continue
			}
			full := filepath.Join(target, de.Name())
			stem := strings.TrimSuffix(de.Name(), filepath.Ext(de.Name()))
			if len(entry.IncludeOnly) > 0 &&
				!agyCustMatchesPathFilter(de.Name(), full, entry.IncludeOnly) &&
				!agyCustMatchesPathFilter(stem, full, entry.IncludeOnly) {
				continue
			}
			if agyCustMatchesPathFilter(de.Name(), full, entry.Exclude) ||
				agyCustMatchesPathFilter(stem, full, entry.Exclude) {
				continue
			}
			out = append(out, full)
		}
	}
	for _, inh := range cfg.Inherits {
		childPath := agyCustResolvePath(inh.Path, home, primaryBase, repoRoot)
		if childPath == "" {
			continue
		}
		for _, p := range agyCustWalkAgentConfig(childPath, home, repoRoot, depth+1, reads, inStack) {
			name := filepath.Base(p)
			stem := strings.TrimSuffix(name, filepath.Ext(name))
			if len(inh.IncludeOnly) > 0 &&
				!agyCustMatchesPathFilter(name, p, inh.IncludeOnly) &&
				!agyCustMatchesPathFilter(stem, p, inh.IncludeOnly) {
				continue
			}
			if agyCustMatchesPathFilter(name, p, inh.Exclude) ||
				agyCustMatchesPathFilter(stem, p, inh.Exclude) {
				continue
			}
			out = append(out, p)
		}
	}
	return out
}

func agyLoadAgentFile(filePath, home, repoRoot, scope string) (object, bool) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, agyAgentMaxReadBytes))
	if err != nil {
		return nil, false
	}
	text := strings.ReplaceAll(strings.TrimPrefix(string(raw), "\uFEFF"), "\r\n", "\n")
	var front struct {
		Name            string   `yaml:"name"`
		Description     string   `yaml:"description"`
		Model           string   `yaml:"model"`
		Effort          string   `yaml:"effort"`
		Tools           []string `yaml:"tools"`
		DisallowedTools []string `yaml:"disallowedTools"`
		DisallowedSnake []string `yaml:"disallowed_tools"`
		Skills          []string `yaml:"skills"`
	}
	body := text
	if yamlText, ok := agySkillExtractFrontmatter(text); ok {
		_ = yaml.Unmarshal([]byte(yamlText), &front)
		trimmed := strings.TrimLeft(text, "\n")
		lines := strings.Split(trimmed, "\n")
		for i := 1; i < len(lines); i++ {
			t := strings.TrimSpace(lines[i])
			if t == "---" || t == "..." {
				body = strings.Join(lines[i+1:], "\n")
				break
			}
		}
	}
	name := strings.TrimSpace(front.Name)
	if name == "" {
		name = strings.TrimSuffix(filepath.Base(filePath), filepath.Ext(filePath))
	}
	if name == "" {
		return nil, false
	}
	disallowed := append(slices.Clone(front.DisallowedTools), front.DisallowedSnake...)
	redactedBody := stdio.RedactText(strings.TrimSpace(body))
	truncated := len(redactedBody) > agyAgentBodyMaxBytes
	if truncated {
		redactedBody = agyTruncateUTF8(redactedBody, agyAgentBodyMaxBytes)
	}
	row := object{
		"name":            name,
		"scope":           scope,
		"description":     stdio.RedactText(agySkillClipDescription(front.Description)),
		"enabled":         true,
		"builtin":         scope == "bundled",
		"isDefault":       false,
		"model":           strings.TrimSpace(front.Model),
		"tools":           nonNilStrings(front.Tools),
		"toolsDeclared":   len(front.Tools) > 0,
		"disallowedTools": nonNilStrings(disallowed),
		"skills":          nonNilStrings(front.Skills),
		"promptMode":      "",
		"path":            agyCustDisplayPath(filePath, home, repoRoot),
	}
	if effort := strings.TrimSpace(front.Effort); effort != "" {
		row["effort"] = effort
	}
	if redactedBody != "" {
		row["promptBody"] = redactedBody
		row["promptTruncated"] = truncated
	}
	return row, true
}

func nonNilStrings(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

func (d *Driver) agySettingsRead(ctx context.Context, _ protocol.HistorySource, _ json.RawMessage) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	home, err := d.agyHome()
	if err != nil {
		return nil, err
	}
	const sourceLabel = "~/.gemini/config/config.json"
	cfgPath := filepath.Join(home, ".gemini", "config", "config.json")
	data, err := os.ReadFile(cfgPath)
	if errors.Is(err, os.ErrNotExist) || len(strings.TrimSpace(string(data))) == 0 {
		return object{"readonly": true, "source": sourceLabel, "sections": []object{}}, nil
	}
	if err != nil {
		return nil, err
	}
	var parsed struct {
		UserSettings map[string]any `json:"userSettings"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		return nil, fmt.Errorf("无法解析 %s: %w", sourceLabel, err)
	}
	if len(parsed.UserSettings) == 0 {
		return object{"readonly": true, "source": sourceLabel, "sections": []object{}}, nil
	}
	type settingDef struct {
		key   string
		label string
	}
	permDefs := []settingDef{
		{key: "permissionPreset", label: "权限预设"},
		{key: "autoExecutionPolicy", label: "自动执行策略"},
		{key: "nonWorkspaceFileAccessPolicy", label: "工作区外文件访问"},
		{key: "enableTerminalSandbox", label: "终端沙箱"},
	}
	uiDefs := []settingDef{
		{key: "themeMode", label: "主题模式"},
		{key: "contextUsageIndicatorEnabled", label: "上下文用量指示"},
		{key: "verboseConversationSteps", label: "详细对话步骤"},
	}
	used := make(map[string]bool)
	buildItems := func(defs []settingDef) []object {
		items := []object{}
		for _, def := range defs {
			val, ok := parsed.UserSettings[def.key]
			if !ok {
				continue
			}
			used[def.key] = true
			if s, ok := val.(string); ok {
				val = stdio.RedactText(s)
			}
			items = append(items, object{"key": def.key, "label": def.label, "value": val})
		}
		return items
	}
	sections := []object{}
	if items := buildItems(permDefs); len(items) > 0 {
		sections = append(sections, object{"title": "权限与沙箱", "items": items})
	}
	if items := buildItems(uiDefs); len(items) > 0 {
		sections = append(sections, object{"title": "界面与对话", "items": items})
	}
	otherItems := []object{}
	for _, k := range slices.Sorted(maps.Keys(parsed.UserSettings)) {
		if used[k] || agySensitiveSettingKey(k) {
			continue
		}
		val := parsed.UserSettings[k]
		switch v := val.(type) {
		case string:
			otherItems = append(otherItems, object{"key": k, "label": k, "value": stdio.RedactText(v)})
		case bool, float64:
			otherItems = append(otherItems, object{"key": k, "label": k, "value": v})
		}
	}
	if len(otherItems) > 0 {
		sections = append(sections, object{"title": "其他", "items": otherItems})
	}
	return object{"readonly": true, "source": sourceLabel, "sections": sections}, nil
}

func agySensitiveSettingKey(key string) bool {
	lower := strings.ToLower(key)
	for _, needle := range []string{"token", "secret", "key", "password", "auth", "credential", "hostname", "migrated", "migration"} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}
