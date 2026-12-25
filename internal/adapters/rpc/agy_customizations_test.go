package rpc

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func agyTestWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestAGYSkillsFrontmatterParsing(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)
	globalSkills := filepath.Join(home, ".gemini", "config", "skills")

	// 1. Plain single-line scalars
	agyTestWriteFile(t, filepath.Join(globalSkills, "plain-dir", "SKILL.md"), `---
name: plain-skill
description: Simple one-line description.
---
# Body
`)

	// 2. Single and double quoted strings
	agyTestWriteFile(t, filepath.Join(globalSkills, "quoted-dir", "SKILL.md"), `---
name: 'quoted-skill'
description: "Quoted: with \"escapes\" and colon"
---
Body`)

	// 3. YAML folded multiline block (>-)
	agyTestWriteFile(t, filepath.Join(globalSkills, "folded-dir", "SKILL.md"), `---
name: folded-skill
description: >-
  First folded line
  second folded line
  third folded line.
---
Body`)

	// 4. YAML literal multiline block (|)
	agyTestWriteFile(t, filepath.Join(globalSkills, "literal-dir", "SKILL.md"), `---
name: literal-skill
description: |
  Line one
  Line two
---
Body`)

	// 5. Missing name falls back to directory name
	agyTestWriteFile(t, filepath.Join(globalSkills, "fallback-name", "SKILL.md"), `---
description: Uses directory name as fallback.
---
Body`)

	// 5b. No frontmatter at all falls back to directory name with empty description
	agyTestWriteFile(t, filepath.Join(globalSkills, "no-frontmatter", "SKILL.md"), `# Just Markdown
No YAML header here.`)

	// 6. Loose YAML with unquoted colon in description
	agyTestWriteFile(t, filepath.Join(globalSkills, "loose-dir", "SKILL.md"), `---
name: loose-skill
description: Use when: user needs troubleshooting
---
Body`)

	// 7. Invalid command token name must be skipped
	agyTestWriteFile(t, filepath.Join(globalSkills, "bad-name-dir", "SKILL.md"), `---
name: invalid name with spaces
description: Should be skipped
---
Body`)
	agyTestWriteFile(t, filepath.Join(globalSkills, "slash-name-dir", "SKILL.md"), `---
name: bad/slash
description: Should be skipped
---
Body`)

	// 8. Very long description is truncated gracefully
	longDesc := strings.Repeat("a", agySkillDescMaxRunes+100)
	agyTestWriteFile(t, filepath.Join(globalSkills, "long-desc", "SKILL.md"), "---\nname: long-desc\ndescription: "+longDesc+"\n---\n")

	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	raw, err := driver.agySkillsList(t.Context(), protocol.HistorySource{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows, ok := raw.([]object)
	if !ok {
		t.Fatalf("expected []object, got %T", raw)
	}

	// Ensure no local file path leaked anywhere in JSON output
	encoded, _ := json.Marshal(rows)
	if strings.Contains(string(encoded), home) {
		t.Fatalf("skills output leaked local home path: %s", string(encoded))
	}

	byName := make(map[string]object, len(rows))
	for _, row := range rows {
		byName[row["name"].(string)] = row
	}
	if len(byName) != 8 {
		t.Fatalf("expected 8 valid skills, got %d: %#v", len(byName), rows)
	}
	if byName["no-frontmatter"]["description"] != "" || byName["no-frontmatter"]["source"] != "skill" {
		t.Fatalf("unexpected no-frontmatter: %#v", byName["no-frontmatter"])
	}
	if byName["plain-skill"]["description"] != "Simple one-line description." || byName["plain-skill"]["source"] != "skill" || byName["plain-skill"]["scope"] != "user" || byName["plain-skill"]["enabled"] != true {
		t.Fatalf("unexpected plain-skill: %#v", byName["plain-skill"])
	}
	if byName["quoted-skill"]["description"] != `Quoted: with "escapes" and colon` {
		t.Fatalf("unexpected quoted-skill desc: %q", byName["quoted-skill"]["description"])
	}
	if byName["folded-skill"]["description"] != "First folded line second folded line third folded line." {
		t.Fatalf("unexpected folded-skill desc: %q", byName["folded-skill"]["description"])
	}
	if byName["literal-skill"]["description"] != "Line one\nLine two" {
		t.Fatalf("unexpected literal-skill desc: %q", byName["literal-skill"]["description"])
	}
	if byName["fallback-name"]["description"] != "Uses directory name as fallback." {
		t.Fatalf("unexpected fallback-name: %#v", byName["fallback-name"])
	}
	if byName["loose-skill"]["description"] != "Use when: user needs troubleshooting" {
		t.Fatalf("unexpected loose-skill desc: %q", byName["loose-skill"]["description"])
	}
	gotLong := byName["long-desc"]["description"].(string)
	if len([]rune(gotLong)) != agySkillDescMaxRunes || !strings.HasSuffix(gotLong, "…") {
		t.Fatalf("expected truncated description of %d runes ending with ellipsis, got %d runes", agySkillDescMaxRunes, len([]rune(gotLong)))
	}
}

func TestAGYSkillsDiscoveryPriorityAndPlugins(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)

	// Outer directory above git root should NOT be scanned!
	outer := t.TempDir()
	agyTestWriteFile(t, filepath.Join(outer, ".agents", "skills", "outside-repo", "SKILL.md"), `---
name: outside-repo
description: Must not escape git root
---`)

	// Git repo root + nested cwd
	repoRoot := filepath.Join(outer, "my-repo")
	if err := os.MkdirAll(filepath.Join(repoRoot, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	nestedCwd := filepath.Join(repoRoot, "packages", "app")
	if err := os.MkdirAll(nestedCwd, 0700); err != nil {
		t.Fatal(err)
	}

	// Workspace skills: nested cwd overrides repo root; repo root overrides global/plugin/bundled
	agyTestWriteFile(t, filepath.Join(nestedCwd, ".agents", "skills", "nested-win", "SKILL.md"), `---
name: shared-skill
description: From nested cwd
---`)
	agyTestWriteFile(t, filepath.Join(repoRoot, "_agent", "skills", "root-copy", "SKILL.md"), `---
name: shared-skill
description: From repo root (lower priority than nested)
---`)
	agyTestWriteFile(t, filepath.Join(repoRoot, ".agent", "skills", "repo-only", "SKILL.md"), `---
name: repo-only
description: From repo root
---`)

	// Global skills (user scope)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "skills", "shared-skill", "SKILL.md"), `---
name: shared-skill
description: From global (overridden by project)
---`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "skills", "user-win", "SKILL.md"), `---
name: user-vs-plugin
description: From global user scope
---`)

	// Plugins:
	// 1. Enabled plugin (default)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "plugins", "alpha-plug", "plugin.json"), `{"name":"alpha-plug"}`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "plugins", "alpha-plug", "skills", "plug-skill", "SKILL.md"), `---
name: plug-skill
description: From enabled plugin
---`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "plugins", "alpha-plug", "skills", "user-vs-plugin", "SKILL.md"), `---
name: user-vs-plugin
description: From plugin (overridden by user)
---`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "plugins", "alpha-plug", "skills", "plug-vs-builtin", "SKILL.md"), `---
name: plug-vs-builtin
description: From plugin (beats builtin)
---`)

	// 2. Plugin disabled via plugin.json (no config.json override -> skipped)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "plugins", "ship-off", "plugin.json"), `{"name":"ship-off","disabled":true}`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "plugins", "ship-off", "skills", "off-skill", "SKILL.md"), `---
name: off-skill
description: Should be skipped
---`)

	// 3. Plugin disabled in plugin.json BUT enabled in config.json -> included!
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "antigravity-cli", "builtin", "plugins", "re-enabled", "plugin.json"), `{"name":"re-enabled","disabled":true}`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "antigravity-cli", "builtin", "plugins", "re-enabled", "skills", "revived-skill", "SKILL.md"), `---
name: revived-skill
description: Re-enabled by config.json
---`)

	// 4. Plugin enabled by default BUT disabled in config.json -> skipped!
	agyTestWriteFile(t, filepath.Join(repoRoot, ".agents", "plugins", "user-disabled", "plugin.json"), `{"name":"user-disabled"}`)
	agyTestWriteFile(t, filepath.Join(repoRoot, ".agents", "plugins", "user-disabled", "skills", "muted-skill", "SKILL.md"), `---
name: muted-skill
description: Disabled by config.json
---`)

	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "config.json"), `{
		"plugins": {
			"re-enabled": { "enabled": true },
			"user-disabled": { "enabled": false }
		}
	}`)

	// Built-in skills (antigravity-cli beats antigravity)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "antigravity-cli", "builtin", "skills", "plug-vs-builtin", "SKILL.md"), `---
name: plug-vs-builtin
description: Builtin overridden by plugin
---`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "antigravity-cli", "builtin", "skills", "builtin-cli", "SKILL.md"), `---
name: builtin-shared
description: From antigravity-cli builtin
---`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "antigravity", "builtin", "skills", "builtin-app", "SKILL.md"), `---
name: builtin-shared
description: From antigravity builtin (lower priority)
---`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "antigravity", "builtin", "skills", "builtin-only", "SKILL.md"), `---
name: builtin-only
description: From antigravity builtin
---`)

	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	raw, err := driver.agySkillsList(t.Context(), protocol.HistorySource{Cwd: nestedCwd}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows := raw.([]object)

	type expect struct {
		name  string
		scope string
		desc  string
	}
	want := []expect{
		{"repo-only", "project", "From repo root"},
		{"shared-skill", "project", "From nested cwd"},
		{"user-vs-plugin", "user", "From global user scope"},
		{"plug-skill", "plugin", "From enabled plugin"},
		{"plug-vs-builtin", "plugin", "From plugin (beats builtin)"},
		{"revived-skill", "plugin", "Re-enabled by config.json"},
		{"builtin-only", "bundled", "From antigravity builtin"},
		{"builtin-shared", "bundled", "From antigravity-cli builtin"},
	}
	if len(rows) != len(want) {
		t.Fatalf("expected %d skills, got %d:\n%#v", len(want), len(rows), rows)
	}
	for i, w := range want {
		got := rows[i]
		if got["name"] != w.name || got["scope"] != w.scope || got["description"] != w.desc {
			t.Fatalf("row %d mismatch:\ngot:  %#v\nwant: %+v", i, got, w)
		}
	}
}

func TestAGYSkillsJSONConfigEntriesInheritsAndCycles(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)

	repoRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(repoRoot, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	subDir := filepath.Join(repoRoot, "services", "api")
	if err := os.MkdirAll(subDir, 0700); err != nil {
		t.Fatal(err)
	}

	// Workspace-relative skills dir under repoRoot/tools/skills
	agyTestWriteFile(t, filepath.Join(repoRoot, "tools", "skills", "keep-a", "SKILL.md"), `---
name: keep-a
description: Kept from relative entry
---`)
	agyTestWriteFile(t, filepath.Join(repoRoot, "tools", "skills", "drop-b", "SKILL.md"), `---
name: drop-b
description: Excluded by exact name
---`)
	agyTestWriteFile(t, filepath.Join(repoRoot, "tools", "skills", "nested", "sub-skill", "SKILL.md"), `---
name: sub-skill
description: Loaded via include_only relative subpath
---`)

	// Home-relative (~/) skills dir
	agyTestWriteFile(t, filepath.Join(home, "personal-skills", "home-skill", "SKILL.md"), `---
name: home-skill
description: Loaded via tilde path
---`)
	agyTestWriteFile(t, filepath.Join(home, "personal-skills", "ignored-skill", "SKILL.md"), `---
name: ignored-skill
description: Not in include_only
---`)

	// Shared inherited skills.json with cycle back to workspace skills.json
	sharedDir := t.TempDir()
	agyTestWriteFile(t, filepath.Join(sharedDir, "team", "linter", "SKILL.md"), `---
name: linter
description: Inherited and included
---`)
	agyTestWriteFile(t, filepath.Join(sharedDir, "my-team", "experimental", "SKILL.md"), `---
name: experimental-my-team
description: Excluded by raw suffix team/experimental
---`)
	agyTestWriteFile(t, filepath.Join(sharedDir, "team", "anchor-drop", "SKILL.md"), `---
name: anchor-drop
description: Excluded by /team/anchor-drop
---`)
	agyTestWriteFile(t, filepath.Join(sharedDir, "my-team", "anchor-drop", "SKILL.md"), `---
name: anchor-keep
description: NOT excluded by /team/anchor-drop
---`)

	wsCfgPath := filepath.Join(subDir, ".agents", "skills.json")
	sharedCfgPath := filepath.Join(sharedDir, "shared-skills.json")

	agyTestWriteFile(t, sharedCfgPath, `{
		"inherits": [
			{ "path": "`+filepath.ToSlash(wsCfgPath)+`" }
		],
		"entries": [
			{ "path": "team" },
			{ "path": "my-team" }
		]
	}`)

	agyTestWriteFile(t, wsCfgPath, `{
		"entries": [
			{
				"path": "tools/skills",
				"exclude": ["drop-b"]
			},
			{
				"path": "tools/skills",
				"include_only": ["nested/sub-skill", "/invalid-leading-slash", "../escape"]
			},
			{
				"path": "~/personal-skills",
				"include_only": ["home-skill"]
			}
		],
		"inherits": [
			{
				"path": "`+filepath.ToSlash(sharedCfgPath)+`",
				"include_only": ["linter", "anchor-drop", "experimental"],
				"exclude": ["team/experimental", "/team/anchor-drop"]
			}
		]
	}`)

	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	raw, err := driver.agySkillsList(t.Context(), protocol.HistorySource{Cwd: subDir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows := raw.([]object)

	gotNames := make([]string, 0, len(rows))
	for _, row := range rows {
		gotNames = append(gotNames, row["name"].(string))
	}
	wantNames := []string{"anchor-keep", "home-skill", "keep-a", "linter", "sub-skill"}
	if strings.Join(gotNames, ",") != strings.Join(wantNames, ",") {
		t.Fatalf("unexpected skills from skills.json:\ngot:  %v\nwant: %v", gotNames, wantNames)
	}
}

func TestAGYHooksDiscoverySchemaAndErrors(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)

	repoRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(repoRoot, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	subDir := filepath.Join(repoRoot, "pkg")
	if err := os.MkdirAll(subDir, 0700); err != nil {
		t.Fatal(err)
	}

	// Project hooks (valid in .agents/hooks.json + malformed in .agent/hooks.json)
	agyTestWriteFile(t, filepath.Join(subDir, ".agents", "hooks.json"), `{
		"lint-checker": {
			"PostToolUse": [
				{
					"matcher": "run_command",
					"hooks": [
						{ "type": "command", "command": "./scripts/lint.sh", "timeout": 10 }
					]
				}
			]
		},
		"safety-gate": {
			"enabled": false,
			"PreToolUse": [
				{
					"matcher": "run_command|write_file",
					"hooks": [
						{ "command": "./scripts/safety.sh" }
					]
				}
			],
			"Stop": [
				{ "command": "./scripts/on-stop.sh", "timeout": 5 }
			]
		}
	}`)
	agyTestWriteFile(t, filepath.Join(repoRoot, ".agent", "hooks.json"), `{ malformed json`)

	// Global hooks (flat events + credential redaction in command)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "hooks.json"), `{
		"welcome": {
			"SessionStart": [
				{ "command": "echo start" }
			],
			"PreInvocation": [
				{ "type": "command", "command": "curl https://user:topsecret@example.com/hook?token=abc" }
			],
			"PostInvocation": [
				{ "command": "./post.sh", "timeout": 12 }
			]
		}
	}`)

	// Enabled plugin hooks + disabled plugin hooks (via config.json and plugin.json)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "plugins", "sec-plug", "plugin.json"), `{"name":"security-kit"}`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "plugins", "sec-plug", "hooks.json"), `{
		"audit": {
			"PreToolUse": [
				{
					"matcher": "*",
					"hooks": [
						{ "command": "./audit.sh", "timeout": 15 }
					]
				}
			]
		}
	}`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "plugins", "muted-plug", "plugin.json"), `{"name":"muted-plug"}`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "plugins", "muted-plug", "hooks.json"), `{
		"guard": {
			"SessionStart": [
				{ "command": "./guard.sh" }
			]
		}
	}`)
	// Builtin plugin shipped disabled in plugin.json (no config override -> hooks disabled)
	// Also duplicated in antigravity/builtin -> must NOT duplicate hooks!
	for _, appDir := range []string{"antigravity-cli", "antigravity"} {
		agyTestWriteFile(t, filepath.Join(home, ".gemini", appDir, "builtin", "plugins", "ship-disabled", "plugin.json"), `{"name":"ship-disabled","disabled":true}`)
		agyTestWriteFile(t, filepath.Join(home, ".gemini", appDir, "builtin", "plugins", "ship-disabled", "hooks.json"), `{
			"builtin-hook": {
				"Stop": [
					{ "command": "./stop.sh" }
				]
			}
		}`)
	}

	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "config.json"), `{
		"plugins": {
			"muted-plug": { "enabled": false }
		}
	}`)

	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	raw, err := driver.agyHooksList(t.Context(), protocol.HistorySource{Cwd: subDir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, ok := raw.(object)
	if !ok {
		t.Fatalf("expected object, got %T", raw)
	}
	hooks, ok := res["hooks"].([]object)
	if !ok {
		t.Fatalf("expected []object hooks, got %T", res["hooks"])
	}
	loadErrors, ok := res["loadErrors"].([]string)
	if !ok {
		t.Fatalf("expected []string loadErrors, got %T", res["loadErrors"])
	}
	if len(loadErrors) != 1 {
		t.Fatalf("expected 1 loadError for malformed hooks.json, got %v", loadErrors)
	}
	if strings.Contains(loadErrors[0], home) || strings.Contains(loadErrors[0], repoRoot) {
		t.Fatalf("loadError leaked raw filesystem path: %s", loadErrors[0])
	}

	encoded, _ := json.Marshal(res)
	if strings.Contains(string(encoded), "topsecret") || strings.Contains(string(encoded), "token=abc") {
		t.Fatalf("hooks output leaked secret: %s", string(encoded))
	}

	// Verify exact parsed hooks count:
	// Project: lint-checker (PostToolUse), safety-gate (PreToolUse), safety-gate (Stop) = 3
	// Global: welcome (SessionStart, PreInvocation, PostInvocation) = 3
	// Plugins: security-kit/audit (PreToolUse), muted-plug/guard (SessionStart), ship-disabled/builtin-hook (Stop) = 3
	if len(hooks) != 9 {
		t.Fatalf("expected 9 hooks, got %d:\n%#v", len(hooks), hooks)
	}

	findHook := func(name, event string) object {
		for _, h := range hooks {
			if h["name"] == name && h["event"] == event {
				return h
			}
		}
		t.Fatalf("hook (%s, %s) not found in %#v", name, event, hooks)
		return nil
	}

	lint := findHook("project/lint-checker", "PostToolUse")
	if lint["handlerType"] != "command" || lint["matcher"] != "run_command" || lint["command"] != "./scripts/lint.sh" || lint["timeoutMs"] != int64(10000) || lint["source"] != "project" || lint["disabled"] != false {
		t.Fatalf("unexpected lint-checker hook: %#v", lint)
	}

	safety := findHook("project/safety-gate", "PreToolUse")
	if safety["handlerType"] != "command" || safety["matcher"] != "run_command|write_file" || safety["disabled"] != true {
		t.Fatalf("unexpected safety-gate PreToolUse: %#v", safety)
	}
	if _, hasTimeout := safety["timeoutMs"]; hasTimeout {
		t.Fatalf("expected no timeoutMs when timeout omitted: %#v", safety)
	}

	safetyStop := findHook("project/safety-gate", "Stop")
	if safetyStop["disabled"] != true || safetyStop["timeoutMs"] != int64(5000) {
		t.Fatalf("unexpected safety-gate Stop: %#v", safetyStop)
	}
	if _, hasMatcher := safetyStop["matcher"]; hasMatcher {
		t.Fatalf("flat event should omit empty matcher: %#v", safetyStop)
	}

	preInv := findHook("global/welcome", "PreInvocation")
	if preInv["source"] != "global" || preInv["command"] != "curl https://example.com/hook" || preInv["disabled"] != false {
		t.Fatalf("unexpected global PreInvocation: %#v", preInv)
	}

	audit := findHook("plugin/security-kit/audit", "PreToolUse")
	if audit["source"] != "plugin" || audit["pluginId"] != "security-kit" || audit["matcher"] != "*" || audit["timeoutMs"] != int64(15000) || audit["disabled"] != false {
		t.Fatalf("unexpected plugin audit hook: %#v", audit)
	}

	muted := findHook("plugin/muted-plug/guard", "SessionStart")
	if muted["source"] != "plugin" || muted["pluginId"] != "muted-plug" || muted["disabled"] != true {
		t.Fatalf("expected muted plugin hook to be disabled: %#v", muted)
	}

	shipDisabled := findHook("plugin/ship-disabled/builtin-hook", "Stop")
	if shipDisabled["source"] != "plugin" || shipDisabled["pluginId"] != "ship-disabled" || shipDisabled["disabled"] != true {
		t.Fatalf("expected ship-disabled builtin plugin hook to be disabled: %#v", shipDisabled)
	}
}

func TestAGYCustomizationsEmpty(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)
	cwd := t.TempDir()
	if err := os.MkdirAll(filepath.Join(cwd, ".git"), 0700); err != nil {
		t.Fatal(err)
	}

	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	rawSkills, err := driver.agySkillsList(t.Context(), protocol.HistorySource{Cwd: cwd}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rows, ok := rawSkills.([]object); !ok || rows == nil || len(rows) != 0 {
		t.Fatalf("expected non-nil empty []object for skills, got %#v", rawSkills)
	}

	rawHooks, err := driver.agyHooksList(t.Context(), protocol.HistorySource{Cwd: cwd}, nil)
	if err != nil {
		t.Fatal(err)
	}
	res := rawHooks.(object)
	hooks, ok := res["hooks"].([]object)
	if !ok || hooks == nil || len(hooks) != 0 {
		t.Fatalf("expected non-nil empty []object for hooks, got %#v", res["hooks"])
	}
	loadErrors, ok := res["loadErrors"].([]string)
	if !ok || loadErrors == nil || len(loadErrors) != 0 {
		t.Fatalf("expected non-nil empty []string for loadErrors, got %#v", res["loadErrors"])
	}
}

func TestAGYCustomizationsPluginsJSON(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)

	repoRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(repoRoot, ".git"), 0700); err != nil {
		t.Fatal(err)
	}

	extPlugins := filepath.Join(repoRoot, "vendor", "plugins")
	agyTestWriteFile(t, filepath.Join(extPlugins, "team-kit", "plugin.json"), `{"name":"team-kit"}`)
	agyTestWriteFile(t, filepath.Join(extPlugins, "team-kit", "skills", "deploy-check", "SKILL.md"), `---
name: deploy-check
description: From plugins.json plugin
---`)
	agyTestWriteFile(t, filepath.Join(extPlugins, "team-kit", "hooks.json"), `{
		"pre-deploy": {
			"PreInvocation": [
				{ "command": "./check.sh" }
			]
		}
	}`)
	agyTestWriteFile(t, filepath.Join(repoRoot, ".agents", "plugins.json"), `{
		"entries": [
			{ "path": "vendor/plugins", "include_only": ["team-kit"] }
		]
	}`)

	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	rawSkills, err := driver.agySkillsList(t.Context(), protocol.HistorySource{Cwd: repoRoot}, nil)
	if err != nil {
		t.Fatal(err)
	}
	skills := rawSkills.([]object)
	if len(skills) != 1 || skills[0]["name"] != "deploy-check" || skills[0]["scope"] != "plugin" {
		t.Fatalf("unexpected plugins.json skills: %#v", skills)
	}

	rawHooks, err := driver.agyHooksList(t.Context(), protocol.HistorySource{Cwd: repoRoot}, nil)
	if err != nil {
		t.Fatal(err)
	}
	hooks := rawHooks.(object)["hooks"].([]object)
	if len(hooks) != 1 || hooks[0]["name"] != "plugin/team-kit/pre-deploy" || hooks[0]["pluginId"] != "team-kit" || hooks[0]["disabled"] != false {
		t.Fatalf("unexpected plugins.json hooks: %#v", hooks)
	}
}

func TestAGYSkillContentHooksManageAgentsAndSettings(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)
	repoRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(repoRoot, ".git"), 0700); err != nil {
		t.Fatal(err)
	}

	// Skill content preview
	agyTestWriteFile(t, filepath.Join(repoRoot, ".agents", "skills", "preview-skill", "SKILL.md"), "---\nname: preview-skill\ndescription: demo\n---\n# Body\nhello world\n")

	// Hooks toggle (global + project) and plugin rejection
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "hooks.json"), `{
  "global-hook": {
    "extra": "keep-me",
    "PreInvocation": [{"command": "./g.sh"}]
  }
}`)
	agyTestWriteFile(t, filepath.Join(repoRoot, ".agents", "hooks.json"), `{
  "proj-hook": {
    "enabled": true,
    "Stop": [{"command": "./p.sh"}]
  }
}`)

	// Agents across scopes + agents.json
	agyTestWriteFile(t, filepath.Join(repoRoot, ".agents", "agents", "reviewer.md"), "---\nname: reviewer\ndescription: Code reviewer\nmodel: gemini-pro\ntools:\n  - read_file\n---\nReview carefully.")
	agyTestWriteFile(t, filepath.Join(repoRoot, "custom-agents", "helper.md"), "---\nname: helper\ndescription: External helper\n---\nHelp out.")
	agyTestWriteFile(t, filepath.Join(repoRoot, ".agents", "agents.json"), `{"entries":[{"path":"custom-agents/helper.md"}]}`)
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "agents", "reviewer.md"), "---\nname: reviewer\ndescription: Should be shadowed\n---\nShadowed.")

	// Read-only settings
	agyTestWriteFile(t, filepath.Join(home, ".gemini", "config", "config.json"), `{
  "userSettings": {
    "permissionPreset": "BALANCED",
    "enableTerminalSandbox": true,
    "themeMode": "THEME_MODE_DARK",
    "customFlag": false,
    "apiKey": "secret-should-hide",
    "remoteControlHostname": "my-mac"
  }
}`)

	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	src := protocol.HistorySource{Cwd: repoRoot}

	rawSkills, err := driver.agySkillsList(t.Context(), src, nil)
	if err != nil {
		t.Fatal(err)
	}
	skills := rawSkills.([]object)
	if len(skills) != 1 || !strings.Contains(stdio.Text(skills[0]["content"]), "hello world") {
		t.Fatalf("expected skill content, got %#v", skills)
	}

	if _, err := driver.agyHooksManage(t.Context(), src, json.RawMessage(`{"action":"reload"}`)); err != nil {
		t.Fatalf("hooks reload failed: %v", err)
	}
	if _, err := driver.agyHooksManage(t.Context(), src, json.RawMessage(`{"action":"toggle","name":"plugin/p/h","enabled":false}`)); !errors.Is(err, protocol.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for plugin hook toggle, got %v", err)
	}
	if _, err := driver.agyHooksManage(t.Context(), src, json.RawMessage(`{"action":"toggle","name":"global/global-hook","enabled":false}`)); err != nil {
		t.Fatalf("global hook toggle failed: %v", err)
	}
	globalBytes, err := os.ReadFile(filepath.Join(home, ".gemini", "config", "hooks.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(globalBytes), `"extra": "keep-me"`) || !strings.Contains(string(globalBytes), `"enabled": false`) {
		t.Fatalf("expected unknown field preserved and enabled=false, got:\n%s", string(globalBytes))
	}
	if _, err := driver.agyHooksManage(t.Context(), src, json.RawMessage(`{"action":"toggle","name":"project/proj-hook","enabled":false}`)); err != nil {
		t.Fatalf("project hook toggle failed: %v", err)
	}
	rawHooks, err := driver.agyHooksList(t.Context(), src, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range rawHooks.(object)["hooks"].([]object) {
		if h["disabled"] != true || h["canToggle"] != true {
			t.Fatalf("expected toggled hook disabled with canToggle=true: %#v", h)
		}
	}

	rawAgents, err := driver.agyAgentsList(t.Context(), src, nil)
	if err != nil {
		t.Fatal(err)
	}
	agents := rawAgents.([]object)
	if len(agents) != 2 {
		t.Fatalf("expected 2 deduped agents, got %#v", agents)
	}
	if agents[0]["name"] != "reviewer" || agents[0]["description"] != "Code reviewer" || agents[0]["promptBody"] != "Review carefully." {
		t.Fatalf("unexpected reviewer agent: %#v", agents[0])
	}

	rawSettings, err := driver.agySettingsRead(t.Context(), src, nil)
	if err != nil {
		t.Fatal(err)
	}
	settings := rawSettings.(object)
	if settings["readonly"] != true {
		t.Fatalf("expected readonly=true, got %#v", settings)
	}
	encoded, _ := json.Marshal(settings)
	if strings.Contains(string(encoded), "secret-should-hide") || strings.Contains(string(encoded), "my-mac") {
		t.Fatalf("sensitive settings leaked: %s", string(encoded))
	}
	if !strings.Contains(string(encoded), "BALANCED") || !strings.Contains(string(encoded), "customFlag") {
		t.Fatalf("expected settings present: %s", string(encoded))
	}
}
