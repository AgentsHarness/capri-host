package grok

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNormalizeMCPServers(t *testing.T) {
	cases := []struct {
		name string
		res  map[string]any
		want []any
	}{
		{
			name: "top-level servers key",
			res:  map[string]any{"servers": []any{map[string]any{"name": "a"}}},
			want: []any{map[string]any{"name": "a"}},
		},
		{
			name: "ExtMethodResult envelope result.servers",
			res:  map[string]any{"result": map[string]any{"servers": []any{map[string]any{"name": "b"}}}},
			want: []any{map[string]any{"name": "b"}},
		},
		{
			name: "result is a bare array",
			res:  map[string]any{"result": []any{map[string]any{"name": "c"}}},
			want: []any{map[string]any{"name": "c"}},
		},
		{
			name: "bare string entries become name objects",
			res:  map[string]any{"servers": []any{"plain", map[string]any{"name": "d"}}},
			want: []any{map[string]any{"name": "plain"}, map[string]any{"name": "d"}},
		},
		{
			name: "nil entries dropped",
			res:  map[string]any{"servers": []any{nil, "x"}},
			want: []any{map[string]any{"name": "x"}},
		},
		{
			name: "nil input",
			res:  nil,
			want: nil,
		},
		{
			name: "no servers anywhere",
			res:  map[string]any{"result": map[string]any{"foo": "bar"}},
			want: nil,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := normalizeMCPServers(c.res)
			if (err != nil) != (c.want == nil) {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(got) != len(c.want) {
				t.Fatalf("got %d servers, want %d: %+v", len(got), len(c.want), got)
			}
			for i := range got {
				gm, gok := got[i].(map[string]any)
				wm, wok := c.want[i].(map[string]any)
				if !gok || !wok || gm["name"] != wm["name"] {
					t.Errorf("servers[%d] = %v, want %v", i, got[i], c.want[i])
				}
			}
		})
	}
}

func TestParseConfigTOML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	os.WriteFile(path, []byte(`
bad = "no section, dropped"
# comment
[ui]
yolo = true
permission_mode = 'single-quoted'
ratio = 0.5

[hooks.post-prompt]
command = "echo \"hi\""
enabled = false

[models]
default = "grok-4"
list = [1, 2]            # arrays dropped
`), 0o644)

	got := parseConfigTOML(path)
	ui := got["ui"]
	if ui["yolo"] != true || ui["permission_mode"] != "single-quoted" || ui["ratio"] != 0.5 {
		t.Errorf("ui = %v", ui)
	}
	hooks := got["hooks.post-prompt"]
	if hooks["command"] != `echo "hi"` || hooks["enabled"] != false {
		t.Errorf("hooks.post-prompt = %v", hooks)
	}
	if _, has := got[""]["bad"]; has {
		t.Error("key before any section header must be dropped")
	}
	if _, has := got["models"]["list"]; has {
		t.Error("array values must be dropped")
	}
	if len(got) != 3 { // ui, hooks.post-prompt, models
		t.Errorf("sections = %v, want ui/hooks.post-prompt/models", got)
	}
}

func TestParseConfigTOMLMissingFile(t *testing.T) {
	if got := parseConfigTOML(filepath.Join(t.TempDir(), "nope.toml")); len(got) != 0 {
		t.Errorf("got %v, want empty map", got)
	}
}

func TestFrontmatterName(t *testing.T) {
	dir := t.TempDir()

	os.WriteFile(filepath.Join(dir, "a.md"), []byte("---\nname: My Skill\ndescription: x\n---\nbody"), 0o644)
	if name, ok := frontmatterName(filepath.Join(dir, "a.md")); !ok || name != "My Skill" {
		t.Errorf("a.md: got %q ok=%v, want My Skill", name, ok)
	}

	os.WriteFile(filepath.Join(dir, "b.md"), []byte("---\nname: \"Quoted\"\n---\n"), 0o644)
	if name, ok := frontmatterName(filepath.Join(dir, "b.md")); !ok || name != "Quoted" {
		t.Errorf("b.md: got %q ok=%v, want Quoted", name, ok)
	}

	// No frontmatter → not ok.
	os.WriteFile(filepath.Join(dir, "c.md"), []byte("plain body"), 0o644)
	if _, ok := frontmatterName(filepath.Join(dir, "c.md")); ok {
		t.Error("c.md: no frontmatter, want ok=false")
	}

	// Frontmatter without a name field → not ok.
	os.WriteFile(filepath.Join(dir, "d.md"), []byte("---\ndescription: x\n---\n"), 0o644)
	if _, ok := frontmatterName(filepath.Join(dir, "d.md")); ok {
		t.Error("d.md: no name field, want ok=false")
	}

	// Missing file → not ok.
	if _, ok := frontmatterName(filepath.Join(dir, "missing.md")); ok {
		t.Error("missing.md: want ok=false")
	}
}

func TestProjectPersonaDirectoryOwnership(t *testing.T) {
	user, project, other := t.TempDir(), t.TempDir(), t.TempDir()
	path, err := createPersona(user, other, "owned", "", "text", "project")
	if err != nil {
		t.Fatal(err)
	}
	if err := deletePersona(user, project, path); err == nil {
		t.Fatal("foreign deletion")
	}
	if err := os.Symlink(filepath.Join(other, ".grok"), filepath.Join(project, ".grok")); err != nil {
		t.Fatal(err)
	}
	if _, err := createPersona(user, project, "linked", "", "text", "project"); err == nil {
		t.Fatal("linked write")
	}
	if rows := listPersonas(user, project); len(rows) > 0 {
		t.Fatal(rows)
	}
	if err := deletePersona(user, project, filepath.Join(project, ".grok", "personas", "owned.toml")); err == nil {
		t.Fatal("linked deletion")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
}

func TestAgentFrontmatterCarriesTUIDetail(t *testing.T) {
	text := "---\n" +
		"name: reviewer\n" +
		"description: reviews diffs\n" +
		"model: grok-4\n" +
		"promptMode: full\n" +
		"tools: read_file, Agent(a, b), grep\n" +
		"disallowedTools:\n  - web_search\n" +
		"skills:\n  - review\n" +
		"effort: high\n" +
		"isolation: worktree\n" +
		"---\n" +
		strings.Repeat("x", 130) + "\n"
	got := parseAgentText(text)
	if got.name != "reviewer" || got.desc != "reviews diffs" {
		t.Fatalf("identity: %+v", got)
	}
	if got.model != "grok-4" || got.promptMode != "full" {
		t.Fatalf("model/mode: %+v", got)
	}
	if !got.toolsDeclared || strings.Join(got.tools, ",") != "read_file,Agent(a, b),grep" {
		t.Fatalf("tools: %+v", got.tools)
	}
	if strings.Join(got.disallowed, ",") != "web_search" || strings.Join(got.skills, ",") != "review" {
		t.Fatalf("deny/skills: %+v", got)
	}
	if got.effort != "high" || got.isolation != "worktree" {
		t.Fatalf("effort/isolation: %+v", got)
	}
	if len([]rune(got.promptPreview)) != promptPreviewRunes || got.promptTruncated {
		t.Fatalf("preview: %q truncated=%v", got.promptPreview, got.promptTruncated)
	}
	if len(got.promptBody) != 130 {
		t.Fatalf("body len %d", len(got.promptBody))
	}
}

func TestPersonaFileCarriesDetail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reviewer.toml")
	raw := "" +
		"model = \"grok-4\"\n" +
		"reasoning_effort = \"high\"\n" +
		"default_isolation = \"worktree\"\n" +
		"instructions_file = \"PROMPT.md\"\n" +
		"instructions = \"\"\"\n# Title\n\nReads the diff carefully.\nSecond sentence.\n\"\"\"\n" +
		"[[inputs]]\nname = \"diff\"\nio_type = \"text\"\nrequired = true\ndescription = \"the diff\"\n" +
		"[[outputs]]\nname = \"notes\"\n"
	if err := os.WriteFile(path, []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	row := readPersonaFile(path)
	if row.Description != "Reads the diff carefully. Second sentence." {
		t.Fatalf("description fallback: %q", row.Description)
	}
	if row.Model != "grok-4" || row.ReasoningEffort != "high" || row.DefaultIsolation != "worktree" {
		t.Fatalf("scalars: %+v", row)
	}
	if row.InstructionsFile != "PROMPT.md" || !row.HasInputs || !row.HasOutputs {
		t.Fatalf("file/flags: %+v", row)
	}
	if len(row.Inputs) != 1 || row.Inputs[0].Name != "diff" || row.Inputs[0].Type != "text" || !row.Inputs[0].Required {
		t.Fatalf("inputs: %+v", row.Inputs)
	}
	if len(row.Outputs) != 1 || row.Outputs[0].Name != "notes" || row.Outputs[0].Type != "file" {
		t.Fatalf("outputs: %+v", row.Outputs)
	}
}
