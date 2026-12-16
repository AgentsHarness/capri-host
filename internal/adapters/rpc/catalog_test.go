package rpc

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

func TestCatalogSkillInventory(t *testing.T) {
	dir := t.TempDir()
	row := func(name, path string) object { return object{"name": name, "path": path, "enabled": true} }
	project := row("same", filepath.Join(dir, "project", "SKILL.md"))
	plugin := row("same", filepath.Join(dir, "plugin", "SKILL.md"))
	plugin["pluginId"] = "calendar"
	plugin["enabled"] = false
	rows, err := skillInventory(object{"skills": []any{
		project, plugin, project,
		row("relative", "folder/SKILL.md"), row("escape", dir+"/../SKILL.md"),
		row("wrong", filepath.Join(dir, "README.md")), row("two names", filepath.Join(dir, "SKILL.md")),
		row("../file", filepath.Join(dir, "SKILL.md")), row("other\ncommand", filepath.Join(dir, "SKILL.md")),
	}})
	if err != nil || len(rows) != 2 {
		t.Fatalf("valid entries: %v %v", rows, err)
	}
	if rows[0].ID == rows[1].ID || rows[0].QualifiedName == rows[1].QualifiedName || rows[1].Scope != "plugin" || *rows[1].Enabled {
		t.Fatal("duplicate names lost distinct identities or enabled state", rows)
	}
	body, err := json.Marshal(rows)
	if err != nil || strings.Contains(string(body), "SKILL.md") {
		t.Fatal("native file path escaped the adapter")
	}
	if _, err := skillInventory(object{"skills": []any{}, "errors": []any{object{"message": "failure"}}}); err == nil {
		t.Fatal("native inventory failure became an empty catalog")
	}
}
