package rpc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (driver *Driver) catalogCapabilities(caps map[string]bool) {
	var keys []string
	switch driver.Kind {
	case "codex":
		keys = []string{
			capri.Commands, capri.NativeGoalCommand, capri.LiteralSlashPadding,
			capri.CatalogSkills, capri.CatalogSkillsManage,
			capri.CatalogMcp, capri.CatalogMcpManage, capri.CatalogMcpToggleTool,
			capri.CatalogPlugins, capri.CatalogHooks, capri.CatalogHooksManage,
		}
	case "dsh":
		keys = []string{
			capri.CatalogMcp, capri.CatalogMcpManage,
			capri.CatalogPlugins, capri.CatalogSkills,
			capri.CatalogAgents, capri.CatalogWorkflows,
		}
	}
	for _, key := range keys {
		caps[key] = true
	}
	for _, route := range managementRoutes[driver.Kind] {
		caps[route.grant] = true
	}
}

func (connection *peer) codexSkillCommands(ctx context.Context) ([]protocol.Command, error) {
	items, err := connection.codexSkills(ctx)
	if err != nil {
		return nil, err
	}
	commands := make([]protocol.Command, 0, len(items))
	for _, item := range items {
		commands = append(commands, item.Command)
	}
	return commands, nil
}

func (connection *peer) toggleCodexSkill(ctx context.Context, body object) (any, error) {
	enabled, ok := body["enabled"].(bool)
	if !ok {
		return nil, protocol.ErrInvalid
	}
	item, err := connection.resolveCodexSkill(ctx, body, false)
	if err != nil {
		return nil, err
	}
	result, err := call(connection.client, ctx, "skills/config/write", object{"path": item.path, "enabled": enabled})
	if err != nil {
		return nil, err
	}
	if result["effectiveEnabled"] != enabled {
		return nil, errors.New("Codex 未确认技能启用状态")
	}
	return object{"enabled": enabled}, nil
}

type codexSkill struct {
	protocol.Command
	path string
}

func (connection *peer) codexSkills(ctx context.Context) ([]codexSkill, error) {
	reply, err := call(connection.client, ctx, "skills/list", object{"cwds": []string{connection.cwd}, "forceReload": true})
	if err != nil {
		return nil, err
	}
	for _, raw := range stdio.List(reply["data"]) {
		group := stdio.Map(raw)
		if filepath.Clean(stdio.Text(group["cwd"])) != filepath.Clean(connection.cwd) {
			continue
		}
		return skillInventory(group)
	}
	return nil, errors.New("未收到当前工作目录的技能列表")
}

func skillInventory(group object) ([]codexSkill, error) {
	rows, ok := group["skills"].([]any)
	if !ok {
		return nil, protocol.ErrInvalid
	}
	result := make([]codexSkill, 0, len(rows))
	seen := map[string]bool{}
	for _, raw := range rows {
		row := stdio.Map(raw)
		name, path := stdio.Text(row["name"]), stdio.Text(row["path"])
		enabled, valid := row["enabled"].(bool)
		if !valid || !filepath.IsAbs(path) || filepath.Clean(path) != path || !strings.EqualFold(filepath.Base(path), "SKILL.md") ||
			name == "" || strings.ContainsAny(name, "/\\") || strings.IndexFunc(name, unicode.IsSpace) >= 0 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
			continue
		}
		// Distinguish equal names across plugin and workspace roots, without disclosing local paths.
		digest := sha256.Sum256([]byte(name + "\x00" + path))
		id := hex.EncodeToString(digest[:16])
		if seen[id] {
			continue
		}
		seen[id] = true
		scope := stdio.Text(row["scope"])
		if stdio.Text(row["pluginId"]) != "" {
			scope = "plugin"
		}
		result = append(result, codexSkill{path: path, Command: protocol.Command{
			ID: id, Name: name, Source: "skill", Scope: scope, Enabled: &enabled,
			Description: stdio.Text(row["description"]), QualifiedName: "skill:" + name + ":" + id[:8],
		}})
	}
	if len(result) == 0 && len(stdio.List(group["errors"])) > 0 {
		return nil, errors.New("Codex 无法加载技能，请检查技能定义")
	}
	return result, nil
}

func (connection *peer) resolveCodexSkill(ctx context.Context, block object, forPrompt bool) (codexSkill, error) {
	name, id := stdio.Text(block["name"]), stdio.Text(block["id"])
	if _, supplied := block["path"]; supplied || name == "" || id == "" || connection.driver.Kind != "codex" {
		return codexSkill{}, protocol.ErrInvalid
	}
	items, err := connection.codexSkills(ctx)
	if err != nil {
		return codexSkill{}, err
	}
	for _, item := range items {
		if item.ID == id && item.Name == name && (!forPrompt || *item.Enabled) {
			return item, nil
		}
	}
	return codexSkill{}, errors.New("技能不可用，请刷新当前会话的技能列表")
}

func (connection *peer) codexSkillInput(ctx context.Context, block object) (object, error) {
	if len(block) != 3 || block["type"] != "skill" {
		return nil, protocol.ErrInvalid
	}
	item, err := connection.resolveCodexSkill(ctx, block, true)
	if err != nil {
		return nil, err
	}
	return object{"type": "skill", "name": item.Name, "path": item.path}, nil
}
