package acp

import (
	"context"
	"slices"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type commandSnapshot struct {
	items []protocol.Command
	read  bool
}

func commandRows(result any, key string) ([]any, bool) {
	data, _ := result.(map[string]any)
	rows, ok := pick([]map[string]any{data, nestedResultMap(data)}, key).([]any)
	return rows, ok
}

func advertisedCommands(rows []any) []protocol.Command {
	items := make([]protocol.Command, 0, len(rows))
	for _, raw := range rows {
		row, _ := raw.(map[string]any)
		meta, _ := row["_meta"].(map[string]any)
		input, _ := row["input"].(map[string]any)
		item := protocol.Command{Name: modelText(row, "name"), Description: modelText(row, "description"),
			Source: "runtime", ArgHint: modelText(input, "hint"), QualifiedName: modelText(meta, "qualifiedName"), Scope: modelText(meta, "scope")}
		if item.ArgHint == "" {
			item.ArgHint = modelText(row, "input", "argHint")
		}
		if item.QualifiedName != "" || meta["bareName"] != nil || item.Scope != "" && meta["path"] != nil {
			item.Source = "skill"
		} else if meta["workflowSource"] != nil || meta["workflowPath"] != nil {
			item.Source = "workflow"
		}
		aliases, _ := row["aliases"].([]any)
		for _, rawAlias := range aliases {
			if alias, ok := rawAlias.(string); ok {
				item.Aliases = append(item.Aliases, alias)
			}
		}
		items = append(items, item)
	}
	return protocol.PublicCommands(items)
}

// An announcement can arrive before session/new returns. Keep the latest
// complete list (including an empty one) until the attachment goes away.
func (b *Bridge) recordCommands(id string, rows []any) []any {
	items := advertisedCommands(rows)
	b.mu.Lock()
	if b.commandUpdates == nil {
		b.commandUpdates = make(map[string]*commandSnapshot)
	}
	b.commandUpdates[id] = &commandSnapshot{items: items}
	b.mu.Unlock()
	// Old clients read input.hint and expect the ACP array shape.
	public := make([]any, 0, len(items))
	for _, item := range items {
		row := map[string]any{"name": item.Name, "description": item.Description, "source": item.Source,
			"invocation": item.Invocation, "id": item.ID}
		if item.ArgHint != "" {
			row["input"] = map[string]any{"hint": item.ArgHint}
			row["argHint"] = item.ArgHint
		}
		if len(item.Aliases) > 0 {
			row["aliases"] = item.Aliases
		}
		if item.QualifiedName != "" {
			row["qualifiedName"] = item.QualifiedName
		}
		if item.Scope != "" {
			row["scope"] = item.Scope
		}
		public = append(public, row)
	}
	return public
}

// Active skills already have their exact spelling in the advertisement. Only
// synthesize active names for older providers without a command catalog.
func supplementalSkills(rows []any, hasCatalog bool) []protocol.Command {
	var items []protocol.Command
	for _, raw := range rows {
		row, _ := raw.(map[string]any)
		if row["user_invocable"] == false || row["userInvocable"] == false {
			continue
		}
		enabled := row["enabled"] != false
		if hasCatalog && enabled {
			continue
		}
		name, scope := modelText(row, "name"), modelText(row, "scope")
		prefix := modelText(row, "plugin_name", "pluginName", "scope")
		qualified := modelText(row, "qualifiedName", "qualified_name")
		if qualified == "" && prefix != "" {
			qualified = strings.ToLower(prefix + ":" + name)
		}
		items = append(items, protocol.Command{Name: name, Source: "skill", Scope: scope, QualifiedName: qualified, Enabled: &enabled,
			Description: modelText(row, "short_description", "description"), ArgHint: modelText(row, "argument_hint", "argumentHint")})
	}
	return items
}

func (b *Bridge) CommandCatalog(ctx context.Context, id string, includeSkills bool) ([]protocol.Command, error) {
	b.mu.Lock()
	s := b.sessions[id]
	if s == nil {
		b.mu.Unlock()
		return nil, protocol.ErrNotFound
	}
	cwd, unloaded := s.Cwd, s.unloaded
	if b.commandUpdates == nil {
		b.commandUpdates = make(map[string]*commandSnapshot)
	}
	previous := b.commandUpdates[id]
	if previous == nil {
		previous = &commandSnapshot{read: true}
		b.commandUpdates[id] = previous
	}
	read := previous.read
	b.mu.Unlock()
	if unloaded {
		if _, err := b.LoadSession(ctx, id, cwd); err != nil {
			return nil, err
		}
	}
	var items []protocol.Command
	var listErr error
	if read {
		var result any
		result, listErr = b.XaiCall(ctx, "x.ai/commands/list", map[string]any{"sessionId": id})
		if rows, ok := commandRows(result, "commands"); ok {
			items = advertisedCommands(rows)
		}
	}
	// skills/list can itself publish a new announcement. Never call it from
	// the notification handler, and prefer that snapshot to an in-flight read.
	var skills any
	var skillErr error
	if includeSkills {
		skills, skillErr = b.XaiCall(ctx, "x.ai/skills/list", map[string]any{"sessionId": id, "cwd": cwd})
	}
	b.mu.Lock()
	latest := b.commandUpdates[id]
	if b.sessions[id] != s || s.Cwd != cwd || s.unloaded || latest == nil {
		b.mu.Unlock()
		return nil, protocol.ErrConflict
	}
	if latest != previous || !read {
		items = latest.items
	}
	latest.read = true
	b.mu.Unlock()
	rows, ok := commandRows(skills, "skills")
	if items == nil && !ok {
		if listErr != nil {
			return nil, listErr
		}
		if skillErr != nil {
			return nil, skillErr
		}
		return nil, protocol.ErrUnsupported
	}
	return mergeSkills(items, rows), nil
}

func mergeSkills(items []protocol.Command, rows []any) []protocol.Command {
	supplement := supplementalSkills(rows, items != nil)
	// A toggle can be visible on disk before the session actor refreshes.
	// A disabled skill always wins over an older advertisement of that skill.
	disabled := make(map[string]bool)
	for _, skill := range supplement {
		if !*skill.Enabled {
			disabled[strings.ToLower(skill.Name)] = true
			if skill.QualifiedName != "" {
				disabled[strings.ToLower(skill.QualifiedName)] = true
			}
		}
	}
	items = slices.DeleteFunc(slices.Clone(items), func(c protocol.Command) bool {
		return c.Source == "skill" && (disabled[strings.ToLower(c.Name)] || disabled[strings.ToLower(c.QualifiedName)])
	})
	return append(items, supplement...)
}
