package rpc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (p *peer) codexMarketplace(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "list", "search":
		params := fields(input, "forceRefetch", "marketplaceKinds")
		method := "plugin/list"
		if input["action"] == "search" {
			method = "plugin/search"
			params = fields(input, "limit", "cursor", "searchTerm", "scope")
		}
		params["cwds"] = []string{p.cwd}
		return call(p.client, ctx, method, params)
	case "details":
		return call(p.client, ctx, "plugin/read", fields(input, "pluginName", "marketplacePath", "remoteMarketplaceName"))
	case "skill":
		return call(p.client, ctx, "plugin/skill/read", fields(input, "remoteMarketplaceName", "remotePluginId", "skillName"))
	case "shares":
		return call(p.client, ctx, "plugin/share/list", object{})
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) manageCodexMarketplace(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "add":
		return call(p.client, ctx, "marketplace/add", fields(input, "source", "refName", "sparsePaths"))
	case "remove":
		return call(p.client, ctx, "marketplace/remove", fields(input, "marketplaceName"))
	case "upgrade":
		return call(p.client, ctx, "marketplace/upgrade", fields(input, "marketplaceName"))
	}
	return nil, protocol.ErrInvalid
}

// Quote a single TOML key component: dots in a name must never select another
// setting, and keys from a hook inventory can be absolute Windows paths.
func tomlKey(name string) string {
	quoted, _ := json.Marshal(name)
	return string(quoted)
}

func (p *peer) manageCodexPlugin(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "install":
		return call(p.client, ctx, "plugin/install", fields(input, "pluginName", "marketplacePath", "remoteMarketplaceName"))
	case "uninstall":
		return call(p.client, ctx, "plugin/uninstall", fields(input, "pluginId"))
	case "reconcile":
		return call(p.client, ctx, "plugin/reconcile", fields(input, "reason"))
	case "toggle":
		plugin := strings.TrimSpace(stdio.Text(input["pluginId"]))
		enabled, ok := input["enabled"].(bool)
		if !ok || plugin == "" {
			return nil, protocol.ErrInvalid
		}
		return p.writeCodexConfig(ctx, "", []object{configEdit("plugins."+tomlKey(plugin)+".enabled", enabled)}, true)
	case "share":
		return call(p.client, ctx, "plugin/share/save", fields(input, "pluginPath", "remotePluginId", "discoverability", "shareTargets"))
	case "targets":
		return call(p.client, ctx, "plugin/share/updateTargets", fields(input, "remotePluginId", "discoverability", "shareTargets"))
	case "checkout":
		return call(p.client, ctx, "plugin/share/checkout", fields(input, "remotePluginId"))
	case "unshare":
		return call(p.client, ctx, "plugin/share/delete", fields(input, "remotePluginId"))
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) codexApps(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "list":
		return p.threadCall(ctx, "app/list", fields(input, "limit", "cursor", "forceRefetch"))
	case "details":
		return p.threadCall(ctx, "app/read", fields(input, "appIds", "includeTools"))
	case "installed":
		return p.threadCall(ctx, "app/installed", fields(input, "forceRefresh"))
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) codexSkillsRoots(ctx context.Context, input object) (any, error) {
	roots := []string{}
	if input["action"] == "set" {
		for _, value := range stdio.List(input["extraRoots"]) {
			path := stdio.Text(value)
			if !filepath.IsAbs(path) {
				return nil, protocol.ErrInvalid
			}
			roots = append(roots, filepath.Clean(path))
		}
		if len(roots) == 0 {
			return nil, protocol.ErrInvalid
		}
	} else if input["action"] != "clear" {
		return nil, protocol.ErrInvalid
	}
	return call(p.client, ctx, "skills/extraRoots/set", object{"extraRoots": roots})
}

func codexHookName(item object) string {
	source := stdio.Text(item["source"])
	if source == "user" {
		source = "global"
	}
	// Multiple hooks can handle a single event. Resolve the revision again
	// before changing it without exposing its filesystem key to the browser.
	digest := sha256.Sum256([]byte(stdio.Text(item["key"]) + "\x00" + stdio.Text(item["currentHash"])))
	return fmt.Sprintf("%s/%s/%x", source, stdio.Text(item["eventName"]), digest[:8])
}

func (p *peer) manageCodexHook(ctx context.Context, input object) (any, error) {
	if input["action"] == "reload" {
		return p.writeCodexConfig(ctx, "", []object{}, true)
	}
	enabled, ok := input["enabled"].(bool)
	if !ok || actionName(input) != "toggle" {
		return nil, protocol.ErrInvalid
	}
	_, version, err := p.configSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	result, err := p.threadCall(ctx, "hooks/list", object{})
	if err != nil {
		return nil, err
	}
	for _, group := range stdio.List(result["data"]) {
		for _, entry := range stdio.List(stdio.Map(group)["hooks"]) {
			item := stdio.Map(entry)
			if codexHookName(item) != input["name"] {
				continue
			}
			key := stdio.Text(item["key"])
			if item["isManaged"] == true || key == "" {
				return nil, protocol.ErrUnsupported
			}
			edit := configEdit("hooks.state."+tomlKey(key)+".enabled", enabled)
			return p.writeCodexConfig(ctx, version, []object{edit}, true)
		}
	}
	return nil, protocol.ErrNotFound
}
