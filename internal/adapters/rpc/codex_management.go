package rpc

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (p *peer) readCodexMigration(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "detect":
		params := fields(input, "source", "migrationSource", "includeHome", "maxSessions", "maxSessionAgeDays")
		params["cwds"] = []string{p.cwd}
		result, err := call(p.client, ctx, "externalAgentConfig/detect", params)
		return stdio.RedactConfig(result), err
	case "history":
		return call(p.client, ctx, "externalAgentConfig/import/readHistories", object{})
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) changeCodexMigration(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "import":
		if len(stdio.List(input["migrationItems"])) == 0 {
			return nil, protocol.ErrInvalid
		}
		return call(p.client, ctx, "externalAgentConfig/import", fields(input, "migrationItems", "source", "migrationSource", "providerId"))
	case "record":
		return call(p.client, ctx, "externalAgentConfig/import/recordHistory", fields(input, "itemTypeResults", "providerId"))
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) readCodexDiagnostics(ctx context.Context, input object) (any, error) {
	if actionName(input) != "diagnostics" {
		return nil, protocol.ErrInvalid
	}
	result, err := call(p.client, ctx, "server/diagnostics", object{})
	return stdio.RedactConfig(result), err
}

func (p *peer) changeCodexDiagnostics(ctx context.Context, input object) (any, error) {
	params := fields(input, "classification", "reason", "tags", "includeLogs")
	if strings.TrimSpace(stdio.Text(params["classification"])) == "" {
		return nil, protocol.ErrInvalid
	}
	switch actionName(input) {
	case "save":
		path := stdio.Text(input["savePath"])
		if !filepath.IsAbs(path) {
			return nil, protocol.ErrInvalid
		}
		params["savePath"] = path
		return p.threadCall(ctx, "feedback/save", params)
	case "upload":
		return p.threadCall(ctx, "feedback/upload", params)
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) readCodexEnvironments(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "info":
		return call(p.client, ctx, "environment/info", fields(input, "environmentId"))
	case "status":
		return call(p.client, ctx, "environment/status", fields(input, "environmentId"))
	case "readiness":
		return call(p.client, ctx, "windowsSandbox/readiness", object{})
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) changeCodexEnvironments(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "add":
		return call(p.client, ctx, "environment/add", fields(input, "environmentId", "execServerUrl", "connectTimeoutMs", "skills"))
	case "setup":
		return call(p.client, ctx, "windowsSandbox/setupStart", object{"mode": input["mode"], "cwd": p.cwd})
	}
	return nil, protocol.ErrInvalid
}
