package grok

import (
	"context"
	"path/filepath"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/eventbus"
)

func New(cfg config.Config, bus *eventbus.EventBus) *Driver {
	bin := stdio.Find(cfg.GrokBin)
	if bin == "" {
		return &Driver{}
	}
	return &Driver{bin: bin, env: cfg.AgentEnv(), archives: newArchiveStore(filepath.Join(config.Dir(), "grok-archived.json")), Bridge: acp.NewBridgeOn(acp.GrokConfig{
		Bin: bin, HostID: cfg.HostID, HostName: cfg.HostName, WebClient: true,
		LastSessionFile:        filepath.Join(config.Dir(), "last-session.json"),
		ResidentCap:            cfg.ResidentCap,
		GrokProcessIdleTimeout: cfg.GrokProcessIdleTimeout,
		SpawnEnv:               cfg.AgentEnv(),
	}, bus)}
}

// Both workers use native files or inspect an existing process. Boot is demand-driven.
func (d *Driver) RunBackground(ctx context.Context) {
	if d.Bridge == nil || ctx.Err() != nil {
		return
	}
	d.RunIdleUnload(ctx)
}
