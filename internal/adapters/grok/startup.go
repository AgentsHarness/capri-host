package grok

import (
	"context"
	"path/filepath"
	"sync"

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
	return &Driver{Bridge: acp.NewBridgeOn(acp.GrokConfig{
		Bin: bin, HostID: cfg.HostID, HostName: cfg.HostName,
		LastSessionFile:        filepath.Join(config.Dir(), "last-session.json"),
		ResidentCap:            cfg.ResidentCap,
		GrokProcessIdleTimeout: cfg.GrokProcessIdleTimeout,
		UsageLedgerOn:          !cfg.UsageLedgerDisabled(), SpawnEnv: cfg.AgentEnv(),
	}, bus)}
}

// Both workers use native files or inspect an existing process. Boot is demand-driven.
func (d *Driver) RunBackground(ctx context.Context) {
	if d.Bridge == nil || ctx.Err() != nil {
		return
	}
	var workers sync.WaitGroup
	workers.Go(func() { d.RunIdleUnload(ctx) })
	workers.Go(func() { d.RunUsageLedgerSync(ctx) })
	workers.Wait()
}
