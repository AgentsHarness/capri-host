package grok

import (
	"context"
	"log"
	"path/filepath"
	"sync"
	"time"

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
		LastSessionFile: filepath.Join(config.Dir(), "last-session.json"),
		ResidentCap:     cfg.ResidentCap, UsageLedgerOn: !cfg.UsageLedgerDisabled(), SpawnEnv: cfg.AgentEnv(),
	}, bus)}
}

// RunBackground warms the shared process without opening a conversation.
// The idle and ledger workers use the Host lifetime, independent of boot.
func (d *Driver) RunBackground(ctx context.Context) {
	if d.Bridge == nil || ctx.Err() != nil {
		return
	}
	var workers sync.WaitGroup
	workers.Go(func() { d.RunIdleUnload(ctx) })
	workers.Go(func() { d.RunUsageLedgerSync(ctx) })
	boot, cancel := context.WithTimeout(ctx, 2*time.Minute)
	err := d.Boot(boot)
	cancel()
	if err != nil && ctx.Err() == nil {
		log.Printf("[Capri-host] %s initial boot: %v", d.Info().ID, err)
	}
	workers.Wait()
}
