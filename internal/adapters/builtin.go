// Package adapters assembles the drivers compiled into the Host.
package adapters

import (
	"github.com/AgentsHarness/capri-host/internal/adapters/grok"
	"github.com/AgentsHarness/capri-host/internal/adapters/pi"
	"github.com/AgentsHarness/capri-host/internal/adapters/rpc"
	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/eventbus"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Builtins includes unavailable drivers so the device can report their status.
// Drivers with a configured command only run when that command resolves.
func Builtins(cfg config.Config, bus *eventbus.EventBus) []protocol.Driver {
	return []protocol.Driver{
		&rpc.Driver{Kind: "codex", Bin: stdio.Find(cfg.CodexBin), Env: cfg.AgentEnv()},
		&rpc.Driver{Kind: "dsh", Bin: stdio.Find(cfg.DSHBin), Env: cfg.AgentEnv()},
		grok.New(cfg, bus),
		pi.Driver{Bin: stdio.Find(cfg.PiBin), Env: cfg.AgentEnv(), SessionsDir: cfg.PiSessionsDir, ApprovalExtension: cfg.PiApprovalExtension},
	}
}
