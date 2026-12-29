// Package adapters assembles the drivers compiled into the Host.
package adapters

import (
	"github.com/AgentsHarness/capri-host/internal/adapters/grok"
	"github.com/AgentsHarness/capri-host/internal/adapters/opencode"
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
	var drivers []protocol.Driver
	for _, id := range []string{"agy", "codex", "dsh", "grok", "opencode", "pi"} {
		drivers = append(drivers, Builtin(cfg, bus, id))
	}
	return drivers
}

// Discover probes missing agents using the latest saved command overrides.
func Discover(cfg config.Config, bus *eventbus.EventBus) func(string) protocol.Driver {
	return func(id string) protocol.Driver {
		file, err := config.LoadFile()
		if err != nil {
			return nil
		}
		return Builtin(cfg.WithRuntimeCommands(file), bus, id)
	}
}

func Builtin(cfg config.Config, bus *eventbus.EventBus, id string) protocol.Driver {
	switch id {
	case "agy":
		return &rpc.Driver{Kind: id, Bin: stdio.Find(cfg.AGYBin), Env: cfg.AgentEnv()}
	case "codex":
		return &rpc.Driver{Kind: id, Bin: stdio.Find(cfg.CodexBin), Env: cfg.AgentEnv()}
	case "dsh":
		return &rpc.Driver{Kind: id, Bin: stdio.Find(cfg.DSHBin), Env: cfg.AgentEnv()}
	case "grok":
		return grok.New(cfg, bus)
	case "opencode":
		return opencode.New(stdio.Find(cfg.OpenCodeBin), cfg.AgentEnv())
	case "pi":
		return pi.Driver{Bin: stdio.Find(cfg.PiBin), LaunchPath: new(stdio.LaunchPath), Env: cfg.AgentEnv(),
			SessionsDir: cfg.PiSessionsDir, ApprovalExtension: cfg.PiApprovalExtension}
	}
	return nil
}
