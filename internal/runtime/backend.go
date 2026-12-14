package runtime

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// NativeBackend owns its own session IDs, roster, queue, history and terminal
// events. It is the optional provider for opaque pre-Capri IDs. Ordinary
// drivers use the Host's session implementation and need only Driver + Peer.
type NativeBackend interface {
	protocol.Driver
	protocol.Sessions
	AgentProcesses() map[int]string
	SetHostName(string)
	Shutdown()
	WorkspaceSummaries(context.Context, *int) (any, error)
}
