package server

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// coreAPI is the HTTP consumer's view of a Capri host, independent of
// optional provider controls. Drivers implement protocol.Driver + Peer.
type coreAPI interface {
	protocol.Sessions
	AgentProcesses() map[int]string
	Subscribe() (chan capri.Event, func())
	CreateSession(context.Context, capri.SessionConfig) (string, error)
}

type runtimeCatalog interface {
	RuntimeModels(context.Context, string, string) (capri.ModelCatalog, error)
}

type workspaceCatalog interface {
	WorkspaceSummaries(context.Context, *int) (any, error)
}
