package hub

import capri "github.com/AgentsHarness/capri-hub/wire/session"

type bridgeSource interface {
	Subscribe() (ch chan capri.Event, unsubscribe func())
	Snapshot() capri.Status
	// LastSeq is the highest event seq the bus has assigned. It anchors a new
	// epoch: the hub seeds its up receiver with it, so the first live event is
	// LastSeq+1 and everything below is history the FE rebuilds from the host.
	LastSeq() uint64
}
