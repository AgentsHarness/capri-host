//go:build !unix

package rpc

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// DSH uses a named semaphore on Windows instead of session.lock.
func (*Driver) supportsDSHDelete() bool { return false }

func (*Driver) deleteArchivedDSH(context.Context, protocol.HistorySource) error {
	return protocol.ErrUnsupported
}
