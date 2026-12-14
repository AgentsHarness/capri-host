package protocol

import (
	"context"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// HostQueue peers accept steering natively, but leave follow-ups with the
// Host until a settled event. ClearQueue returns the number of removed steers.
type HostQueue interface {
	Steer(context.Context, Prompt) (queued bool, err error)
	ClearQueue(context.Context) (int, error)
}

type QueueCommand struct {
	Action, ID, NewText string
	IDs                 []string
	ExpectedVersion     int64
	CheckVersion        bool
}

func (cmd QueueCommand) Capability() string {
	switch cmd.Action {
	case "edit":
		return capri.QueueEdit
	case "remove":
		return capri.QueueRemove
	case "clear":
		return capri.QueueClear
	case "reorder":
		return capri.QueueReorder
	case "interject":
		return capri.QueueInterject
	case "hold_edit", "release_edit":
		return capri.QueueEditLock
	}
	return ""
}
