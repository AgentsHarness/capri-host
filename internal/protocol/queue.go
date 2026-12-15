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

// QueueAdmission returns once input is accepted or refused. A transport that
// waits for turn completion must keep using asynchronous prompt dispatch.
type QueueAdmission interface {
	AdmitQueuedPrompt(context.Context, capri.PromptRequest) error
}

// QueueController is implemented by the owner of a mutable queue.
type QueueController interface {
	ControlQueue(context.Context, string, QueueCommand) error
}

// Interjector inserts text into a running turn independently of queue edits.
type Interjector interface {
	Interject(context.Context, capri.QueueRequest, string) (any, error)
}
