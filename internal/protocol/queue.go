package protocol

import "context"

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
}
