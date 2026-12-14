package protocol

import "context"

// Command contains only public completion metadata, never the extension path.
type Command struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Source      string `json:"source,omitempty"`
}

type Commands interface {
	Commands(context.Context) ([]Command, error)
}
