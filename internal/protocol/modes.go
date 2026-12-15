package protocol

import (
	"context"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// A draft may inspect presets without creating a persistent session. An
// empty patch on a live peer reads the actual native state.
type ModePreviewer interface {
	PreviewModes(context.Context) (capri.RuntimeModes, error)
}

// A per-turn override needs to survive removal of the idle connection.
// Native profiles that persist their own selection return an empty string.
type PermissionOverride interface {
	PermissionOverride() string
}

type ModeController interface {
	Modes(context.Context, capri.ModePatch) (capri.RuntimeModes, error)
}
