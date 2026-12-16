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

// Per-turn overrides survive idle eviction. Profiles that persist their
// own mode choices return an empty patch.
type ModeOverrides interface {
	ModeOverrides() capri.ModePatch
}

type ModeController interface {
	Modes(context.Context, capri.ModePatch) (capri.RuntimeModes, error)
}
