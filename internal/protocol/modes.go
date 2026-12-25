package protocol

import (
	"context"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Drafts inspect presets without starting an Agent. An
// empty patch on a live peer reads the actual native state.
type ModePreviewer interface {
	PreviewModes(context.Context) (capri.RuntimeModes, error)
}

type CwdModePreviewer interface {
	PreviewModesForCwd(context.Context, string) (capri.RuntimeModes, error)
}

// RestoredMode reports the effective settings from the saved overrides without
// opening a peer. Leave permission empty if only the native session knows it.
type RestoredMode interface {
	RestoredMode(capri.ModePatch) capri.ModePatch
}

type SessionControls interface {
	RestoreControls(context.Context, HistorySource) (capri.ModelCatalog, capri.ModePatch)
}

// Per-turn overrides survive idle eviction. Profiles that persist their
// own mode choices return an empty patch.
type ModeOverrides interface {
	ModeOverrides() capri.ModePatch
}

type ModeController interface {
	Modes(context.Context, capri.ModePatch) (capri.RuntimeModes, error)
}

type LivePermissionController interface {
	SetLivePermission(context.Context, string) (capri.RuntimeModes, error)
}

type LiveModeController interface {
	SetLiveModes(context.Context, capri.ModePatch) (capri.RuntimeModes, error)
}
