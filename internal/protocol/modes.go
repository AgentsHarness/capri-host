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

// ModeWriteError carries a reconciled snapshot when a native write can have
// partial effects. Ordinary validation failures do not replace saved modes.
type ModeWriteError struct {
	State capri.RuntimeModes
	Err   error
}

func (e *ModeWriteError) Error() string { return e.Err.Error() }
func (e *ModeWriteError) Unwrap() error { return e.Err }

type LivePermissionController interface {
	SetLivePermission(context.Context, string) (capri.RuntimeModes, error)
}

type LiveModeController interface {
	SetLiveModes(context.Context, capri.ModePatch) (capri.RuntimeModes, error)
}

// ModeRestorer populates runtime mode controls from stored native metadata
// without opening a live peer.
type ModeRestorer interface {
	RestoreModes(context.Context, HistorySource, *capri.RuntimeModes)
}

// PreviewSourceProvider lists local files whose metadata fingerprints the
// cached model/mode preview snapshot.
type PreviewSourceProvider interface {
	PreviewSources() []string
}

// CompleteModePreviewer signals that PreviewModes returns the full preset
// list so cached presets from earlier sessions are not merged over it.
type CompleteModePreviewer interface {
	CompleteModePreview() bool
}
