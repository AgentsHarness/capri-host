package runtime

import (
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Record is the on-disk Host index. Keep its JSON keys stable across upgrades.
type Record struct {
	NativeReplay bool                `json:"nativeReplay,omitempty"`
	ID           string              `json:"sessionId"`
	Runtime      string              `json:"runtimeId"`
	Cwd          string              `json:"cwd"`
	NativeID     string              `json:"nativeId"`
	File         string              `json:"file,omitempty"`
	Persisted    bool                `json:"persisted,omitempty"`
	Title        string              `json:"title,omitempty"`
	Created      int64               `json:"created"`
	Updated      int64               `json:"updated"`
	Model        string              `json:"model,omitempty"`
	Plan         *bool               `json:"plan,omitempty"`
	Permission   string              `json:"permission,omitempty"`
	Effort       string              `json:"effort,omitempty"`
	Fast         *bool               `json:"fast,omitempty"`
	Context      *capri.ContextUsage `json:"context,omitempty"`
	API          string              `json:"api,omitempty"`
	FirstTokenMs int64               `json:"firstTokenMs,omitempty"`
	TimedTurns   int64               `json:"timedTurns,omitempty"`
	StatsBytes   int64               `json:"statsBytes,omitempty"`
}

func (r Record) source(limit int64) protocol.HistorySource {
	return protocol.HistorySource{ID: r.ID, Cwd: r.Cwd, NativeID: r.NativeID, File: r.File, Limit: limit}
}

func (r *Record) applyNative(title string, updated, size int64) {
	if r.StatsBytes != size {
		r.Model, r.Effort, r.API, r.Context = "", "", "", nil
		r.Fast = nil
	}
	r.Title, r.Updated, r.StatsBytes, r.Persisted = title, max(r.Updated, updated), size, true
}

func (r Record) options() protocol.OpenOptions {
	return protocol.OpenOptions{ID: r.ID, Cwd: r.Cwd, NativeID: r.NativeID, File: r.File,
		RequireFile: r.Persisted, Model: r.Model, Effort: r.Effort, Fast: r.Fast, Permission: r.Permission, Plan: r.Plan}
}

func (r *Record) attach(result protocol.OpenResult) {
	r.Fast = result.Fast
	if result.NativeID != "" {
		r.NativeID = result.NativeID
	}
	if result.File != "" {
		r.File = result.File
	}
	if result.Model != "" {
		if r.Model != result.Model {
			r.Context = nil
		}
		r.Model = result.Model
	}
	if result.Model != "" || result.Effort != "" {
		r.Effort = result.Effort
	}
	if result.API != "" {
		r.API = result.API
	}
	if result.WindowSize > 0 {
		window := &capri.ContextUsage{Size: result.WindowSize}
		if r.Context != nil {
			window.Used = r.Context.Used
		}
		r.Context = window
	}
}
