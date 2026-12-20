package rpc

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Preview runs outside the session pool. Closing a probe must never detach a
// live peer, and its temporary model selections must never reach that peer.
func (driver *Driver) Preview(ctx context.Context) (capri.ModelCatalog, error) {
	if driver.Kind == "codex" {
		client, _, err := driver.spawn(ctx)
		if err != nil {
			return capri.ModelCatalog{}, err
		}
		defer client.Close()
		reply, err := call(client, ctx, "config/read", object{})
		if err != nil {
			return capri.ModelCatalog{}, err
		}
		config := stdio.Map(reply["config"])
		probe := peer{client: client, model: stdio.Text(config["model"]), effort: stdio.Text(config["model_reasoning_effort"])}
		probe.codex.fast = new(codexFastTier(config["service_tier"]))
		return probe.codexModels(ctx)
	}

	// Reuse the discovery pass for creation, validation and confirmation, even
	// when several sessions request the same ACP profile concurrently.
	driver.previewMu.Lock()
	defer driver.previewMu.Unlock()
	if err := ctx.Err(); err != nil {
		return capri.ModelCatalog{}, err
	}
	if time.Since(driver.previewAt) < time.Minute {
		return driver.preview, nil
	}
	catalog, err := driver.previewDSH(ctx)
	if err == nil {
		driver.preview, driver.previewAt = catalog, time.Now()
	}
	return catalog, err
}

func (driver *Driver) previewDSH(ctx context.Context) (capri.ModelCatalog, error) {
	dir, err := os.MkdirTemp("", "capri-dsh-preview-*")
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	defer os.RemoveAll(dir)
	// ACP flushes session/new immediately. Hide persistence from the agent
	// loop, disable projection writes and place the required backing store
	// under the probe's temporary directory as a fallback.
	patch := filepath.Join(dir, "preview.yml")
	overlay := fmt.Sprintf(`- id: agent-loop
  isolate: {sessionPersistence: true}
- id: capri-acp
  config: {preview: true}
- id: session-projection-cache
  disabled: true
- id: session-persistence-jsonl
  config: {root: %q}
- id: session-telemetry-otel
  disabled: true
`, filepath.Join(dir, "sessions"))
	if err := os.WriteFile(patch, []byte(overlay), 0600); err != nil {
		return capri.ModelCatalog{}, err
	}
	harness, cleanup, err := harnessPatch()
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	defer cleanup()
	client, images, err := driver.spawn(ctx, "--patch", harness, "--patch", patch)
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	defer client.Close()
	probe := peer{driver: driver, client: client, images: images}
	if err := probe.openDSH(ctx, dir, ""); err != nil {
		return capri.ModelCatalog{}, err
	}
	catalog, err := probe.currentDSHModels(ctx)
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	for i := range catalog.AvailableModels {
		row := &catalog.AvailableModels[i]
		if row.ModelID == catalog.CurrentModelID {
			row.DefaultEffort = catalog.ReasoningEffort
			continue
		}
		if err := probe.setDSHModel(ctx, row.ModelID, ""); err != nil {
			var rejected *stdio.Rejection
			if errors.As(err, &rejected) {
				continue
			}
			return capri.ModelCatalog{}, err
		}
		if probe.model == row.ModelID {
			if err := probe.describeDSHModel(ctx, row); err != nil {
				return capri.ModelCatalog{}, err
			}
			readDSHEfforts(row, probe.options)
			row.DefaultEffort = probe.effort
		}
	}
	driver.previewModes = capri.RuntimeModes{}
	if modes, err := probe.Modes(ctx, capri.ModePatch{}); err == nil {
		driver.previewModes = modes
	}
	return catalog, nil
}

func (connection *peer) dshCatalog(ctx context.Context) (capri.ModelCatalog, error) {
	live, err := connection.currentDSHModels(ctx)
	if err != nil || len(live.AvailableModels) < 2 {
		return live, err
	}
	preview, err := connection.driver.Preview(ctx)
	if err != nil {
		// A failed secondary probe must not hide the live session's controls.
		return live, ctx.Err()
	}
	byID := make(map[string]capri.CatalogModel, len(preview.AvailableModels))
	for _, row := range preview.AvailableModels {
		byID[row.ModelID] = row
	}
	for i := range live.AvailableModels {
		row := &live.AvailableModels[i]
		info, ok := byID[row.ModelID]
		if !ok {
			continue
		}
		if row.ModelID == live.CurrentModelID {
			// A cached provider-default alias may now name a native effort.
			if row.DefaultEffort == "" && slices.Equal(row.EffortOptions, info.EffortOptions) {
				row.DefaultEffort = info.DefaultEffort
			}
			continue
		}
		row.DefaultEffort = info.DefaultEffort
		row.ContextWindow = info.ContextWindow
		row.SupportsImages = new(connection.images && info.SupportsImages != nil && *info.SupportsImages)
		row.SupportsReasoning = info.SupportsReasoning
		row.ReasoningEfforts = info.ReasoningEfforts
		row.EffortOptions = info.EffortOptions
	}
	return live, nil
}
