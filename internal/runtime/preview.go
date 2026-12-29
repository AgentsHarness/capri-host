package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type previewFlight struct {
	done    chan struct{}
	catalog capri.ModelCatalog
	err     error
}

const previewSchemaVersion = 2

// Only public capabilities belong here. Current selections and grants belong
// to the session. Use file metadata, never the contents of credential files.
type previewSnapshot struct {
	Schema      int
	Source      string
	Models      []capri.CatalogModel
	Images      *bool
	Permissions []capri.ModeOption
	Presets     []capri.AgentPresetOption
	Plan        *bool
}

func (manager *Manager) previewSnapshot(driver protocol.Driver) (previewSnapshot, string) {
	source, ok := driver.(protocol.PreviewSourceProvider)
	if !ok {
		return previewSnapshot{}, ""
	}
	files := source.PreviewSources()
	if len(files) == 0 {
		return previewSnapshot{}, ""
	}
	hash := sha256.New()
	for _, file := range files {
		fmt.Fprintf(hash, "%q", file)
		if info, err := os.Stat(file); err == nil {
			fmt.Fprintf(hash, ":%d:%d", info.Size(), info.ModTime().UnixNano())
		}
	}
	key := fmt.Sprintf("%x", hash.Sum(nil))
	path := filepath.Join(filepath.Dir(manager.dir), "cache", "runtimes", filepath.Base(driver.Info().ID)+".json")
	var data previewSnapshot
	if info, err := os.Stat(path); err == nil && time.Since(info.ModTime()) < 7*24*time.Hour {
		if raw, err := os.ReadFile(path); err == nil && json.Unmarshal(raw, &data) == nil && data.Schema == previewSchemaVersion && data.Source == key {
			return data, path
		}
	}
	return previewSnapshot{Schema: previewSchemaVersion, Source: key}, path
}

func (manager *Manager) resolveModelDisplayName(driver protocol.Driver, modelID string) string {
	if modelID == "" {
		return ""
	}
	if driver != nil {
		if data, _ := manager.previewSnapshot(driver); len(data.Models) > 0 {
			for _, m := range data.Models {
				if m.ModelID == modelID && strings.TrimSpace(m.Name) != "" {
					return strings.TrimSpace(m.Name)
				}
			}
		}
	}
	var tuple []string
	if strings.HasPrefix(modelID, "[") && json.Unmarshal([]byte(modelID), &tuple) == nil && len(tuple) == 2 {
		if model := strings.TrimSpace(tuple[1]); model != "" {
			return model
		}
		if provider := strings.TrimSpace(tuple[0]); provider != "" {
			return provider
		}
	}
	return ""
}

func (manager *Manager) rememberPreview(driver protocol.Driver, models *capri.ModelCatalog, modes *capri.RuntimeModes) {
	manager.previewMu.Lock()
	defer manager.previewMu.Unlock()
	data, path := manager.previewSnapshot(driver)
	if path == "" {
		return
	}
	if models != nil && len(models.AvailableModels) > 0 {
		data.Models = append([]capri.CatalogModel(nil), models.AvailableModels...)
		for i := range data.Models {
			data.Models[i].ContextWindowSelection = 0
		}
		data.Images = models.SupportsImages
	}
	if modes != nil && len(modes.Options) > 0 {
		data.Permissions = append([]capri.ModeOption(nil), modes.Options...)
		for i := range data.Permissions {
			data.Permissions[i].DuringTurn = false
		}
		data.Presets = modes.AgentPresets
		if len(data.Presets) == 0 {
			data.Plan = new(modes.Plan != nil)
		}
	}
	dir := filepath.Dir(path)
	if os.MkdirAll(dir, 0700) != nil {
		return
	}
	tmp, err := os.CreateTemp(dir, ".capabilities-*")
	if err != nil {
		return
	}
	defer os.Remove(tmp.Name())
	err = json.NewEncoder(tmp).Encode(data)
	if tmp.Close() == nil && err == nil {
		_ = os.Rename(tmp.Name(), path)
	}
}

func (manager *Manager) previewModels(ctx context.Context, driver protocol.Driver) (capri.ModelCatalog, error) {
	models, err := driver.(protocol.ModelPreviewer).Preview(ctx)
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	data, _ := manager.previewSnapshot(driver)
	complete, ok := driver.(protocol.CompleteModelPreviewer)
	if models.AvailableModels == nil || !ok || !complete.CompleteModelPreview() {
		seen := make(map[string]bool)
		for _, row := range models.AvailableModels {
			seen[row.ModelID] = true
		}
		for _, row := range data.Models {
			if !seen[row.ModelID] {
				models.AvailableModels = append(models.AvailableModels, row)
			}
		}
	}
	if data.Images != nil {
		models.SupportsImages = data.Images
	}
	if len(models.AvailableModels) == 0 {
		if fallback, ok := driver.(protocol.ModelDiscoverer); ok {
			discovered, err := manager.discoverModels(ctx, driver, fallback)
			if err != nil {
				return capri.ModelCatalog{}, err
			}
			models = discovered
		}
	}
	return normalizeCatalog(models), nil
}

func (manager *Manager) discoverModels(ctx context.Context, driver protocol.Driver, fallback protocol.ModelDiscoverer) (capri.ModelCatalog, error) {
	id := driver.Info().ID
	manager.previewMu.Lock()
	if flight := manager.previewFlights[id]; flight != nil {
		manager.previewMu.Unlock()
		select {
		case <-ctx.Done():
			return capri.ModelCatalog{}, ctx.Err()
		case <-flight.done:
			return flight.catalog, flight.err
		}
	}
	flight := &previewFlight{done: make(chan struct{})}
	if manager.previewFlights == nil {
		manager.previewFlights = make(map[string]*previewFlight)
	}
	manager.previewFlights[id] = flight
	manager.previewMu.Unlock()

	defer func() {
		manager.previewMu.Lock()
		delete(manager.previewFlights, id)
		close(flight.done)
		manager.previewMu.Unlock()
	}()
	fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	catalog, err := fallback.DiscoverModels(fetchCtx)
	if err == nil && len(catalog.AvailableModels) > 0 {
		manager.rememberPreview(driver, &catalog, nil)
	}
	flight.catalog, flight.err = catalog, err
	return catalog, err
}

func (manager *Manager) previewModes(ctx context.Context, driver protocol.Driver, cwd string) (capri.RuntimeModes, error) {
	var modes capri.RuntimeModes
	var err error
	if p, ok := driver.(protocol.CwdModePreviewer); ok && cwd != "" {
		modes, err = p.PreviewModesForCwd(ctx, cwd)
	} else {
		modes, err = driver.(protocol.ModePreviewer).PreviewModes(ctx)
	}
	if err != nil {
		return modes, err
	}
	data, _ := manager.previewSnapshot(driver)
	if len(data.Permissions) > 0 {
		modes.Options = data.Permissions
	}
	complete, ok := driver.(protocol.CompleteModePreviewer)
	if len(data.Presets) > 0 && (len(modes.AgentPresets) == 0 || !ok || !complete.CompleteModePreview()) {
		modes.AgentPresets = data.Presets
	}
	for _, preset := range modes.AgentPresets {
		if preset.ID == modes.AgentPreset {
			modes.Plan = nil
			if preset.SupportsPlan {
				modes.Plan = new(false)
			}
		}
	}
	if data.Plan != nil && !*data.Plan {
		modes.Plan = nil
	}
	return modes, nil
}

// Populate a missing snapshot using the connection opened for a real send.
// An optional catalog failure must not change the outcome of session creation.
func (manager *Manager) capturePreview(ctx context.Context, driver protocol.Driver, peer protocol.Peer, models *capri.ModelCatalog) {
	data, path := manager.previewSnapshot(driver)
	if path == "" {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if reader, ok := peer.(protocol.Models); ok && models == nil && (len(data.Models) == 0 || data.Images == nil && driver.Info().Capabilities[capri.ImageHandshake]) {
		if catalog, err := reader.Models(ctx); err == nil {
			models = &catalog
		}
	}
	var modes *capri.RuntimeModes
	if reader, ok := peer.(protocol.ModeController); ok && len(data.Permissions) == 0 {
		if state, err := reader.Modes(ctx, capri.ModePatch{}); err == nil {
			modes = &state
		}
	}
	if modes != nil || models != nil {
		manager.rememberPreview(driver, models, modes)
	}
}
