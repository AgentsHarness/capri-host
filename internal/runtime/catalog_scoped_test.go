package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type runtimeScopedDriver struct {
	queueDriver
}

func (d *runtimeScopedDriver) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{
		ID:        "scoped",
		Name:      "Scoped",
		Available: true,
		Capabilities: map[string]bool{
			capri.CatalogSettings: true,
			capri.CatalogHooks:    true,
		},
	}
}

func (d *runtimeScopedDriver) SessionExtensions() []protocol.Extension {
	return []protocol.Extension{
		{
			Name:          "settings/read",
			Capability:    capri.CatalogSettings,
			RuntimeScoped: true,
			Run: func(_ context.Context, _ protocol.HistorySource, _ json.RawMessage) (any, error) {
				return map[string]any{"readonly": true}, nil
			},
		},
		{
			Name:       "hooks/list",
			Capability: capri.CatalogHooks,
			Run: func(_ context.Context, _ protocol.HistorySource, _ json.RawMessage) (any, error) {
				return map[string]any{"hooks": []any{}}, nil
			},
		},
	}
}

func TestCatalogRuntimeScopedResolution(t *testing.T) {
	m := newTestManager(t.TempDir(), &runtimeScopedDriver{})
	t.Cleanup(m.Shutdown)

	res, err := m.RunCatalogExtension(t.Context(), capri.Target{}, "scoped", "settings/read", nil)
	if err != nil {
		t.Fatalf("expected runtime-scoped settings/read to succeed, got %v", err)
	}
	if res.(map[string]any)["readonly"] != true {
		t.Fatalf("unexpected result: %#v", res)
	}
	if _, err := m.ResolveCatalogExtension("", "scoped", "hooks/list"); !errors.Is(err, protocol.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for non-RuntimeScoped catalog action without sessionId, got %v", err)
	}
}
