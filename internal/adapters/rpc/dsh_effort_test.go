package rpc

import (
	"errors"
	"slices"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestDSHProviderDefaultIsScopedToTheActiveSelector(t *testing.T) {
	connection := &peer{}
	selectModel := func(model string, current any, options ...any) capri.ModelCatalog {
		t.Helper()
		connection.setOptions(object{"configOptions": []any{
			object{"id": "model", "currentValue": model, "options": []any{object{"value": ""}, object{"value": "alpha"}, object{"value": "beta"}}},
			object{"id": "reasoning_effort", "currentValue": current, "options": options},
		}})
		return connection.dshModels()
	}
	provider := object{"value": "", "name": "Provider default"}
	catalog := selectModel("alpha", "", provider, object{"group": "levels", "options": []any{
		object{"value": "default"}, object{"value": "provider-default"}, object{"value": "provider-default-2"}, object{"value": " high "},
	}}, provider)
	want := []string{"provider-default-3", "default", "provider-default", "provider-default-2", " high "}
	if len(catalog.AvailableModels) != 2 || catalog.ReasoningEffort != want[0] || catalog.AvailableModels[0].DefaultEffort != want[0] ||
		!slices.Equal(catalog.AvailableModels[0].ReasoningEfforts, want) || len(catalog.AvailableModels[1].ReasoningEfforts) != 0 {
		t.Fatal("provider default collided with an opaque option or escaped the active model", catalog)
	}
	for i, value := range want {
		native := value
		if i == 0 {
			native = ""
		}
		if got, err := connection.dshEffortValue("alpha", value); err != nil || got != native {
			t.Fatalf("%q mapped to %q, want %q: %v", value, got, native, err)
		}
	}
	if _, err := connection.dshEffortValue("beta", want[0]); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal("decoded the alias for the wrong model", err)
	}
	catalog = selectModel("beta", "default", object{"value": "default"}, object{"name": "Provider default"}, object{"value": nil})
	if catalog.ReasoningEffort != "default" || !slices.Equal(catalog.AvailableModels[1].ReasoningEfforts, []string{"default"}) {
		t.Fatal("fabricated a selector for missing or non-string values", catalog)
	}
	if value, err := connection.dshEffortValue("beta", "default"); err != nil || value != "default" {
		t.Fatal("a native default was cleared", value, err)
	}
	if _, err := connection.dshEffortValue("beta", want[0]); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatal("accepted a stale alias", err)
	}
	if catalog := selectModel("beta", nil, provider, object{"value": "default"}); catalog.ReasoningEffort != "" || catalog.AvailableModels[1].DefaultEffort != "provider-default" {
		t.Fatal("inferred a current choice from a missing currentValue", catalog)
	}
}
