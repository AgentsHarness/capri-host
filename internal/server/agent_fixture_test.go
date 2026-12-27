package server

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/adapters/grok"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Transport fixtures exercise the raw agent (including synthetic IDs such
// as sess-1). The ownership and authorization tests use runtime.Manager.
type agentFixture struct{ *grok.Driver }

func testAgent(b *acp.Bridge) agentFixture { return agentFixture{&grok.Driver{Bridge: b}} }

func (f agentFixture) RunSessionExtension(ctx context.Context, target capri.Target, _ string, action protocol.Extension, raw json.RawMessage) (any, error) {
	return action.Run(ctx, protocol.HistorySource{ID: target.SessionID, NativeID: target.SessionID, Cwd: target.Cwd}, raw)
}

func (f agentFixture) ResolveCatalogExtension(_, _, actionName string) (protocol.Extension, error) {
	for _, action := range f.SessionExtensions() {
		if strings.HasPrefix(action.Capability, "catalog.") && action.Name == actionName {
			return action, nil
		}
	}
	return protocol.Extension{}, protocol.ErrUnsupported
}

func (f agentFixture) RunCatalogExtension(ctx context.Context, target capri.Target, _ string, actionName string, raw json.RawMessage) (any, error) {
	action, err := f.ResolveCatalogExtension(target.SessionID, "", actionName)
	if err != nil {
		return nil, err
	}
	if state := f.SessionStateOf(target.SessionID); state != nil && target.Cwd == "" {
		target.Cwd = state.Cwd
	}
	return f.RunSessionExtension(ctx, target, "", action, raw)
}

func (f agentFixture) RunProviderExtension(ctx context.Context, action protocol.ProviderAction, req protocol.ExtensionRequest) (map[string]any, error) {
	req.Capabilities = f.Info().Capabilities
	if req.SessionID == "" && action.ActiveSession != nil {
		req.SessionID = action.ActiveSession(req.Cwd)
	}
	if req.SessionID != "" {
		if state := f.SessionStateOf(req.SessionID); state != nil {
			req.SessionCwd = state.Cwd
		}
		req.SetModel = func(model, effort string, window uint64) (string, error) {
			return f.SetModel(ctx, req.SessionID, model, effort, window)
		}
	}
	return action.Run(ctx, req)
}
