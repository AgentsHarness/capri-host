package server

import (
	"context"
	"encoding/json"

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
