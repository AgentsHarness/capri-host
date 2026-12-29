package grok

import (
	"context"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// normalizeMCPServers unwraps an x.ai/mcp/list reply into a []any of server
// entries, accepting three shapes: {servers:[…]} at the top level, an
// ExtMethodResult envelope {result:{servers:[…]}}, or a bare result array
// ({result:[…]}). Bare-string entries (server names) become {name: …};
// object entries pass through untouched.
func normalizeMCPServers(res map[string]any) ([]any, error) {
	raw, err := nativeList(res, "servers")
	if err != nil {
		return nil, err
	}
	out := make([]any, 0, len(raw))
	for _, item := range raw {
		if item == nil {
			continue
		}
		if name, ok := item.(string); ok {
			out = append(out, map[string]any{"name": name})
			continue
		}
		out = append(out, item)
	}
	return out, nil
}

func (d *Driver) handlePermissionsReset(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	res, err := d.PermissionsReset(ctx, req.SessionID)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_x.ai/permissions/reset", Err: err}
	}
	return map[string]any{"ok": true, "result": res}, nil
}

func (d *Driver) handleAgentRestart(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Minute)
	defer cancel()
	if err := d.RestartAgent(ctx); err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	return map[string]any{"ok": true}, nil
}

func (d *Driver) handleSchedulerDelete(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		TaskID string `json:"taskId"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.TaskID == "" {
		return nil, badRequest("需要 taskId")
	}
	res, err := d.SchedulerDelete(ctx, req.SessionID, body.TaskID)
	if err != nil {
		return nil, &protocol.MethodError{Method: "scheduler/delete", Err: err}
	}
	return map[string]any{"ok": true, "result": res}, nil
}
