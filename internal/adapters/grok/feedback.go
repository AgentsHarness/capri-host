package grok

import (
	"context"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type draftRequest struct {
	Action, DraftID, RequestID                            string
	Title, Details, Type, Area, TaskCategory, FailureMode string
}

func (d *Driver) feedbackDrafts(write bool) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		var input draftRequest
		if req.Decode(&input) != nil {
			return nil, protocol.ErrInvalid
		}
		p := sessionKey("session_id", req.SessionID)
		if !write && input.Action == "list" {
			return d.objectReply(ctx, "x.ai/feedback/drafts/list", p)
		}
		if write && input.Action == "dismiss" && strings.TrimSpace(input.RequestID) != "" {
			p["request_id"] = input.RequestID
			return d.objectReply(ctx, "x.ai/feedback/dismiss", p)
		}
		if strings.TrimSpace(input.DraftID) == "" {
			return nil, protocol.ErrInvalid
		}
		p["draft_id"] = input.DraftID
		if !write {
			if input.Action != "get" {
				return nil, protocol.ErrInvalid
			}
			return d.objectReply(ctx, "x.ai/feedback/drafts/get", p)
		}
		if input.Action == "delete" {
			return d.changeDraft(ctx, "delete", p)
		}
		if strings.TrimSpace(input.Title) == "" || strings.TrimSpace(input.Details) == "" {
			return nil, protocol.ErrInvalid
		}
		switch input.Type {
		case "bug", "idea", "missing_capability":
		default:
			return nil, protocol.ErrInvalid
		}
		body := map[string]any{"title": input.Title, "details": input.Details, "type": input.Type}
		for key, text := range map[string]string{"area": input.Area, "task_category": input.TaskCategory, "failure_mode": input.FailureMode} {
			if text != "" {
				body[key] = text
			}
		}
		switch input.Action {
		case "update":
			for key, value := range body {
				p[key] = value
			}
			return d.changeDraft(ctx, "update", p)
		case "send", "trace":
			p["edited_body"] = body
			p["request_trace_upload_token"] = input.Action == "trace"
			return d.sendDraft(ctx, p, req.SessionID, input.Action == "trace")
		}
		return nil, protocol.ErrInvalid
	}
}

func (d *Driver) changeDraft(ctx context.Context, action string, params map[string]any) (map[string]any, error) {
	value, err := d.nativeObject(ctx, "x.ai/feedback/drafts/"+action, params)
	if err != nil {
		return nil, err
	}
	if value["updated"] == false || value["deleted"] == false {
		return nil, &protocol.HTTPError{Code: 404, Msg: "找不到该反馈草稿，请刷新草稿列表"}
	}
	return map[string]any{"ok": true, "result": value}, nil
}

// Sending and the optional one-shot upload have separate outcomes. Never
// expose an upload grant or invite a second submission after a partial send.
func (d *Driver) sendDraft(ctx context.Context, p map[string]any, id string, withTrace bool) (map[string]any, error) {
	raw, err := d.XaiCall(ctx, "x.ai/feedback", p)
	if err != nil {
		return nil, err
	}
	reply, _ := raw.(map[string]any)
	success, ok := reply["success"].(bool)
	if !ok {
		return nil, protocol.ErrConflict
	}
	result := map[string]any{"submitted": success}
	if outcome, ok := reply["outcome"].(string); ok {
		result["outcome"] = outcome
	}
	if withTrace {
		token, _ := reply["traceUploadToken"].(string)
		if token == "" {
			token, _ = reply["trace_upload_token"].(string)
		}
		result["traceUploaded"] = false
		if success && token != "" {
			uploaded, err := d.nativeObject(ctx, "x.ai/feedback/upload-trace", map[string]any{
				"sessionId": id, "intent": "send_this_session", "traceUploadToken": token,
			})
			result["traceUploaded"] = err == nil && uploaded["uploaded"] == true
		}
	}
	return map[string]any{"ok": true, "result": result}, nil
}
