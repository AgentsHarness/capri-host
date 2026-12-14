// Package response translates Capri interactions to the existing browser
// question card. A reconnect uses the same request ID and absolute start time.
package response

import (
	"fmt"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func Pending(sessionID, id string, req protocol.Interaction, now time.Time) capri.PendingReq {
	options := make([]any, 0, len(req.Options))
	for _, option := range req.Options {
		options = append(options, map[string]any{"id": option.ID, "label": option.Label, "description": ""})
	}
	question := map[string]any{"question": req.Title, "options": options, "multiSelect": false}
	params := map[string]any{"sessionId": sessionID, "questions": []any{question},
		"deadlineAt": now.Add(req.Timeout).UnixMilli(), "interactionKind": req.Kind, "allowInput": req.AllowInput,
		"timeout_secs": int64((req.Timeout + time.Second - 1) / time.Second)}
	if req.AllowInput {
		if req.Multiline {
			params["multiline"] = true
			params["prefill"] = req.Prefill
		}
		if req.Placeholder != "" {
			params["placeholder"] = req.Placeholder
		}
	}
	return capri.PendingReq{SessionID: sessionID, RequestID: id, Method: "x.ai/ask_user_question", Params: params, ReceivedAt: now.UnixMilli()}
}

func Decode(req protocol.Interaction, result map[string]any, cancelled bool) (protocol.Answer, error) {
	if cancelled || result["outcome"] != "accepted" {
		return protocol.Answer{Cancelled: true}, nil
	}
	optionID, _ := result["optionId"].(string)
	answers, _ := result["answers"].(map[string]any)
	values, _ := answers[req.Title].([]any)
	var value string
	if len(values) > 0 {
		value, _ = values[0].(string)
	}
	if req.AllowInput {
		annotations, _ := result["annotations"].(map[string]any)
		annotation, _ := annotations[req.Title].(map[string]any)
		if notes, ok := annotation["notes"].(string); ok && (notes != "" || req.Multiline) {
			value = notes
		}
	}
	if value == "" && optionID == "" && !req.Multiline {
		return protocol.Answer{Cancelled: true}, nil
	}
	var match *protocol.Option
	for i, option := range req.Options {
		if optionID != "" && option.ID == optionID || optionID == "" && option.Label == value {
			if match != nil {
				return protocol.Answer{}, fmt.Errorf("%w，选项不唯一", protocol.ErrInvalid)
			}
			match = &req.Options[i]
		}
	}
	if match != nil {
		return protocol.Answer{Value: match.Label, OptionID: match.ID}, nil
	}
	if !req.AllowInput || optionID != "" || req.Kind == protocol.Permission {
		return protocol.Answer{}, fmt.Errorf("%w，请选择提供的选项", protocol.ErrInvalid)
	}
	return protocol.Answer{Value: value}, nil
}
