// Package response translates between driver interactions and browser cards.
package response

import (
	"fmt"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Valid checks whether the current client can represent this interaction.
func Valid(req protocol.Interaction) bool {
	switch req.Kind {
	case protocol.Permission:
		if req.AllowInput || len(req.Options) == 0 {
			return false
		}
	case protocol.Question:
		if len(req.Options) == 0 && !req.AllowInput {
			return false
		}
	case protocol.Input:
		if !req.AllowInput || len(req.Options) != 0 {
			return false
		}
	default:
		return false
	}
	ids := map[string]bool{}
	for _, opt := range req.Options {
		if opt.ID == "" || ids[opt.ID] || opt.Label == "" {
			return false
		}
		ids[opt.ID] = true
	}
	return true
}

func Pending(sessionID, id string, req protocol.Interaction, now time.Time) capri.PendingReq {
	options := make([]any, 0, len(req.Options))
	for _, option := range req.Options {
		options = append(options, map[string]any{"id": option.ID, "label": option.Label, "description": ""})
	}
	question := map[string]any{"question": req.Title, "options": options, "multiSelect": false}
	deadline := now.Add(req.Timeout).UnixMilli()
	params := map[string]any{"sessionId": sessionID, "questions": []any{question},
		"deadlineAt": deadline, "interactionKind": string(req.Kind), "allowInput": req.AllowInput,
		"timeout_secs": int64((req.Timeout + time.Second - 1) / time.Second)}
	kind := string(req.Kind)
	if req.AllowInput {
		if req.Multiline {
			kind = "editor"
			params["multiline"] = true
			params["prefill"] = req.Prefill
		}
		if req.Placeholder != "" {
			params["placeholder"] = req.Placeholder
		}
	}
	// Keep the previous method and params for clients predating typed cards.
	return capri.PendingReq{SessionID: sessionID, RequestID: id, Method: "x.ai/ask_user_question", Params: params,
		InteractionKind: kind, ReceivedAt: now.UnixMilli(), DeadlineAt: deadline}
}

func Decode(req protocol.Interaction, result map[string]any, cancelled bool) (protocol.Answer, error) {
	invalid := fmt.Errorf("%w，请按请求选择选项或提供文本", protocol.ErrInvalid)
	if cancelled || result["outcome"] == "cancelled" {
		if cancelled && result != nil || !cancelled && len(result) != 1 {
			return protocol.Answer{}, invalid
		}
		return protocol.Answer{Cancelled: true}, nil
	}
	if result["outcome"] != "accepted" {
		return protocol.Answer{}, invalid
	}
	for field := range result {
		switch field {
		case "outcome", "optionId", "value", "answers", "annotations":
		default:
			return protocol.Answer{}, invalid
		}
	}
	optionID, hasID := result["optionId"].(string)
	if _, present := result["optionId"]; present && (!hasID || optionID == "") {
		return protocol.Answer{}, invalid
	}
	value, hasValue := result["value"].(string)
	if _, present := result["value"]; present && (!hasValue || !req.AllowInput || hasID) {
		return protocol.Answer{}, invalid
	}
	var label string
	if raw, ok := result["answers"]; ok {
		answers, _ := raw.(map[string]any)
		values, _ := answers[req.Title].([]any)
		if len(answers) != 1 || len(values) != 1 || hasValue {
			return protocol.Answer{}, invalid
		}
		var valid bool
		if label, valid = values[0].(string); !valid || label == "" {
			return protocol.Answer{}, invalid
		}
	}
	if raw, ok := result["annotations"]; ok {
		annotations, _ := raw.(map[string]any)
		annotation, _ := annotations[req.Title].(map[string]any)
		notes, valid := annotation["notes"].(string)
		if len(annotations) != 1 || !valid || !req.AllowInput || hasID || hasValue || label != "" && label != "Other" {
			return protocol.Answer{}, invalid
		}
		value, hasValue = notes, true
	}
	if hasValue {
		return protocol.Answer{Value: value}, nil
	}
	var match *protocol.Option
	for i, option := range req.Options {
		if hasID && option.ID == optionID || !hasID && option.Label == label {
			if match != nil || label != "" && label != option.Label {
				return protocol.Answer{}, invalid
			}
			match = &req.Options[i]
		}
	}
	if match != nil {
		return protocol.Answer{Value: match.Label, OptionID: match.ID}, nil
	}
	if !req.AllowInput || hasID || label == "" || label == "Other" {
		return protocol.Answer{}, invalid
	}
	return protocol.Answer{Value: label}, nil
}
