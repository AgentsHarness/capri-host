// Package response translates between driver interactions and browser cards.
package response

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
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
	params := map[string]any{"questions": []any{question}, "allowInput": req.AllowInput}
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
	return capri.PendingReq{SessionID: sessionID, RequestID: id, Params: params,
		InteractionKind: kind, ReceivedAt: now.UnixMilli(), DeadlineAt: deadline}
}

// Permission validates the permission payload before the provider checks
// offered IDs and scope against the live card.
func Permission(result map[string]any) (capri.PermissionResult, error) {
	var answer capri.PermissionResult
	for key, value := range result {
		if value == nil {
			return answer, protocol.ErrInvalid
		}
		switch key {
		case "outcome", "optionId", "scope", "followupMessage":
		default:
			return answer, protocol.ErrInvalid
		}
	}
	data, err := json.Marshal(result)
	if err != nil {
		return answer, protocol.ErrInvalid
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&answer) != nil {
		return answer, protocol.ErrInvalid
	}
	switch answer.Outcome {
	case "accepted":
		if answer.OptionID == "" || answer.FollowupMessage != "" {
			return answer, protocol.ErrInvalid
		}
	case "cancelled":
		if answer.Scope != nil {
			return answer, protocol.ErrInvalid
		}
	default:
		return answer, protocol.ErrInvalid
	}
	return answer, nil
}

func Decode(req protocol.Interaction, body capri.ClientResponse) (protocol.Answer, error) {
	invalid := fmt.Errorf("%w，请按请求选择选项或提供文本", protocol.ErrInvalid)
	result := body.Result
	if body.Error != "" || result["outcome"] == "cancelled" && len(result) == 1 {
		return protocol.Answer{Cancelled: true}, nil
	}
	if result["outcome"] != "accepted" || len(result) != 2 {
		return protocol.Answer{}, invalid
	}
	if value, ok := result["value"].(string); ok && req.AllowInput {
		return protocol.Answer{Value: value}, nil
	}
	id, _ := result["optionId"].(string)
	index := slices.IndexFunc(req.Options, func(opt protocol.Option) bool { return opt.ID == id })
	if index < 0 || id == "" {
		return protocol.Answer{}, invalid
	}
	return protocol.Answer{OptionID: id, Value: req.Options[index].Label}, nil
}
