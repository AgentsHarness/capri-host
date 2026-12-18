// Package response translates between driver interactions and browser cards.
package response

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Valid checks whether the current client can represent this interaction.
func Valid(req protocol.Interaction) bool {
	if req.Kind == protocol.Questions {
		return validQuestions(req)
	}
	if len(req.Questions) > 0 {
		return false
	}
	switch req.Kind {
	case protocol.MCPElicit:
		return !req.AllowInput && len(req.Options) == 0 && validElicitation(req.Elicitation)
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

func validQuestions(req protocol.Interaction) bool {
	if len(req.Questions) == 0 || len(req.Options) != 0 || req.Multiline {
		return false
	}
	ids, titles := map[string]bool{}, map[string]bool{}
	for _, q := range req.Questions {
		if q.ID == "" || ids[q.ID] || strings.TrimSpace(q.Title) == "" || titles[q.Title] || len(q.Options) == 0 && !req.AllowInput {
			return false
		}
		ids[q.ID], titles[q.Title] = true, true
		labels := map[string]bool{}
		for _, opt := range q.Options {
			if strings.TrimSpace(opt.Label) == "" || labels[opt.Label] {
				return false
			}
			labels[opt.Label] = true
		}
	}
	return true
}

func Pending(sessionID, id string, req protocol.Interaction, now time.Time) capri.PendingReq {
	var deadline int64
	if req.Timeout > 0 {
		deadline = now.Add(req.Timeout).UnixMilli()
	}
	if req.Kind == protocol.MCPElicit {
		return capri.PendingReq{SessionID: sessionID, RequestID: id, Params: req.Elicitation,
			InteractionKind: string(req.Kind), ReceivedAt: now.UnixMilli(), DeadlineAt: deadline}
	}
	items := req.Questions
	kind := string(req.Kind)
	if req.Kind != protocol.Questions {
		items = []protocol.QuestionItem{{Title: req.Title, Options: req.Options}}
	} else if len(items) == 1 {
		kind = "question"
	}
	questions := make([]any, 0, len(items))
	for _, item := range items {
		options := make([]any, 0, len(item.Options))
		for _, opt := range item.Options {
			option := map[string]any{"id": opt.ID, "label": opt.Label, "description": opt.Description}
			if item.Detail != "" {
				option["preview"] = item.Detail
			}
			options = append(options, option)
		}
		question := map[string]any{"question": item.Title, "options": options, "multiSelect": item.MultiSelect}
		if item.ID != "" {
			question["id"] = item.ID
		}
		if item.Header != "" {
			question["header"] = item.Header
		}
		questions = append(questions, question)
	}
	params := map[string]any{"questions": questions, "allowInput": req.AllowInput}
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
	if req.Kind == protocol.MCPElicit {
		return decodeElicitation(req.Elicitation, result)
	}
	if req.Kind == protocol.Questions {
		answers, ok := decodeQuestions(req, result)
		if !ok {
			return protocol.Answer{}, invalid
		}
		return protocol.Answer{Answers: answers}, nil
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

// QuestionModal appends "Other" and a notes annotation for free text. Keep
// it separate even if the text matches a real option such as a plan approval.
func decodeQuestions(req protocol.Interaction, result map[string]any) ([]protocol.QuestionAnswer, bool) {
	if result["outcome"] != "accepted" || result["answers"] == nil || len(result) != 2 && !(len(result) == 3 && result["annotations"] != nil) {
		return nil, false
	}
	var payload struct {
		Answers     map[string][]string
		Annotations map[string]map[string]string
	}
	data, err := json.Marshal(result)
	if err != nil || json.Unmarshal(data, &payload) != nil || len(payload.Answers) != len(req.Questions) {
		return nil, false
	}
	answers := make([]protocol.QuestionAnswer, 0, len(req.Questions))
	for _, q := range req.Questions {
		labels := payload.Answers[q.Title]
		if len(labels) == 0 || !q.MultiSelect && len(labels) != 1 {
			return nil, false
		}
		answer := protocol.QuestionAnswer{ID: q.ID}
		if annotation, ok := payload.Annotations[q.Title]; ok {
			if len(annotation) != 1 {
				return nil, false
			}
			if notes, ok := annotation["notes"]; ok {
				if !req.AllowInput || strings.TrimSpace(notes) == "" || labels[len(labels)-1] != "Other" {
					return nil, false
				}
				answer.Custom = notes
				labels = labels[:len(labels)-1]
			} else if q.Detail == "" || q.MultiSelect || annotation["preview"] != q.Detail {
				return nil, false
			}
			delete(payload.Annotations, q.Title)
		}
		seen := map[string]bool{}
		for _, label := range labels {
			if seen[label] || !slices.ContainsFunc(q.Options, func(opt protocol.Option) bool { return opt.Label == label }) {
				return nil, false
			}
			seen[label] = true
		}
		answer.Selected = labels
		answers = append(answers, answer)
	}
	return answers, len(payload.Annotations) == 0
}
