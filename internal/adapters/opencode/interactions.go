package opencode

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type interactionSnapshot struct {
	permissions              []ocPermissionRequest
	forms                    []ocFormInfo
	hasPermissions, hasForms bool
}

func (p *peer) loadInteractions(ctx context.Context) interactionSnapshot {
	var snapshot interactionSnapshot
	if p.sink.Ask == nil {
		return snapshot
	}
	path := "/api/session/" + url.PathEscape(p.id)
	snapshot.hasPermissions = p.driver.getData(ctx, false, path+"/permission", &snapshot.permissions) == nil
	snapshot.hasForms = p.driver.getData(ctx, false, path+"/form", &snapshot.forms) == nil
	return snapshot
}

func (p *peer) syncPendingInteractions(ctx context.Context) {
	snapshot := p.loadInteractions(ctx)
	p.eventMu.Lock()
	defer p.eventMu.Unlock()
	p.applyInteractions(snapshot)
}

func (p *peer) applyInteractions(snapshot interactionSnapshot) {
	pending := make(map[string]bool)
	if snapshot.hasPermissions {
		for _, req := range snapshot.permissions {
			pending["perm:"+req.ID] = true
			p.askPermission(req)
		}
	}
	if snapshot.hasForms {
		for _, form := range snapshot.forms {
			pending["form:"+form.ID] = true
			p.askForm(form)
		}
	}
	for id := range p.dialogs {
		if !pending[id] && (snapshot.hasPermissions && strings.HasPrefix(id, "perm:") || snapshot.hasForms && strings.HasPrefix(id, "form:")) {
			p.withdrawInteraction(id)
		}
	}
}

func (p *peer) askInteraction(req protocol.Interaction, reply func(protocol.Answer) error) {
	if p.dialogs == nil {
		p.dialogs = make(map[string]bool)
	}
	if !p.dialogs[req.NativeID] {
		p.dialogs[req.NativeID] = true
		p.sink.Ask(req, reply)
	}
}

func (p *peer) withdrawInteraction(id string) {
	delete(p.dialogs, id)
	if p.sink.WithdrawInteraction != nil {
		p.sink.WithdrawInteraction(id)
	}
}

func (p *peer) askPermission(req ocPermissionRequest) {
	if p.sink.Ask == nil || req.ID == "" {
		return
	}
	title := cmp.Or(strings.TrimSpace(req.Message), formatPermissionTitle(req))
	interaction := protocol.Interaction{
		NativeID: "perm:" + req.ID,
		Kind:     protocol.Permission,
		Title:    title,
		Options: []protocol.Option{
			{ID: "once", Label: "允许一次"},
			{ID: "always", Label: "始终允许"},
			{ID: "reject", Label: "拒绝"},
		},
	}
	p.askInteraction(interaction, func(answer protocol.Answer) error {
		decision := "reject"
		if !answer.Cancelled {
			switch answer.OptionID {
			case "once", "always", "reject":
				decision = answer.OptionID
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		body := object{"decision": decision}
		if answer.Value != "" {
			body["message"] = answer.Value
		}
		return mapAPIError(p.driver.doJSON(ctx, true, http.MethodPost,
			"/api/session/"+url.PathEscape(p.id)+"/permission/"+url.PathEscape(req.ID)+"/reply",
			body, nil))
	})
}

func formatPermissionTitle(req ocPermissionRequest) string {
	if len(req.Resources) > 0 {
		return fmt.Sprintf("%s: %s", req.Action, strings.Join(req.Resources, ", "))
	}
	return req.Action
}

func (p *peer) askForm(form ocFormInfo) {
	if p.sink.Ask == nil || form.ID == "" {
		return
	}
	var visible []ocFormField
	for _, f := range form.Fields {
		if !f.Hidden {
			visible = append(visible, f)
		}
	}
	if len(visible) == 0 {
		return
	}
	// Single free-text string field without options maps to Input.
	if len(visible) == 1 && visible[0].Type == "string" && len(visible[0].Options) == 0 {
		f := visible[0]
		prefill, _ := f.Default.(string)
		interaction := protocol.Interaction{
			NativeID:    "form:" + form.ID,
			Kind:        protocol.Input,
			Title:       cmp.Or(f.Title, form.Title, f.Key),
			AllowInput:  true,
			Placeholder: f.Placeholder,
			Prefill:     prefill,
		}
		p.askInteraction(interaction, func(answer protocol.Answer) error {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if answer.Cancelled {
				return mapAPIError(p.driver.doJSON(ctx, true, http.MethodDelete,
					"/api/session/"+url.PathEscape(p.id)+"/form/"+url.PathEscape(form.ID), nil, nil))
			}
			return mapAPIError(p.driver.doJSON(ctx, true, http.MethodPost,
				"/api/session/"+url.PathEscape(p.id)+"/form/"+url.PathEscape(form.ID)+"/reply",
				object{"answer": object{f.Key: answer.Value}}, nil))
		})
		return
	}

	items := make([]protocol.QuestionItem, 0, len(visible))
	byID := make(map[string]ocFormField, len(visible))
	for _, f := range visible {
		byID[f.Key] = f
		item := protocol.QuestionItem{
			ID:          f.Key,
			Title:       cmp.Or(f.Title, f.Key),
			Detail:      f.Description,
			MultiSelect: f.Type == "multiselect",
		}
		switch f.Type {
		case "boolean":
			item.Options = []protocol.Option{
				{ID: "true", Label: "是"},
				{ID: "false", Label: "否"},
			}
		default:
			for _, opt := range f.Options {
				item.Options = append(item.Options, protocol.Option{
					ID: opt.Value, Label: cmp.Or(opt.Label, opt.Value), Description: opt.Description,
				})
			}
		}
		items = append(items, item)
	}
	interaction := protocol.Interaction{
		NativeID:  "form:" + form.ID,
		Kind:      protocol.Questions,
		Title:     cmp.Or(form.Title, "请填写"),
		Questions: items,
	}
	p.askInteraction(interaction, func(answer protocol.Answer) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if answer.Cancelled {
			return mapAPIError(p.driver.doJSON(ctx, true, http.MethodDelete,
				"/api/session/"+url.PathEscape(p.id)+"/form/"+url.PathEscape(form.ID), nil, nil))
		}
		values := formReplyValues(byID, answer.Answers)
		return mapAPIError(p.driver.doJSON(ctx, true, http.MethodPost,
			"/api/session/"+url.PathEscape(p.id)+"/form/"+url.PathEscape(form.ID)+"/reply",
			object{"answer": values}, nil))
	})
}

func formReplyValues(fields map[string]ocFormField, answers []protocol.QuestionAnswer) object {
	out := make(object, len(answers))
	for _, ans := range answers {
		f, ok := fields[ans.ID]
		if !ok {
			continue
		}
		switch f.Type {
		case "multiselect":
			vals := append([]string(nil), ans.Selected...)
			if ans.Custom != "" {
				vals = append(vals, ans.Custom)
			}
			out[ans.ID] = vals
		case "boolean":
			if len(ans.Selected) > 0 {
				out[ans.ID] = ans.Selected[0] == "true" || ans.Selected[0] == "是"
			} else if ans.Custom != "" {
				b, _ := strconv.ParseBool(ans.Custom)
				out[ans.ID] = b
			}
		case "integer":
			raw := ans.Custom
			if raw == "" && len(ans.Selected) > 0 {
				raw = ans.Selected[0]
			}
			if n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); err == nil {
				out[ans.ID] = n
			}
		case "number":
			raw := ans.Custom
			if raw == "" && len(ans.Selected) > 0 {
				raw = ans.Selected[0]
			}
			if n, err := strconv.ParseFloat(strings.TrimSpace(raw), 64); err == nil {
				out[ans.ID] = n
			}
		default:
			if ans.Custom != "" {
				out[ans.ID] = ans.Custom
			} else if len(ans.Selected) > 0 {
				out[ans.ID] = ans.Selected[0]
			}
		}
	}
	return out
}
