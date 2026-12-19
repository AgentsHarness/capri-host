package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

const defaultCodexPermission = "workspace-write"

func (driver *Driver) RestoredMode(saved capri.ModePatch) capri.ModePatch {
	if driver.Kind != "codex" {
		return capri.ModePatch{}
	}
	if saved.Permission == "" {
		saved.Permission = defaultCodexPermission
	}
	return saved
}

func (driver *Driver) PreviewModes(ctx context.Context) (capri.RuntimeModes, error) {
	if driver.Kind == "codex" {
		client, _, err := driver.spawn(ctx)
		if err != nil {
			return capri.RuntimeModes{}, err
		}
		defer client.Close()
		return codexModes(ctx, client)
	}
	if _, err := driver.Preview(ctx); err != nil {
		return capri.RuntimeModes{}, err
	}
	driver.previewMu.Lock()
	defer driver.previewMu.Unlock()
	if len(driver.previewModes.Options) == 0 {
		return capri.RuntimeModes{}, protocol.ErrUnsupported
	}
	return driver.previewModes, nil
}

func codexModes(ctx context.Context, client *stdio.Client) (capri.RuntimeModes, error) {
	modes := capri.RuntimeModes{Permission: defaultCodexPermission, Options: []capri.ModeOption{
		{Value: "read-only", Name: "Read Only", Description: "只读工作区，变更需要审批"},
		{Value: "workspace-write", Name: "Workspace Write", Description: "可写入工作区，额外权限按需审批"},
		{Value: "auto", Name: "帮我审批", Description: "可写入工作区，由 Codex 自动审核额外权限请求"},
		{Value: "danger-full-access", Name: "Full Access", Unrestricted: true, Description: "不限制文件和网络访问，不再询问审批"},
	}}
	// Older app-servers reject the experimental method. Permission presets
	// remain usable even when the native Plan toggle is unavailable.
	result, err := call(client, ctx, "collaborationMode/list", object{})
	var rejected *stdio.Rejection
	if errors.As(err, &rejected) {
		return modes, nil
	}
	if err != nil {
		return capri.RuntimeModes{}, err
	}
	var planMode, defaultMode bool
	for _, entry := range stdio.List(result["data"]) {
		switch stdio.Map(entry)["mode"] {
		case "plan":
			planMode = true
		case "default":
			defaultMode = true
		}
	}
	if planMode && defaultMode {
		modes.Plan = new(false)
	}
	return modes, nil
}

func (connection *peer) ModeOverrides() capri.ModePatch {
	if connection.driver.Kind != "codex" {
		return capri.ModePatch{}
	}
	connection.mu.Lock()
	defer connection.mu.Unlock()
	return capri.ModePatch{Permission: connection.permission, Plan: connection.codex.plan}
}

func (connection *peer) Modes(ctx context.Context, patch capri.ModePatch) (capri.RuntimeModes, error) {
	if err := ctx.Err(); err != nil {
		return capri.RuntimeModes{}, err
	}
	if connection.driver.Kind == "codex" {
		state, err := codexModes(ctx, connection.client)
		if err != nil {
			return state, err
		}
		connection.mu.Lock()
		defer connection.mu.Unlock()
		state.Permission = connection.permission
		if patch.Plan != nil && state.Plan == nil {
			return state, protocol.ErrUnsupported
		}
		if patch.Permission != "" {
			if !slices.ContainsFunc(state.Options, func(opt capri.ModeOption) bool { return opt.Value == patch.Permission }) {
				return state, protocol.ErrInvalid
			}
			connection.permission, state.Permission = patch.Permission, patch.Permission
		}
		if patch.Plan != nil && (connection.codex.plan == nil || *connection.codex.plan != *patch.Plan) {
			connection.codex.plan = new(*patch.Plan)
		}
		if state.Plan != nil && connection.codex.plan != nil {
			*state.Plan = *connection.codex.plan
		}
		if connection.turn != "" && !connection.codex.noLiveReviewer && codexReviewerPreset(state.Permission) {
			for index, option := range state.Options {
				state.Options[index].DuringTurn = codexReviewerPreset(option.Value)
			}
		}
		return state, nil
	}
	args := object{"sessionId": connection.id}
	if patch.Permission != "" {
		args["permission"] = patch.Permission
	}
	if patch.Plan != nil {
		args["plan"] = *patch.Plan
	}
	result, err := call(connection.client, ctx, "_capri/modes", args)
	var state capri.RuntimeModes
	if err != nil {
		return state, err
	}
	if err := decodeResult(result, &state); err != nil {
		return state, err
	}
	if state.Permission == "" || len(state.Options) == 0 {
		return state, errors.New("运行时未返回权限预设")
	}
	for index := range state.Options {
		state.Options[index].DuringTurn = connection.driver.Kind == "dsh"
	}
	return state, nil
}

func codexReviewerPreset(permission string) bool {
	return permission == defaultCodexPermission || permission == "auto"
}

func (connection *peer) SetLivePermission(ctx context.Context, permission string) (capri.RuntimeModes, error) {
	if connection.driver.Kind == "dsh" {
		return connection.Modes(ctx, capri.ModePatch{Permission: permission})
	}
	if connection.driver.Kind != "codex" || !codexReviewerPreset(permission) {
		return capri.RuntimeModes{}, protocol.ErrBusy
	}
	connection.mu.Lock()
	turn := connection.turn
	connection.mu.Unlock()
	state, err := connection.Modes(ctx, capri.ModePatch{})
	if err != nil {
		return state, err
	}
	if turn == "" || !slices.ContainsFunc(state.Options, func(option capri.ModeOption) bool {
		return option.Value == permission && option.DuringTurn
	}) {
		return state, protocol.ErrBusy
	}
	params := object{"threadId": connection.id, "turnId": turn, "approvalsReviewer": codexReviewer(permission)}
	result, err := call(connection.client, ctx, "turn/settings/update", params)
	connection.mu.Lock()
	defer connection.mu.Unlock()
	if err != nil {
		var rejection *stdio.Rejection
		if errors.As(err, &rejection) && (rejection.Code == -32601 || rejection.Code == -32602) {
			connection.codex.noLiveReviewer = true
			return state, protocol.ErrUnsupported
		}
		return state, err
	}
	if result["status"] != "applied" {
		return state, protocol.ErrConflict
	}
	connection.permission, state.Permission = permission, permission
	return state, nil
}

func decodeResult(result object, dst any) error {
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, dst)
}

func codexReviewer(permission string) string {
	if permission == "auto" {
		return "auto_review"
	}
	return "user"
}

func codexApproval(params object, permission string) (sandbox, policy string) {
	params["approvalPolicy"] = "on-request"
	params["approvalsReviewer"] = codexReviewer(permission)
	switch permission {
	case "read-only":
		return permission, "readOnly"
	case "danger-full-access":
		params["approvalPolicy"] = "never"
		return permission, "dangerFullAccess"
	}
	return defaultCodexPermission, "workspaceWrite"
}

func codexThreadPolicy(params object, permission string) {
	params["sandbox"], _ = codexApproval(params, permission)
}

func codexTurnPolicy(params object, permission string) {
	_, policy := codexApproval(params, permission)
	params["sandboxPolicy"] = object{"type": policy}
}
