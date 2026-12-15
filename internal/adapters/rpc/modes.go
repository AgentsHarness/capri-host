package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (driver *Driver) PreviewModes(ctx context.Context) (capri.RuntimeModes, error) {
	if driver.Kind == "codex" {
		return codexModes("workspace-write"), nil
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

func codexModes(permission string) capri.RuntimeModes {
	return capri.RuntimeModes{Permission: permission, Options: []capri.ModeOption{
		{Value: "read-only", Name: "Read Only", Description: "只读工作区，变更需要审批"},
		{Value: "workspace-write", Name: "Workspace Write", Description: "可写入工作区，额外权限按需审批"},
		{Value: "danger-full-access", Name: "Full Access", Unrestricted: true, Description: "不限制文件和网络访问，不再询问审批"},
	}}
}

func (connection *peer) PermissionOverride() string {
	if connection.driver.Kind != "codex" {
		return ""
	}
	connection.mu.Lock()
	defer connection.mu.Unlock()
	return connection.permission
}

func (connection *peer) Modes(ctx context.Context, patch capri.ModePatch) (capri.RuntimeModes, error) {
	if err := ctx.Err(); err != nil {
		return capri.RuntimeModes{}, err
	}
	if connection.driver.Kind == "codex" {
		connection.mu.Lock()
		defer connection.mu.Unlock()
		state := codexModes(connection.permission)
		if patch.Plan != nil {
			return state, protocol.ErrUnsupported
		}
		if patch.Permission != "" {
			if !slices.ContainsFunc(state.Options, func(opt capri.ModeOption) bool { return opt.Value == patch.Permission }) {
				return state, protocol.ErrInvalid
			}
			connection.permission, state.Permission = patch.Permission, patch.Permission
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
	return state, nil
}

func decodeResult(result object, dst any) error {
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, dst)
}

func codexTurnPolicy(params object, permission string) {
	params["approvalPolicy"] = "on-request"
	params["approvalsReviewer"] = "user"
	policy := "workspaceWrite"
	switch permission {
	case "read-only":
		policy = "readOnly"
	case "danger-full-access":
		policy = "dangerFullAccess"
		params["approvalPolicy"] = "never"
	}
	params["sandboxPolicy"] = object{"type": policy}
}
