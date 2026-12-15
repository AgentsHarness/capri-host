package grok

import (
	"context"
	"log"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// ── 默认模型 / 自定义模型配置（~/.grok/config.toml 的 [models]/[model.*]）──
//
// FE 侧「设为默认」与「自定义模型可视化配置」的落盘端点。写入走 Bridge 的
// 原子读改写（models_config.go）。agent（stdio 模式）没有 config.toml
// watcher，所以每次写入后主动调 x.ai/internal/reload_models 让 agent 重读
// 配置并重建模型目录——新模型/新默认无需重启 host 即生效。

type setDefaultModelBody struct {
	ModelID         string `json:"modelId"`
	ReasoningEffort string `json:"reasoningEffort,omitempty"`
	ContextWindow   uint64 `json:"contextWindow,omitempty"`
}

// handleSetDefaultModel persists `[models].default` (+ optional
// `default_reasoning_effort`) AND, when a sessionId is given, switches that
// session to the model — the TUI `/model <name> [effort]` double-action
// (session switch + next session default), so a single FE call covers both.
// Session switch runs first (TUI parity: the switch is the primary action,
// persistence is the preference side-effect).
//
// sessionId 可选：改模型列表（自定义模型增删改名后重指默认）只需要把偏好
// 写进 config.toml，本就不该牵动任何会话当前的模型，所以缺 sid 时只落盘、
// 不切任何会话（旧行为是直接 400，面板的改名重指默认因此一直静默失败）。
//
// 用户选择优先（TUI persist_models_default 语义）：写 config.toml 前先把
// 触及 models.default 的活动 campaign 加入 dismissed_ids——否则新建会话仍
// 会按活动值（如 grok-4.6 推广）选模型，「配置变了但 agent 没变」。dismiss
// 是 best-effort：失败只记日志，配置写入照常（与 TUI 一致）。
func (d *Driver) handleSetDefaultModel(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body setDefaultModelBody
	if err := req.Decode(&body); err != nil || body.ModelID == "" {
		return nil, badRequest("需要 modelId")
	}
	if req.SessionID != "" {
		warning, err := req.SetModel(body.ModelID, body.ReasoningEffort, body.ContextWindow)
		if err != nil {
			return nil, &protocol.MethodError{Method: "session/set-model", Err: err}
		}
		if warning != "" {
			return map[string]any{"ok": true, "warning": warning, "reloaded": false}, nil
		}
	}
	if err := d.DismissModelDefaultCampaigns(ctx); err != nil {
		log.Printf("[Capri-host] campaign dismiss 失败（配置仍会写入，活动可能继续覆盖默认模型）: %v", err)
	}
	if err := d.SetDefaultModelConfig(body.ModelID, body.ReasoningEffort); err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	return map[string]any{"ok": true, "reloaded": d.reloadModels(ctx)}, nil
}

// handleCustomModels lists every `[model.<id>]` entry from config.toml.
func (d *Driver) handleCustomModels(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	models, err := d.ListCustomModels()
	if err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	return map[string]any{"ok": true, "models": models}, nil
}

type customModelBody struct {
	ID     string         `json:"id"`
	Values map[string]any `json:"values"`
}

// handleCustomModelUpsert creates or fully replaces `[model.<id>]`, then
// asks the agent to reload the catalog.
func (d *Driver) handleCustomModelUpsert(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body customModelBody
	if err := req.Decode(&body); err != nil || body.ID == "" {
		return nil, badRequest("需要 id")
	}
	if err := d.UpsertCustomModel(body.ID, body.Values); err != nil {
		return nil, badRequest(err.Error())
	}
	return map[string]any{"ok": true, "reloaded": d.reloadModels(ctx)}, nil
}

type customModelDeleteBody struct {
	ID string `json:"id"`
}

// handleCustomModelDelete removes `[model.<id>]`; clears `models.default`
// when the deleted id was the configured default; then reloads the catalog.
func (d *Driver) handleCustomModelDelete(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body customModelDeleteBody
	if err := req.Decode(&body); err != nil || body.ID == "" {
		return nil, badRequest("需要 id")
	}
	cleared, err := d.DeleteCustomModel(body.ID)
	if err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	return map[string]any{"ok": true, "defaultCleared": cleared, "reloaded": d.reloadModels(ctx)}, nil
}

// reloadModels asks the agent to rebuild its model catalog from config.toml
// (x.ai/internal/reload_models). Best-effort: the config write already
// happened — a reload failure only means the new model/default appears on
// the next reload/restart, so it is logged rather than failing the request.
func (d *Driver) reloadModels(ctx context.Context) bool {
	if err := d.ReloadModels(ctx); err != nil {
		log.Printf("[Capri-host] 模型目录重载失败（配置已写入，将在下次重载/重启生效）: %v", err)
		return false
	}
	return true
}

// handleModelFilters — POST /api/extensions/grok/models/filters → `[models]` 的两个目录过滤
// 名单（hidden_models / disabled_models），FE「目录过滤」区的回填来源。
func (d *Driver) handleModelFilters(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	filters, err := d.ListModelFilters()
	if err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	return map[string]any{"ok": true, "hidden": filters.Hidden, "disabled": filters.Disabled}, nil
}

type modelFiltersBody struct {
	// 指针区分「没传」（该名单保持原样）与「传了空数组」（清空该名单）。
	Hidden   *[]string `json:"hidden"`
	Disabled *[]string `json:"disabled"`
}

// handleSetModelFilters — POST /api/extensions/grok/models/set-filters 写这两个名单并重载
// 目录：过滤只在目录重建后生效，只落盘不重载等于没改。
func (d *Driver) handleSetModelFilters(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body modelFiltersBody
	if err := req.Decode(&body); err != nil {
		return nil, badRequest("请求体不是合法 JSON")
	}
	if body.Hidden == nil && body.Disabled == nil {
		return nil, badRequest("需要 hidden 或 disabled")
	}
	cur, err := d.ListModelFilters()
	if err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	next := cur
	if body.Hidden != nil {
		next.Hidden = *body.Hidden
	}
	if body.Disabled != nil {
		next.Disabled = *body.Disabled
	}
	if err := d.SetModelFilters(next); err != nil {
		return nil, badRequest(err.Error())
	}
	return map[string]any{"ok": true, "reloaded": d.reloadModels(ctx)}, nil
}
