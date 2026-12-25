package opencode

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

const (
	permDefault = "default"
	permAsk     = "ask"
	permFull    = "full-access"
	permCustom  = "custom"
)

func permissionOptions() []capri.ModeOption {
	return []capri.ModeOption{
		{Value: permDefault, Name: "Default", Description: "按 OpenCode 配置与 Agent 规则执行"},
		{Value: permAsk, Name: "Ask", Description: "每次工具调用前询问确认"},
		{Value: permFull, Name: "Full Access", Unrestricted: true, Description: "自动批准所有工具权限请求"},
	}
}

func permissionOptionsFor(perm string, customCount int, live bool) []capri.ModeOption {
	opts := permissionOptions()
	if perm == permCustom {
		desc := "自定义规则"
		if customCount > 0 {
			desc = fmt.Sprintf("含 %d 条自定义规则", customCount)
		}
		opts = append(opts, capri.ModeOption{Value: permCustom, Name: "Custom", Description: desc})
	}
	if live {
		for i := range opts {
			opts[i].DuringTurn = true
		}
	}
	return opts
}

func permissionRules(preset string) []ocPermissionRule {
	switch preset {
	case permAsk:
		return []ocPermissionRule{{Action: "*", Resource: "*", Effect: "ask"}}
	case permFull:
		return []ocPermissionRule{{Action: "*", Resource: "*", Effect: "allow"}}
	default:
		return nil
	}
}

func inferPermission(rules []ocPermissionRule) string {
	if len(rules) == 0 {
		return permDefault
	}
	if len(rules) == 1 && rules[0].Action == "*" && rules[0].Resource == "*" {
		switch rules[0].Effect {
		case "ask":
			return permAsk
		case "allow":
			return permFull
		}
	}
	return permCustom
}

func (d *Driver) PreviewSources() []string {
	var paths []string
	paths = append(paths, d.configPaths()...)
	for _, dir := range d.stateDirs() {
		paths = append(paths, dir+"/service.json")
	}
	return paths
}

// Preview NEVER starts the OpenCode binary.
func (d *Driver) Preview(ctx context.Context) (capri.ModelCatalog, error) {
	if err := ctx.Err(); err != nil {
		return capri.ModelCatalog{}, err
	}
	if _, err := d.endpoint(ctx, false); err == nil {
		if catalog, err := d.fetchModelCatalog(ctx, ""); err == nil {
			return catalog, nil
		}
	}
	// Fallback: inspect local opencode.json (only model ID, never secrets).
	return d.readConfigModelPreview(), nil
}

func (d *Driver) readConfigModelPreview() capri.ModelCatalog {
	for _, path := range d.configPaths() {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var doc struct {
			Model any `json:"model"`
		}
		if json.Unmarshal(stripJSONC(data), &doc) != nil {
			continue
		}
		var id string
		switch m := doc.Model.(type) {
		case string:
			id = strings.TrimSpace(m)
		case map[string]any:
			prov, _ := m["providerID"].(string)
			mod, _ := m["model"].(string)
			if prov != "" && mod != "" {
				id = prov + "/" + mod
			}
		}
		if id != "" {
			return capri.ModelCatalog{
				CurrentModelID:  id,
				AvailableModels: []capri.CatalogModel{{ModelID: id, Name: id}},
			}
		}
	}
	return capri.ModelCatalog{}
}

func (d *Driver) fetchModelCatalog(ctx context.Context, cwd string) (capri.ModelCatalog, error) {
	var models []ocModelInfo
	if err := d.getData(ctx, false, withLocation("/api/model", cwd), &models); err != nil {
		return capri.ModelCatalog{}, err
	}
	catalog := capri.ModelCatalog{
		AvailableModels: make([]capri.CatalogModel, 0, len(models)),
	}
	anyImage := false
	for _, m := range models {
		if m.Enabled != nil && !*m.Enabled {
			continue
		}
		ref := ocModelRef{ProviderID: m.ProviderID, ID: cmp.Or(m.ID, m.ModelID)}
		fullID := ref.fullID()
		if fullID == "" {
			continue
		}
		supportsImages := slices.Contains(m.Capabilities.Input, "image")
		if supportsImages {
			anyImage = true
		}
		var efforts []string
		var effortOpts []capri.EffortOption
		for _, v := range m.Variants {
			vid := strings.TrimSpace(v.ID)
			if vid == "" || slices.Contains(efforts, vid) {
				continue
			}
			efforts = append(efforts, vid)
			effortOpts = append(effortOpts, capri.EffortOption{Value: vid, Label: vid, Default: vid == m.Experimental.DefaultVariant})
		}
		supportsReasoning := len(efforts) > 0
		catalog.AvailableModels = append(catalog.AvailableModels, capri.CatalogModel{
			ModelID:           fullID,
			Name:              cmp.Or(m.Name, fullID),
			ContextWindow:     m.Limit.Context,
			SupportsImages:    &supportsImages,
			SupportsReasoning: &supportsReasoning,
			ReasoningEfforts:  efforts,
			EffortOptions:     effortOpts,
			DefaultEffort:     m.Experimental.DefaultVariant,
		})
	}
	if len(catalog.AvailableModels) > 0 {
		catalog.SupportsImages = &anyImage
	}
	// Resolve default model from /api/model/default or /api/config.
	var def *ocModelRef
	if err := d.getData(ctx, false, withLocation("/api/model/default", cwd), &def); err == nil && def != nil {
		catalog.CurrentModelID = def.fullID()
		catalog.ReasoningEffort = def.Variant
	}
	if catalog.CurrentModelID == "" {
		if preview := d.readConfigModelPreview(); preview.CurrentModelID != "" {
			catalog.CurrentModelID = preview.CurrentModelID
		}
	}
	return catalog, nil
}

func (p *peer) refreshModelCache(ctx context.Context) {
	catalog, err := p.driver.fetchModelCatalog(ctx, p.cwd)
	if err != nil {
		return
	}
	windows := make(map[string]int64, len(catalog.AvailableModels))
	for _, m := range catalog.AvailableModels {
		if m.ContextWindow > 0 {
			windows[m.ModelID] = m.ContextWindow
		}
	}
	p.mu.Lock()
	p.windows = windows
	p.mu.Unlock()
}

func (p *peer) Models(ctx context.Context) (capri.ModelCatalog, error) {
	catalog, err := p.driver.fetchModelCatalog(ctx, p.cwd)
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	windows := make(map[string]int64, len(catalog.AvailableModels))
	for _, m := range catalog.AvailableModels {
		if m.ContextWindow > 0 {
			windows[m.ModelID] = m.ContextWindow
		}
	}
	var sess ocSessionInfo
	if err := p.driver.getData(ctx, false, "/api/session/"+url.PathEscape(p.id), &sess); err == nil && sess.Model != nil {
		if full := sess.Model.fullID(); full != "" {
			catalog.CurrentModelID = full
			catalog.ReasoningEffort = sess.Model.Variant
		}
	}
	p.mu.Lock()
	p.windows = windows
	if catalog.CurrentModelID != "" {
		p.model = catalog.CurrentModelID
		p.effort = catalog.ReasoningEffort
	}
	p.mu.Unlock()
	return catalog, nil
}

func (p *peer) SetModel(ctx context.Context, model, effort string) error {
	_, err := p.SetModelOptions(ctx, capri.SetModelRequest{ModelID: model, ReasoningEffort: effort})
	return err
}

func (p *peer) SetModelOptions(ctx context.Context, req capri.SetModelRequest) (string, error) {
	if req.ContextWindow != 0 || req.Fast != nil {
		return "", protocol.ErrUnsupported
	}
	prov, id, ok := parseModelID(req.ModelID)
	if !ok {
		return "", protocol.ErrInvalid
	}
	ref := ocModelRef{ProviderID: prov, ID: id, Variant: strings.TrimSpace(req.ReasoningEffort)}
	if err := p.driver.doJSON(ctx, true, http.MethodPost, "/api/session/"+url.PathEscape(p.id)+"/model", object{"model": ref}, nil); err != nil {
		return "", mapAPIError(err)
	}
	p.mu.Lock()
	p.model = ref.fullID()
	p.effort = ref.Variant
	p.mu.Unlock()
	return "", nil
}

func (d *Driver) RestoredMode(saved capri.ModePatch) capri.ModePatch {
	if saved.Permission == "" {
		saved.Permission = permDefault
	}
	if saved.AgentPreset == "" {
		saved.AgentPreset = "build"
	}
	saved.Plan = nil
	return saved
}

func (d *Driver) RestoreControls(ctx context.Context, source protocol.HistorySource) (capri.ModelCatalog, capri.ModePatch) {
	var models capri.ModelCatalog
	var mode capri.ModePatch
	if source.NativeID == "" {
		return models, mode
	}
	var (
		sess ocSessionInfo
		err  error
	)
	if _, epErr := d.endpoint(ctx, false); epErr == nil {
		err = d.getData(ctx, false, "/api/session/"+url.PathEscape(source.NativeID), &sess)
	} else {
		sess, err = d.sessionByIDSQLite(ctx, source.NativeID)
	}
	if err != nil {
		return models, mode
	}
	if sess.Model != nil {
		models.CurrentModelID = sess.Model.fullID()
		models.ReasoningEffort = sess.Model.Variant
	}
	mode.Permission = inferPermission(sess.Permissions)
	mode.AgentPreset = cmp.Or(sess.Agent, "build")
	mode.Plan = nil
	return models, mode
}

func (d *Driver) RestoreModes(ctx context.Context, source protocol.HistorySource, state *capri.RuntimeModes) {
	if source.NativeID == "" {
		return
	}
	var (
		sess ocSessionInfo
		err  error
	)
	if _, epErr := d.endpoint(ctx, false); epErr == nil {
		err = d.getData(ctx, false, "/api/session/"+url.PathEscape(source.NativeID), &sess)
	} else {
		sess, err = d.sessionByIDSQLite(ctx, source.NativeID)
	}
	if err != nil {
		return
	}
	state.Permission = inferPermission(sess.Permissions)
	state.Options = permissionOptionsFor(state.Permission, len(sess.Permissions), false)
	state.AgentPreset = cmp.Or(sess.Agent, "build")
	state.Plan = nil
}

func defaultAgentPresets() []capri.AgentPresetOption {
	return []capri.AgentPresetOption{
		{ID: "build", Name: "Build"},
		{ID: "plan", Name: "Plan"},
	}
}

func agentPresetRank(id string) int {
	switch id {
	case "build":
		return 0
	case "plan":
		return 1
	default:
		return 2
	}
}

func (d *Driver) fetchAgentPresets(ctx context.Context, cwd string) []capri.AgentPresetOption {
	var agents []ocAgentInfo
	path := withLocation("/api/agent", cwd)
	// OpenCode V2 initializes unseen location directories lazily and returns
	// an empty list on the first query until location bootstrap completes.
	for attempt := 0; attempt < 4; attempt++ {
		if err := d.getData(ctx, false, path, &agents); err != nil {
			return defaultAgentPresets()
		}
		if len(agents) > 0 || cwd == "" {
			break
		}
		select {
		case <-ctx.Done():
			return defaultAgentPresets()
		case <-time.After(350 * time.Millisecond):
		}
	}
	var presets []capri.AgentPresetOption
	for _, a := range agents {
		if a.Hidden || a.Disabled || (a.Mode != "primary" && a.Mode != "all") {
			continue
		}
		presets = append(presets, capri.AgentPresetOption{
			ID:           a.ID,
			Name:         cmp.Or(strings.TrimSpace(a.Name), a.ID),
			Description:  strings.TrimSpace(a.Description),
			Color:        strings.TrimSpace(a.Color),
			SupportsPlan: false,
		})
	}
	if len(presets) == 0 {
		return defaultAgentPresets()
	}
	slices.SortStableFunc(presets, func(a, b capri.AgentPresetOption) int {
		return cmp.Compare(agentPresetRank(a.ID), agentPresetRank(b.ID))
	})
	return presets
}

func (d *Driver) CompleteModePreview() bool { return true }

// PreviewModes NEVER starts the OpenCode binary.
func (d *Driver) PreviewModes(ctx context.Context) (capri.RuntimeModes, error) {
	return d.PreviewModesForCwd(ctx, "")
}

// PreviewModesForCwd NEVER starts the OpenCode binary.
func (d *Driver) PreviewModesForCwd(ctx context.Context, cwd string) (capri.RuntimeModes, error) {
	if err := ctx.Err(); err != nil {
		return capri.RuntimeModes{}, err
	}
	var (
		presets []capri.AgentPresetOption
		active  string
	)
	if _, err := d.endpoint(ctx, false); err == nil {
		presets = d.fetchAgentPresets(ctx, cwd)
		active = presets[0].ID
		if slices.ContainsFunc(presets, func(p capri.AgentPresetOption) bool { return p.ID == "build" }) {
			active = "build"
		}
	} else {
		presets, active = d.readOfflineAgentPresets(cwd)
	}
	return capri.RuntimeModes{
		Permission:   permDefault,
		Options:      permissionOptions(),
		AgentPreset:  active,
		AgentPresets: presets,
	}, nil
}

func (p *peer) ModeOverrides() capri.ModePatch {
	p.mu.Lock()
	defer p.mu.Unlock()
	return capri.ModePatch{
		Permission:  cmp.Or(p.permission, permDefault),
		AgentPreset: cmp.Or(p.agent, "build"),
	}
}

func (d *Driver) validateModes(ctx context.Context, cwd string, patch capri.ModePatch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if patch.Plan != nil {
		return protocol.ErrUnsupported
	}
	switch patch.Permission {
	case "", permDefault, permAsk, permFull:
	default:
		return protocol.ErrInvalid
	}
	if target := patch.AgentPreset; target != "" {
		presets := d.fetchAgentPresets(ctx, cwd)
		if !slices.ContainsFunc(presets, func(preset capri.AgentPresetOption) bool { return preset.ID == target }) {
			return protocol.ErrInvalid
		}
	}
	return ctx.Err()
}

func (p *peer) readModes(ctx context.Context, live bool) (capri.RuntimeModes, error) {
	presets := p.driver.fetchAgentPresets(ctx, p.cwd)
	for i := range presets {
		presets[i].DuringTurn = live
	}
	p.mu.Lock()
	perm := cmp.Or(p.permission, permDefault)
	customCount := len(p.customRules)
	agent := cmp.Or(p.agent, "build")
	p.mu.Unlock()
	options := permissionOptionsFor(perm, customCount, live)

	return capri.RuntimeModes{
		Permission:   perm,
		Options:      options,
		AgentPreset:  agent,
		AgentPresets: presets,
	}, nil
}

func (p *peer) Modes(ctx context.Context, patch capri.ModePatch) (capri.RuntimeModes, error) {
	if err := p.driver.validateModes(ctx, p.cwd, patch); err != nil {
		return capri.RuntimeModes{}, err
	}
	path := "/api/session/" + url.PathEscape(p.id)
	before := p.ModeOverrides()
	// OpenCode has separate endpoints. Never widen permissions before the agent is accepted.
	if patch.AgentPreset != "" {
		if err := p.driver.doJSON(ctx, true, http.MethodPost, path+"/agent", object{"agent": patch.AgentPreset}, nil); err != nil {
			return p.reconcileModes(ctx, path, "", patch, err)
		}
		p.mu.Lock()
		p.agent = patch.AgentPreset
		p.mu.Unlock()
	}
	if patch.Permission != "" {
		rules := permissionRules(patch.Permission)
		if rules == nil {
			rules = []ocPermissionRule{}
		}
		if err := p.driver.doJSON(ctx, true, http.MethodPatch, path, object{"permissions": rules}, nil); err != nil {
			return p.reconcileModes(ctx, path, before.AgentPreset, patch, err)
		}
		p.mu.Lock()
		p.permission = patch.Permission
		p.customRules = nil
		p.mu.Unlock()
	}
	return p.readModes(ctx, true)
}

// A failed HTTP response can follow a committed write. Only undo our own agent
// switch if the permission write did not take effect and the agent still matches.
func (p *peer) reconcileModes(ctx context.Context, path, previous string, patch capri.ModePatch, cause error) (capri.RuntimeModes, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	cause = mapAPIError(cause)
	var sess ocSessionInfo
	err := p.driver.getData(ctx, false, path, &sess)
	if err == nil && sess.ID == p.id {
		perm := inferPermission(sess.Permissions)
		if previous != "" && previous != patch.AgentPreset && patch.AgentPreset != "" && sess.Agent == patch.AgentPreset && perm != patch.Permission {
			if err := p.driver.doJSON(ctx, false, http.MethodPost, path+"/agent", object{"agent": previous}, nil); err == nil {
				sess.Agent = previous
			}
		}
		p.mu.Lock()
		p.agent, p.permission = cmp.Or(sess.Agent, "build"), perm
		p.customRules = nil
		if perm == permCustom {
			p.customRules = sess.Permissions
		}
		p.mu.Unlock()
	} else {
		cause = fmt.Errorf("无法核实 OpenCode 当前模式：%w", cause)
	}
	state, _ := p.readModes(ctx, true)
	return state, &protocol.ModeWriteError{State: state, Err: cause}
}

func (p *peer) SetLivePermission(ctx context.Context, permission string) (capri.RuntimeModes, error) {
	if permission == "" {
		return p.readModes(ctx, true)
	}
	return p.Modes(ctx, capri.ModePatch{Permission: permission})
}

func (p *peer) SetLiveModes(ctx context.Context, patch capri.ModePatch) (capri.RuntimeModes, error) {
	if patch.Plan != nil {
		return capri.RuntimeModes{}, protocol.ErrBusy
	}
	if patch.Permission == "" && patch.AgentPreset == "" {
		return p.readModes(ctx, true)
	}
	return p.Modes(ctx, patch)
}
