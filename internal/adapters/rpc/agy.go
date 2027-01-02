package rpc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// agy adds its process directory (and every opened session's cwd /
// additionalDirectories) to a process-global workspace set that is not cleared
// on session/close. Pool processes by exact (cwd, sorted additionalDirectories)
// so sessions in the same workspace reuse a warm agy acp process without
// leaking workspace rules/skills across different projects or directory scopes.
func agyWorkspaceKey(cwd string, extra []string) string {
	cleanCwd := filepath.Clean(cwd)
	if len(extra) == 0 {
		return cleanCwd
	}
	seen := map[string]bool{cleanCwd: true}
	var dirs []string
	for _, raw := range extra {
		dir := filepath.Clean(strings.TrimSpace(raw))
		if dir == "" || dir == "." || seen[dir] {
			continue
		}
		seen[dir] = true
		dirs = append(dirs, dir)
	}
	if len(dirs) == 0 {
		return cleanCwd
	}
	slices.Sort(dirs)
	return cleanCwd + "\x00" + strings.Join(dirs, "\x00")
}

func (d *Driver) agyWorkspace(cwd string) *Driver {
	return &Driver{Kind: d.Kind, Bin: d.Executable(), Env: slices.Clone(d.Env), startDir: filepath.Clean(cwd), agyCommands: newAGYCommands()}
}

func (d *Driver) agyWorkspacePool(cwd string, extra []string) *Driver {
	key := agyWorkspaceKey(cwd, extra)
	d.agyPoolMu.Lock()
	defer d.agyPoolMu.Unlock()
	if d.agyPool == nil {
		d.agyPool = make(map[string]*Driver)
	}
	// Watchers read the process environment for their whole lifetime.
	if sub := d.agyPool[key]; sub != nil && (sub.Bin == d.Executable() && slices.Equal(sub.Env, d.Env) || !sub.unused()) {
		return sub
	}
	sub := d.agyWorkspace(cwd)
	d.agyPool[key] = sub
	return sub
}

// During Open the peer has not been published to the ACP notification reader yet.
func (p *peer) restoreAGYModel(ctx context.Context, model, effort string) error {
	matches := func() bool {
		return p.model == model && (effort == "" || p.effort == effort)
	}
	if matches() {
		return nil
	}
	err := p.setACPModel(ctx, model, effort)
	if err == nil && !matches() {
		err = protocol.ErrConflict
	}
	if err != nil {
		return fmt.Errorf("AGY 无法恢复模型 %q 和推理档位 %q：%w", model, effort, err)
	}
	return nil
}

func agyAuthRequired(err error) bool {
	var rejection *stdio.Rejection
	if errors.As(err, &rejection) && rejection.Code == -32000 {
		msg := strings.ToLower(rejection.Message)
		if strings.Contains(msg, "authentication required") ||
			strings.Contains(msg, "not signed in") ||
			strings.Contains(msg, "please sign in") ||
			strings.Contains(msg, "unauthenticated") {
			return true
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not signed in") ||
		strings.Contains(msg, "please sign in to view") ||
		strings.Contains(msg, "run 'agy login'") ||
		strings.Contains(msg, "launch the cli without arguments to sign in") ||
		strings.Contains(msg, "authentication required")
}

type agyAuthError struct {
	msg string
	err error
}

func (e *agyAuthError) Error() string { return e.msg }

// Unwrap exposes both a JSON-RPC error (so writeAgentError returns HTTP 200
// {ok:false} instead of HTTP 502 that CDNs replace with HTML error pages) and
// the original underlying error for errors.Is / errors.As callers.
func (e *agyAuthError) Unwrap() []error {
	return []error{&protocol.RPCError{Code: -32000, Msg: e.msg}, e.err}
}

func agyError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, protocol.ErrSessionInUse) {
		return protocol.ErrSessionInUse
	}
	var rejection *stdio.Rejection
	if errors.As(err, &rejection) && rejection.Code == -32002 {
		return protocol.ErrNotFound
	}
	if agyAuthRequired(err) {
		return &agyAuthError{
			msg: fmt.Sprintf("Antigravity CLI 未登录，请先在 Host 终端手动运行 agy login 登录后重试（%s）", err.Error()),
			err: err,
		}
	}
	return err
}

const agyFullAccessMode = "danger-full-access"

func agyFullAccessOption() capri.ModeOption {
	return capri.ModeOption{
		Value:        agyFullAccessMode,
		Name:         "Full Access",
		Unrestricted: true,
		Description:  "Auto-approve all tool permission requests without asking.",
	}
}

func (p *peer) agyAutoApprove() bool {
	if p.driver == nil || p.driver.Kind != "agy" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.permission == agyFullAccessMode
}

// Plan is one of agy's mutually exclusive modes, not a separate switch.
func (p *peer) agyModes(ctx context.Context, patch capri.ModePatch) (capri.RuntimeModes, error) {
	read := func() (capri.RuntimeModes, string) {
		p.mu.Lock()
		defer p.mu.Unlock()
		entry := acpConfig(p.options, "mode")
		native := stdio.Text(entry["currentValue"])
		permission := native
		if p.permission == agyFullAccessMode && native != "" {
			permission = agyFullAccessMode
		}
		state := capri.RuntimeModes{Permission: permission}
		for _, raw := range selectOptions(entry) {
			state.Options = append(state.Options, capri.ModeOption{
				Value: stdio.Text(raw["value"]), Name: stdio.Text(raw["name"]), Description: stdio.Text(raw["description"]),
			})
		}
		if len(state.Options) > 0 && !slices.ContainsFunc(state.Options, func(opt capri.ModeOption) bool { return opt.Value == agyFullAccessMode }) {
			state.Options = append(state.Options, agyFullAccessOption())
		}
		return state, native
	}
	state, native := read()
	if patch.Plan != nil || state.Permission == "" || len(state.Options) == 0 {
		return state, protocol.ErrUnsupported
	}
	if patch.Permission == "" || patch.Permission == state.Permission {
		return state, nil
	}
	if !slices.ContainsFunc(state.Options, func(opt capri.ModeOption) bool { return opt.Value == patch.Permission }) {
		return state, protocol.ErrInvalid
	}
	target := patch.Permission
	if patch.Permission == agyFullAccessMode {
		switch {
		case slices.ContainsFunc(state.Options, func(opt capri.ModeOption) bool { return opt.Value == "accept-edits" }):
			target = "accept-edits"
		case native == "plan" && slices.ContainsFunc(state.Options, func(opt capri.ModeOption) bool { return opt.Value == "default" }):
			target = "default"
		default:
			target = native
		}
	}
	if target != "" && target != native {
		if err := p.setACPOption(ctx, "mode", target); err != nil {
			latest, _ := read()
			return latest, err
		}
	}
	p.mu.Lock()
	p.permission = patch.Permission
	p.mu.Unlock()
	latest, _ := read()
	return latest, nil
}

// agy can publish commands before session/new or session/resume returns.
// Workspace-pooled drivers host multiple sessions on one connection, so track
// command readiness and items per native session ID.
type agySessionCommands struct {
	ready  chan struct{}
	closed bool
	items  []protocol.Command
}

type agyCommands struct {
	mu       sync.Mutex
	sessions map[string]*agySessionCommands
}

func newAGYCommands() *agyCommands {
	return &agyCommands{sessions: make(map[string]*agySessionCommands)}
}

func (c *agyCommands) entryLocked(id string) *agySessionCommands {
	if c.sessions == nil {
		c.sessions = make(map[string]*agySessionCommands)
	}
	entry := c.sessions[id]
	if entry == nil {
		entry = &agySessionCommands{ready: make(chan struct{})}
		c.sessions[id] = entry
	}
	return entry
}

func (c *agyCommands) set(id string, update object) {
	if id == "" {
		return
	}
	var commands []protocol.Command
	for _, raw := range stdio.List(update["availableCommands"]) {
		cmd := stdio.Map(raw)
		commands = append(commands, protocol.Command{
			Name:        strings.TrimPrefix(stdio.Text(cmd["name"]), "/"),
			Description: stdio.Text(cmd["description"]),
			ArgHint:     stdio.Text(stdio.Map(cmd["input"])["hint"]),
		})
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.entryLocked(id)
	entry.items = commands
	if !entry.closed {
		entry.closed = true
		close(entry.ready)
	}
}

func (c *agyCommands) delete(id string) {
	if c == nil || id == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.sessions, id)
}

func (c *agyCommands) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sessions = make(map[string]*agySessionCommands)
}

func (p *peer) readAGYCommands(ctx context.Context) ([]protocol.Command, error) {
	c := p.driver.agyCommands
	if c == nil || p.id == "" {
		return nil, protocol.ErrUnsupported
	}
	c.mu.Lock()
	entry := c.entryLocked(p.id)
	ready := entry.ready
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.client.Done():
		return nil, protocol.ErrConflict
	case <-time.After(3 * time.Second):
		return nil, nil
	case <-ready:
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sessions[p.id] != entry {
		return nil, protocol.ErrConflict
	}
	return slices.Clone(entry.items), ctx.Err()
}

type agyCompaction struct {
	budget dshTurnBudget
	size   int64
	usage  *protocol.UsageDelta
}

func addUsageDelta(dst **protocol.UsageDelta, add *protocol.UsageDelta) {
	if add == nil {
		return
	}
	if *dst == nil {
		copied := *add
		*dst = &copied
		return
	}
	cur := *dst
	cur.InputTokens += add.InputTokens
	cur.OutputTokens += add.OutputTokens
	cur.TotalTokens += add.TotalTokens
	cur.CachedReadTokens += add.CachedReadTokens
	cur.CacheCreationTokens += add.CacheCreationTokens
	cur.ReasoningTokens += add.ReasoningTokens
	cur.ModelCalls += add.ModelCalls
	cur.APIDurationMs += add.APIDurationMs
	cur.GenDurationMs += add.GenDurationMs
}

// Compact the attached context through the advertised ACP command. The
// separate conversations compact CLI manages on-disk files instead.
func (p *peer) compactAGY(ctx context.Context, instructions string) (object, error) {
	if strings.TrimSpace(instructions) != "" {
		return nil, protocol.ErrInvalid
	}
	commands, err := p.readAGYCommands(ctx)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(commands, func(c protocol.Command) bool { return c.Name == "compact" }) {
		return nil, protocol.ErrUnsupported
	}
	job := &agyCompaction{}
	p.mu.Lock()
	before := p.agyContext
	p.agyCompact = job
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		if p.agyCompact == job {
			p.agyCompact = nil
		}
		p.mu.Unlock()
	}()
	result, err := call(p.client, ctx, "session/prompt", object{
		"sessionId": p.id, "prompt": []object{{"type": "text", "text": "/compact"}},
	})
	if err != nil {
		if ctx.Err() != nil {
			_ = p.Cancel(context.Background())
		}
		return nil, agyError(err)
	}
	switch result["stopReason"] {
	case "cancelled":
		return nil, context.Canceled
	case "end_turn":
	default:
		return nil, errors.New("agy 未确认上下文压缩完成")
	}
	p.mu.Lock()
	if p.agyCompact == job {
		p.agyCompact = nil
	}
	var size int64
	if job.size > 0 {
		size = job.size
	} else if before != nil {
		size = before.Size
	}
	// agy's /compact executes a CHECKPOINT summarization call whose usage_update
	// reports the pre-compaction context + summary output, not the compacted
	// window. Leave Used nil until the next assistant response measures it.
	after := &capri.ContextUsage{Size: size}
	p.agyContext = after
	usage := job.usage
	p.mu.Unlock()
	event := protocol.Event{
		Type:       protocol.CompactCompleted,
		Compaction: &protocol.Compaction{Reason: "manual"},
		Context:    after,
		Usage:      usage,
	}
	if before != nil && before.Used != nil {
		event.Compaction.TokensBefore = *before.Used
	}
	p.sink.Emit(event)
	return object{}, nil
}

// DiscoverModels queries `agy models` when no cached ACP snapshot exists yet.
// Unlike session/new, it does not create a conversation record on disk.
func (d *Driver) DiscoverModels(ctx context.Context) (capri.ModelCatalog, error) {
	if d.Kind != "agy" {
		return capri.ModelCatalog{}, nil
	}
	bin := d.Executable()
	if bin == "" {
		return capri.ModelCatalog{}, protocol.ErrUnsupported
	}
	dir := d.startDir
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return capri.ModelCatalog{}, err
		}
		dir = home
	}
	env := stdio.WithBinPath(bin, d.Env)
	output, err := stdio.RunCommand(ctx, bin, env, dir, "models")
	if err != nil {
		return capri.ModelCatalog{}, agyError(err)
	}
	return parseAGYModels(stdio.Text(output))
}

var agyEffortOrder = []string{"none", "low", "medium", "high", "xhigh", "max"}

type agyModelEfforts struct {
	efforts []string
	options []capri.EffortOption
}

func sortAGYEfforts(efforts []string, options []capri.EffortOption) {
	rank := func(v string) int { return slices.Index(agyEffortOrder, v) }
	slices.SortFunc(efforts, func(a, b string) int { return cmp.Compare(rank(a), rank(b)) })
	slices.SortFunc(options, func(a, b capri.EffortOption) int { return cmp.Compare(rank(a.Value), rank(b.Value)) })
}

// Parse agy's flat models.availableModels list from session/new or session/resume
// so inactive models retain their supported thinking levels in the live catalog.
func parseAGYACPModels(raw any) map[string]agyModelEfforts {
	list := stdio.List(stdio.Map(raw)["availableModels"])
	if len(list) == 0 {
		return nil
	}
	out := make(map[string]agyModelEfforts)
	seen := make(map[string]map[string]bool)
	for _, item := range list {
		entry := stdio.Map(item)
		id := strings.TrimSpace(stdio.Text(entry["modelId"]))
		name := strings.TrimSpace(stdio.Text(entry["name"]))
		if id == "" {
			continue
		}
		if baseID, _, effort, label, grouped := parseAGYEffortSuffix(id, name); grouped {
			if seen[baseID] == nil {
				seen[baseID] = make(map[string]bool)
			}
			if !seen[baseID][effort] {
				seen[baseID][effort] = true
				row := out[baseID]
				row.efforts = append(row.efforts, effort)
				row.options = append(row.options, capri.EffortOption{Value: effort, Label: label})
				out[baseID] = row
			}
			continue
		}
		if _, exists := out[id]; !exists {
			out[id] = agyModelEfforts{}
		}
	}
	for id, row := range out {
		sortAGYEfforts(row.efforts, row.options)
		out[id] = row
	}
	return out
}

func applyAGYEfforts(row *capri.CatalogModel, catalog map[string]agyModelEfforts) {
	info, ok := catalog[row.ModelID]
	if !ok {
		return
	}
	row.ReasoningEfforts = append([]string(nil), info.efforts...)
	row.EffortOptions = append([]capri.EffortOption(nil), info.options...)
	row.SupportsReasoning = new(len(info.efforts) > 0)
}

func parseAGYEffortSuffix(id, name string) (baseID, baseName, effort, label string, ok bool) {
	idx := strings.LastIndexByte(id, '-')
	if idx <= 0 {
		return "", "", "", "", false
	}
	suffix := strings.ToLower(id[idx+1:])
	if !slices.Contains(agyEffortOrder, suffix) {
		return "", "", "", "", false
	}
	open := strings.LastIndex(name, " (")
	if open <= 0 || !strings.HasSuffix(name, ")") {
		return "", "", "", "", false
	}
	paren := strings.TrimSpace(name[open+2 : len(name)-1])
	norm := strings.ToLower(paren)
	if norm != suffix && !(suffix == "xhigh" && norm == "extra") {
		return "", "", "", "", false
	}
	return id[:idx], strings.TrimSpace(name[:open]), suffix, paren, true
}

func parseAGYModels(raw string) (capri.ModelCatalog, error) {
	var order []string
	byID := make(map[string]*capri.CatalogModel)
	seenEfforts := make(map[string]map[string]bool)
	ensure := func(id, name string) *capri.CatalogModel {
		row := byID[id]
		if row == nil {
			if name == "" {
				name = id
			}
			row = &capri.CatalogModel{ModelID: id, Name: name}
			byID[id] = row
			order = append(order, id)
		}
		return row
	}
	for _, line := range strings.Split(raw, "\n") {
		id, name, ok := strings.Cut(strings.TrimSpace(line), "\t")
		if !ok {
			continue
		}
		id, name = strings.TrimSpace(id), strings.TrimSpace(name)
		if id == "" {
			continue
		}
		if baseID, baseName, effort, label, grouped := parseAGYEffortSuffix(id, name); grouped {
			row := ensure(baseID, baseName)
			if seenEfforts[baseID] == nil {
				seenEfforts[baseID] = make(map[string]bool)
			}
			if !seenEfforts[baseID][effort] {
				seenEfforts[baseID][effort] = true
				row.ReasoningEfforts = append(row.ReasoningEfforts, effort)
				row.EffortOptions = append(row.EffortOptions, capri.EffortOption{Value: effort, Label: label})
			}
			continue
		}
		ensure(id, name)
	}
	if len(order) == 0 {
		return capri.ModelCatalog{}, errors.New("agy 未返回可用模型列表")
	}
	rows := make([]capri.CatalogModel, 0, len(order))
	for _, id := range order {
		row := byID[id]
		if len(row.ReasoningEfforts) > 0 {
			sortAGYEfforts(row.ReasoningEfforts, row.EffortOptions)
			row.SupportsReasoning = new(true)
		} else {
			row.SupportsReasoning = new(false)
		}
		rows = append(rows, *row)
	}
	return capri.ModelCatalog{AvailableModels: rows}, nil
}
