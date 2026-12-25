// Package grok adapts the existing multi-session ACP process. The Bridge is
// the sole publisher for its sessions, including replay filtering, queue
// snapshots and terminal events. Its bus is shared with the Capri host.
package grok

import (
	"context"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type Driver struct {
	*acp.Bridge
	bin      string
	env      []string
	services cliServices
	importMu sync.Mutex
	archives *archiveStore
}

// Grok assigns native IDs without a runtime prefix.
func (*Driver) OpaqueSessionIDs() {}

func (*Driver) CheckSessionSeeds(info capri.RuntimeInfo, servers []map[string]any, seeds ...map[string]any) error {
	caps := info.Capabilities
	if len(servers) > 0 && !capri.NativeExtensionAllowed(caps, capri.GrokMcpManage) {
		return protocol.ErrUnsupported
	}
	for _, seed := range seeds {
		for key := range seed {
			switch key {
			case "autoMode", "auto_mode", "yoloMode", "yolo_mode", "permissionMode", "permission_mode", "planMode", "plan_mode":
				if !capri.NativeExtensionAllowed(caps, capri.GrokMode) {
					return protocol.ErrUnsupported
				}
			case "mcpServers", "mcp_servers":
				if !capri.NativeExtensionAllowed(caps, capri.GrokMcpManage) {
					return protocol.ErrUnsupported
				}
			}
		}
	}
	return nil
}

func (d *Driver) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{ID: "grok", Name: "Grok Build", Available: d.Bridge != nil,
		Capabilities: map[string]bool{capri.Images: true, capri.Permissions: true, capri.Shell: true,
			capri.ModelCatalogCap: true, capri.ClientResponseCap: true, capri.FileReferences: true,
			capri.LiteralSlashBlock: true, capri.QueueShell: true,
			capri.GrokAgents: true, capri.GrokAgentsManage: true, capri.GrokPersonas: true,
			capri.GrokPersonasManage: true, capri.GrokMemory: true, capri.GrokMemoryManage: true,
			capri.GrokSettings: true, capri.GrokSettingsManage: true, capri.GrokModels: true,
			capri.GrokModelsManage: true, capri.GrokMcp: true, capri.GrokMcpManage: true,
			capri.GrokSkills: true, capri.GrokSkillsManage: true, capri.GrokHooks: true,
			capri.GrokHooksManage: true, capri.GrokWorkflows: true, capri.GrokWorkflowsManage: true,
			capri.GrokFs: true, capri.GrokFsManage: true, capri.GrokGit: true,
			capri.GrokGitManage: true, capri.GrokSessions: true, capri.GrokSessionsManage: true,
			capri.HostGoal: true, capri.HostGoalManage: true, capri.GrokMcpCall: true,
			capri.GrokMcpAuth: true, capri.GrokPlugins: true,
			capri.GrokPluginsInspect: d.bin != "", capri.GrokPluginsManage: d.bin != "",
			capri.GrokSystem: d.bin != "", capri.GrokSystemManage: d.bin != "", capri.GrokBatch: d.bin != "",
			capri.GrokHistorySearch: true, capri.GrokMode: true, capri.GrokBtw: true,
			capri.GrokRecap: true, capri.GrokScheduler: true, capri.GrokMedia: true,
			capri.GrokLoop: true, capri.GrokRestart: true, capri.GrokFeedback: true,
			capri.GrokPlan:     true,
			capri.GrokTerminal: true, capri.GrokTerminalManage: true,
			capri.GrokChanges: true, capri.GrokChangesManage: true, capri.GrokCode: true,
			capri.GrokCloud: true, capri.GrokCloudManage: true, capri.GrokFeedbackManage: true, capri.GrokSubagent: true,

			capri.ModelSwitch: true, capri.ModelPreview: true, capri.ModelPreference: true, capri.ReasoningEffort: true, capri.InteractiveQuestions: true,
			capri.TaskList: true, capri.SubagentList: true, capri.TaskProbe: true,
			capri.SubagentMessage: d.Bridge != nil,
			capri.TaskKill:        true, capri.SubagentCancel: true, capri.TerminalBackground: true, capri.TaskOutput: true,
			capri.FollowUp: true, capri.Interject: true, capri.NativeFollowUpPreference: true,
			capri.QueueEdit: true, capri.QueueRemove: true, capri.QueueReorder: true,
			capri.QueueInterject: true, capri.QueueEditLock: true, capri.QueueClear: true,
			capri.Commands:               true,
			capri.ReservedPromptCommands: true, capri.RestoreSavedEffort: true,
			capri.Clone: true, capri.Fork: true, capri.ForkIncludesTurn: true, capri.ForkCommandClones: true,
			capri.NativeArchive: d.Bridge != nil, capri.NativeDelete: d.Bridge != nil, capri.NativeDirectDelete: d.Bridge != nil,
			capri.RewindConversation: true, capri.RewindFiles: true, capri.RewindAll: true,
			capri.WorktreeResume: d.Bridge != nil, capri.Compact: d.Bridge != nil, capri.SessionInfo: true, capri.SessionStats: true, capri.SessionUsage: true, capri.ContextUsageCap: true}}
}

func (d *Driver) Open(ctx context.Context, opts protocol.OpenOptions, _ protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	if d.Bridge == nil {
		return nil, protocol.OpenResult{}, protocol.ErrUnsupported
	}
	id := opts.NativeID
	if id == "" {
		var err error
		id, err = d.CreateSession(ctx, capri.SessionConfig{Cwd: opts.Cwd, AdditionalDirectories: opts.AdditionalDirectories,
			MCPServers: opts.MCPServers, Meta: opts.Meta})
		if err != nil {
			return nil, protocol.OpenResult{}, err
		}
	}
	done := d.SessionDone(id)
	if done == nil {
		return nil, protocol.OpenResult{}, protocol.ErrNotFound
	}
	return &peer{driver: d, id: id, done: done}, protocol.OpenResult{NativeID: id}, nil
}

type peer struct {
	driver *Driver
	id     string
	done   <-chan struct{}
}

func (p *peer) Done() <-chan struct{} { return p.done }

func (p *peer) Commands(ctx context.Context) ([]protocol.Command, error) {
	caps := p.driver.Info().Capabilities
	return p.driver.CommandCatalog(ctx, p.id, capri.NativeExtensionAllowed(caps, capri.GrokSkills))
}

func (p *peer) Compact(ctx context.Context, instructions string) (map[string]any, error) {
	return p.driver.CompactSession(ctx, p.id, instructions)
}

func (p *peer) Models(ctx context.Context) (capri.ModelCatalog, error) {
	if err := ctx.Err(); err != nil {
		return capri.ModelCatalog{}, err
	}
	catalog, ok := p.driver.ModelCatalog(p.id)
	if !ok {
		return capri.ModelCatalog{}, protocol.ErrNotFound
	}
	return catalog, nil
}

func (p *peer) SetModelOptions(ctx context.Context, choice capri.SetModelRequest) (string, error) {
	return p.driver.SetModel(ctx, p.id, choice.ModelID, choice.ReasoningEffort, choice.ContextWindow)
}

func (p *peer) SetModel(ctx context.Context, model, effort string) error {
	_, err := p.driver.SetModel(ctx, p.id, model, effort, 0)
	return err
}

func (p *peer) Start(ctx context.Context, prompt protocol.Prompt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-p.done:
		return protocol.ErrNotFound
	default:
	}
	// PromptWithOpts blocks through completion. The bridge owns the long
	// turn timeout, deduplication and publication of all errors and results.
	go p.driver.PromptWithOpts(context.WithoutCancel(ctx), p.id, prompt.Blocks,
		capri.PromptOpts{MessageID: prompt.MessageID, Meta: prompt.Meta})
	return nil
}

func (p *peer) Cancel(ctx context.Context) error {
	return p.CancelWithMeta(ctx, nil)
}

func (p *peer) CancelWithMeta(ctx context.Context, meta map[string]any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.driver.CancelWithMeta(p.id, meta)
	return nil
}

func (p *peer) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, _ = p.driver.CloseSession(ctx, p.id)
}

func (d *Driver) PreviewSources() []string {
	if d.Bridge == nil {
		return nil
	}
	path, err := d.ConfigTOMLPath()
	if err != nil {
		return nil
	}
	return []string{d.bin, path}
}
