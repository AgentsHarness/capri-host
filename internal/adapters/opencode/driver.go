package opencode

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

const RuntimeID = "opencode"

// Driver connects Capri directly to OpenCode V2's native HTTP + SSE API.
type Driver struct {
	Bin string
	stdio.LaunchPath
	Env        []string
	BaseURL    string // Optional explicit server URL (tests / overrides).
	Password   string // Optional Basic auth password paired with BaseURL.
	StateDir   string // Optional override for service.json lookup.
	DBPath     string // Optional override for offline opencode.db lookup.
	HTTPClient *http.Client

	clientOnce sync.Once
	restClient *http.Client
	sseClient  *http.Client

	epMu    sync.RWMutex
	ep      serverEndpoint
	startMu sync.Mutex

	sseMu      sync.Mutex
	sseCancel  context.CancelFunc
	sseRunning bool
	sseReady   chan struct{}

	peersMu      sync.RWMutex
	peers        map[string]*peer
	childParents map[string]string // child sessionID -> parent sessionID

	archiveMu     sync.Mutex
	archiveCh     chan string
	archiveClosed atomic.Bool
}

func New(bin string, env []string) *Driver {
	return &Driver{
		Bin:          bin,
		Env:          env,
		peers:        make(map[string]*peer),
		childParents: make(map[string]string),
	}
}

func (d *Driver) Executable() string {
	return d.PathOr(d.Bin)
}

func (d *Driver) Info() capri.RuntimeInfo {
	caps := map[string]bool{
		// Core & media
		capri.Images:         true,
		capri.FileReferences: true,
		capri.Shell:          true,
		// Models
		capri.ModelCatalogCap: true,
		capri.ModelSwitch:     true,
		capri.ModelPreference: true,
		capri.ReasoningEffort: true,
		capri.ModelPreview:    true,
		// Modes & presets
		capri.SessionModes:      true,
		capri.Permissions:       true,
		capri.AgentPresets:      true,
		capri.AgentPresetSwitch: true,
		// Interactions
		capri.ClientResponseCap: true,
		// Queue & steer
		capri.FollowUp:       true,
		capri.HostQueue:      true,
		capri.Steer:          true,
		capri.QueueEdit:      true,
		capri.QueueRemove:    true,
		capri.QueueReorder:   true,
		capri.QueueClear:     true,
		capri.QueueInterject: true,
		// Compaction
		capri.Compact:       true,
		capri.CompactNoArgs: true,
		// Commands
		capri.Commands:          true,
		capri.NativeGoalCommand: true,
		// History & archive
		capri.NativeHistorySearch: true,
		capri.NativeArchive:       true,
		capri.NativeDelete:        true,
		capri.NativeDirectDelete:  true,
		// Branch & rewind
		capri.Clone:              true,
		capri.Fork:               true,
		capri.RewindConversation: true,
		capri.RewindAll:          true,
		// Stats & context
		capri.SessionInfo:     true,
		capri.SessionStats:    true,
		capri.SessionUsage:    true,
		capri.ContextUsageCap: true,
		// Activity & subagents
		capri.TaskList:           true,
		capri.TaskOutput:         true,
		capri.LiveTaskCensus:     true,
		capri.TaskKill:           true,
		capri.TerminalBackground: true,
		capri.SubagentList:       true,
		capri.SubagentCancel:     true,
		capri.SubagentMessage:    true,
		capri.SubagentReuse:      true,
		// Extensions
		capri.CatalogMcp:               true,
		capri.CatalogMcpManage:         true,
		capri.CatalogPlugins:           true,
		capri.CatalogPluginsManage:     true,
		capri.CatalogPluginsCheck:      true,
		capri.CatalogPluginsUpdate:     true,
		capri.CatalogSkills:            true,
		capri.CatalogAgents:            true,
		capri.CatalogChanges:           true,
		capri.CatalogPermissions:       true,
		capri.CatalogPermissionsManage: true,
		capri.CatalogInbox:             true,
		capri.CatalogInboxManage:       true,
	}
	return capri.RuntimeInfo{
		ID:           RuntimeID,
		Name:         "OpenCode",
		Available:    d.Bin != "" || d.BaseURL != "",
		Capabilities: caps,
	}
}

func (d *Driver) RunBackground(ctx context.Context) {
	if !d.Info().Available {
		return
	}
	d.ensureSSE()
	<-ctx.Done()
	d.stopSSE()
}

func (d *Driver) Open(ctx context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	if _, err := d.endpoint(ctx, true); err != nil {
		return nil, protocol.OpenResult{}, err
	}
	d.ensureSSE()
	if err := d.waitSSEReady(ctx); err != nil {
		return nil, protocol.OpenResult{}, err
	}

	var sess ocSessionInfo
	if opts.NativeID == "" {
		agent := cmp.Or(strings.TrimSpace(opts.AgentPreset), "build")
		if opts.AgentPreset == "" && opts.Plan != nil && *opts.Plan {
			agent = "plan"
		}
		if err := d.validateModes(ctx, opts.Cwd, capri.ModePatch{Permission: opts.Permission, AgentPreset: opts.AgentPreset}); err != nil {
			return nil, protocol.OpenResult{}, err
		}
		payload := object{
			"location": ocLocation{Directory: opts.Cwd},
			"agent":    agent,
		}
		if id := opencodeSessionID(opts.ID); id != "" {
			payload["id"] = id
		}
		if opts.Model != "" {
			if prov, id, ok := parseModelID(opts.Model); ok {
				ref := ocModelRef{ProviderID: prov, ID: id, Variant: opts.Effort}
				payload["model"] = ref
			}
		}
		if rules := permissionRules(opts.Permission); rules != nil {
			payload["permissions"] = rules
		}
		if err := d.postData(ctx, "/api/session", payload, &sess); err != nil {
			return nil, protocol.OpenResult{}, mapAPIError(err)
		}
		if sess.ID == "" {
			return nil, protocol.OpenResult{}, errors.New("OpenCode 未返回会话 ID")
		}
	} else {
		if err := d.getData(ctx, true, "/api/session/"+url.PathEscape(opts.NativeID), &sess); err != nil {
			return nil, protocol.OpenResult{}, mapAPIError(err)
		}
		if sess.ID != opts.NativeID {
			return nil, protocol.OpenResult{}, protocol.ErrConflict
		}
		if sess.Location.Directory != "" && opts.Cwd != "" && !protocol.SameWorkspace(sess.Location.Directory, opts.Cwd) {
			return nil, protocol.OpenResult{}, protocol.ErrConflict
		}
	}

	p := newPeer(d, opts.ID, opts.Cwd, sess, sink)

	d.peersMu.Lock()
	if d.peers == nil {
		d.peers = make(map[string]*peer)
	}
	if d.peers[sess.ID] != nil {
		d.peersMu.Unlock()
		return nil, protocol.OpenResult{}, protocol.ErrSessionInUse
	}
	d.peers[sess.ID] = p
	d.peersMu.Unlock()

	// Seed model window cache (best-effort).
	p.refreshModelCache(ctx)
	// Sync explicit model/mode seeds on resume if provided.
	if opts.NativeID != "" {
		if opts.Model != "" {
			wantModel := opts.Model
			wantEffort := opts.Effort
			p.mu.Lock()
			change := p.model != wantModel || (wantEffort != "" && p.effort != wantEffort)
			p.mu.Unlock()
			if change {
				if err := p.SetModel(ctx, wantModel, wantEffort); err != nil {
					p.Close()
					return nil, protocol.OpenResult{}, err
				}
			}
		}
		// Surface any pending permission/form requests already awaiting user input.
		p.syncPendingInteractions(ctx)
	}

	// Register existing running child sessions, background shell jobs, and inbox items for SSE routing.
	go d.seedChildParents(p.id)
	go p.seedBackgroundTasks()
	go p.seedInbox()

	p.mu.Lock()
	result := protocol.OpenResult{
		NativeID:   p.id,
		Model:      p.model,
		Effort:     p.effort,
		WindowSize: p.windows[p.model],
	}
	p.mu.Unlock()
	return p, result, nil
}

func (d *Driver) removePeer(p *peer) {
	d.peersMu.Lock()
	if d.peers[p.id] == p {
		delete(d.peers, p.id)
	}
	for child, parent := range d.childParents {
		if parent == p.id {
			delete(d.childParents, child)
		}
	}
	d.peersMu.Unlock()
}

func (d *Driver) getPeer(nativeID string) *peer {
	d.peersMu.RLock()
	defer d.peersMu.RUnlock()
	return d.peers[nativeID]
}

func (d *Driver) snapshotPeers() []*peer {
	d.peersMu.RLock()
	defer d.peersMu.RUnlock()
	peers := make([]*peer, 0, len(d.peers))
	for _, p := range d.peers {
		peers = append(peers, p)
	}
	return peers
}

func (d *Driver) registerChild(childID, parentID string) {
	if childID == "" || parentID == "" || childID == parentID {
		return
	}
	d.peersMu.Lock()
	if d.childParents == nil {
		d.childParents = make(map[string]string)
	}
	d.childParents[childID] = parentID
	d.peersMu.Unlock()
}

func (d *Driver) parentOf(childID string) *peer {
	d.peersMu.RLock()
	parentID := d.childParents[childID]
	parent := d.peers[parentID]
	d.peersMu.RUnlock()
	return parent
}

func (d *Driver) seedChildParents(parentID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var jobs []ocJob
	if err := d.getData(ctx, false, "/api/experimental/job?sessionID="+url.QueryEscape(parentID)+"&kind=subagent", &jobs); err != nil {
		return
	}
	for _, job := range jobs {
		if job.ChildSessionID != "" {
			d.registerChild(job.ChildSessionID, parentID)
		}
	}
}
