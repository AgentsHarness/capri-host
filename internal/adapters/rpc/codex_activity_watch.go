package rpc

import (
	"context"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/agentio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Native item events are hints, not grants. Re-read Codex's registry on a
// worker so the stdout reader can continue delivering RPC replies. Serialize
// snapshots with session/activity to avoid publishing stale lifecycle edges.
type codexActivityWatch struct {
	read sync.Mutex
	wake chan struct{} // protected by peer.mu, nil between bursts of activity
}

func (p *peer) observeCodexItem(item object, completed bool) {
	switch item["type"] {
	case "subAgentActivity":
		if stdio.Text(item["agentThreadId"]) != "" {
			p.watchCodexActivity(&p.codex.childWatch, true)
		}
	case "collabAgentToolCall":
		if completed && item["senderThreadId"] == p.id && len(stdio.List(item["receiverThreadIds"])) > 0 {
			p.noteCodexSpawn(item)
			p.watchCodexActivity(&p.codex.childWatch, true)
		}
	case "commandExecution":
		if id := stdio.Text(item["processId"]); id != "" {
			p.observeCodexTerminal(id, item, completed)
			p.watchCodexActivity(&p.codex.terminalWatch, true)
		}
	}
}

func (p *peer) noteCodexSpawn(item object) {
	if item["tool"] != "spawnAgent" || item["status"] != "completed" {
		return
	}
	preview := protocol.BranchPreview(stdio.Text(item["prompt"]))
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.codex.childSpawns == nil {
		p.codex.childSpawns = make(map[string]string)
	}
	for _, receiver := range stdio.List(item["receiverThreadIds"]) {
		if id := stdio.Text(receiver); id != "" && id != p.id {
			p.codex.childSpawns[id] = preview
		}
	}
}

// A running command may not be present in thread/items/list yet. Retain its
// bounded live tail on the owning peer until the registry reports its exit.
type codexTerminalLog struct {
	itemID    string
	output    agentio.OutputTail
	truncated bool
	failed    bool
}

func (log *codexTerminalLog) append(text string) {
	log.truncated = log.truncated || log.output.Len()+len(text) > streamLimit
	log.output.Append([]byte(text))
}

func (log *codexTerminalLog) text() string {
	text := log.output.String()
	for log.truncated && len(text) > 0 && !utf8.RuneStart(text[0]) {
		text = text[1:]
	}
	return text
}

func (p *peer) observeCodexTerminal(id string, item object, completed bool) {
	itemID := stdio.Text(item["id"])
	if itemID == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.codex.terminalLogs == nil {
		p.codex.terminalLogs = make(map[string]*codexTerminalLog)
	}
	log := p.codex.terminalLogs[id]
	if completed && log != nil && log.itemID != itemID {
		return
	}
	if completed && !p.codex.terminals[id].Running {
		delete(p.codex.terminalLogs, id)
		return
	}
	if log == nil || log.itemID != itemID {
		log = &codexTerminalLog{itemID: itemID}
		p.codex.terminalLogs[id] = log
	}
	if completed {
		log.failed = number(item["exitCode"]) != 0 || item["status"] == "failed"
		if output := stdio.Text(item["aggregatedOutput"]); output != "" {
			log.output, log.truncated = agentio.OutputTail{}, false
			log.append(output)
		}
	}
}

func (p *peer) codexTerminalDelta(itemID, text string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, log := range p.codex.terminalLogs {
		if log.itemID == itemID {
			log.append(text)
			return
		}
	}
}

type codexChildFinish struct {
	status string
	turnID string
	output string
}

func codexChildResult(turn object) codexChildFinish {
	finish := codexChildFinish{turnID: stdio.Text(turn["id"])}
	switch turn["status"] {
	case "interrupted":
		finish.status = "cancelled"
	case "failed":
		finish.status = "failed"
	case "completed":
		finish.status = "completed"
		items := stdio.List(turn["items"])
		for index := len(items) - 1; index >= 0; index-- {
			item := stdio.Map(items[index])
			if item["type"] == "agentMessage" && item["phase"] != "commentary" {
				finish.output = stdio.Text(item["text"])
				break
			}
		}
	}
	return finish
}

func (d *Driver) codexChildChanged(client *stdio.Client, id string, turn object) {
	d.mu.RLock()
	var peers []*peer
	for _, p := range d.peers {
		if p.client == client && p.resources.Load() {
			peers = append(peers, p)
		}
	}
	d.mu.RUnlock()
	for _, p := range peers {
		p.mu.Lock()
		_, active := p.codex.children[id]
		_, spawned := p.codex.childSpawns[id]
		if (active || spawned) && turn != nil {
			// A queued follow-up can start before the registry is sampled.
			// In that case only the latest turn determines the final state.
			if p.codex.childStatus == nil {
				p.codex.childStatus = make(map[string]codexChildFinish)
			}
			if finish := codexChildResult(turn); finish.status != "" || turn["status"] == "inProgress" {
				p.codex.childStatus[id] = finish
			}
		}
		p.mu.Unlock()
		if active || spawned {
			p.watchCodexActivity(&p.codex.childWatch, true)
		}
	}
}

func (p *peer) watchCodexActivity(w *codexActivityWatch, changed bool) {
	if p.client == nil || p.driver == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if w.wake == nil {
		w.wake = make(chan struct{}, 1)
		p.resources.Store(true)
		go p.followCodexActivity(w, w.wake)
	} else if changed {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

func (p *peer) followCodexActivity(w *codexActivityWatch, wake <-chan struct{}) {
	src := protocol.HistorySource{ID: p.publicID, NativeID: p.id, Cwd: p.cwd}
	for {
		// Allow registration and an immediately queued next turn to settle.
		// A short foreground command never needs its own activity row.
		select {
		case <-p.Done():
			return
		case <-time.After(300 * time.Millisecond):
		}
		select {
		case <-wake:
		default:
		}
		if current, _ := p.driver.attachedPeer(src); current != p {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		if w == &p.codex.childWatch {
			_, _ = p.driver.codexChildren(ctx, src)
		} else {
			_, _ = p.driver.codexTasks(ctx, src)
		}
		cancel()
		p.mu.Lock()
		live := len(p.codex.terminals)
		if w == &p.codex.childWatch {
			live = len(p.codex.children)
		}
		if live == 0 && len(wake) == 0 {
			w.wake = nil
			p.resources.Store(p.codex.childWatch.wake != nil || p.codex.terminalWatch.wake != nil)
			p.mu.Unlock()
			return
		}
		p.mu.Unlock()
		// A lost completion must not pin a session after the UI disconnects.
		select {
		case <-p.Done():
			return
		case <-wake:
		case <-time.After(10 * time.Second):
		}
	}
}
