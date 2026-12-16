package rpc

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func branchDirectory(left, right string) bool {
	if !filepath.IsAbs(left) || !filepath.IsAbs(right) {
		return false
	}
	if left == right {
		return true
	}
	a, err := os.Stat(left)
	if err != nil || !a.IsDir() {
		return false
	}
	b, err := os.Stat(right)
	return err == nil && os.SameFile(a, b)
}

func (p *peer) matchesThread(thread object, id string) bool {
	return id != "" && thread["id"] == id && codexRoot(thread) &&
		branchDirectory(p.cwd, stdio.Text(thread["cwd"]))
}

func (p *peer) codexBranchThread(ctx context.Context) (object, error) {
	result, err := call(p.client, ctx, "thread/read", object{"threadId": p.id, "includeTurns": false})
	if err != nil {
		return nil, err
	}
	thread := stdio.Map(result["thread"])
	if !p.matchesThread(thread, p.id) {
		return nil, protocol.ErrConflict
	}
	return thread, nil
}

// Steers and injected messages can share a turn. Native fork and revert both
// act on a whole turn, so expose one point per turn with a user message.
func (p *peer) codexBranchPoints(ctx context.Context, rewind bool) ([]branchPoint, []object, error) {
	thread, err := p.codexBranchThread(ctx)
	if err != nil {
		return nil, nil, err
	}
	if rewind && thread["historyMode"] != "paginated" {
		return nil, nil, protocol.ErrUnsupported
	}
	if stdio.Map(thread["status"])["type"] == "active" {
		return nil, nil, protocol.ErrBusy
	}
	turns, err := codexTurns(ctx, p.client, p.id)
	if err != nil {
		return nil, nil, err
	}
	var points []branchPoint
	for i, turn := range turns {
		switch turn["status"] {
		case "completed", "failed", "interrupted":
		case "inProgress":
			return nil, nil, protocol.ErrBusy
		default:
			return nil, nil, protocol.ErrConflict
		}
		for _, raw := range stdio.List(turn["items"]) {
			item := stdio.Map(raw)
			if item["type"] != "userMessage" {
				continue
			}
			var text []string
			for _, content := range stdio.List(item["content"]) {
				block := stdio.Map(content)
				if block["type"] == "text" {
					text = append(text, stdio.Text(block["text"]))
				}
			}
			points = append(points, branchPoint{ID: stdio.Text(turn["id"]), Text: strings.Join(text, "\n"), turn: i})
			break
		}
	}
	return points, turns, nil
}

func (p *peer) forkCodex(ctx context.Context, turns []object, selected branchPoint) (*protocol.DiscoveredSession, error) {
	if len(turns) == 0 {
		return nil, protocol.ErrConflict
	}
	p.mu.Lock()
	permission, model, effort := p.permission, p.model, p.effort
	p.mu.Unlock()
	params := object{
		"threadId": p.id, "cwd": p.cwd, "excludeTurns": true,
		"sandbox": permission, "approvalPolicy": "on-request", "approvalsReviewer": "user",
	}
	if permission == "danger-full-access" {
		params["approvalPolicy"] = "never"
	}
	if model != "" {
		params["model"] = model
	}
	if effort != "" {
		params["config"] = object{"model_reasoning_effort": effort}
	}
	if selected.ID != "" {
		params["lastTurnId"] = selected.ID
		turns = turns[:selected.turn+1]
	}
	// Fork subscribes this connection to its new thread. Prevent an archive
	// refresh from resuming that child until we release our own subscription.
	p.driver.start.Lock()
	defer p.driver.start.Unlock()
	result, err := call(p.client, ctx, "thread/fork", params)
	if err != nil {
		return nil, err
	}
	thread := stdio.Map(result["thread"])
	id := stdio.Text(thread["id"])
	if id == p.id || !p.matchesThread(thread, id) || thread["forkedFromId"] != p.id || p.driver.peers[id] != nil {
		return nil, protocol.ErrConflict
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = call(p.client, cleanup, "thread/unsubscribe", object{"threadId": id})
	}()
	// Some older servers ignore unknown parameters. Verify the exact native
	// prefix, especially when an earlier lastTurnId was requested.
	if err := checkCodexPrefix(ctx, p.client, id, turns); err != nil {
		return nil, err
	}
	created := number(thread["createdAt"]) * 1000
	return &protocol.DiscoveredSession{
		HistorySource: protocol.HistorySource{ID: publicSessionID("codex", id), NativeID: id, Cwd: p.cwd},
		Title:         stdio.Text(thread["name"]), Created: created, Updated: created,
	}, nil
}

func checkCodexPrefix(ctx context.Context, client *stdio.Client, id string, expected []object) error {
	actual, err := codexTurns(ctx, client, id)
	if err != nil {
		return err
	}
	if len(actual) != len(expected) {
		return protocol.ErrConflict
	}
	for i, turn := range actual {
		if turn["id"] != expected[i]["id"] {
			return protocol.ErrConflict
		}
	}
	return nil
}
