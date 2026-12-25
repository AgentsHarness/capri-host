package rpc

import (
	"context"
	"encoding/json"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/timeline"
)

func (driver *Driver) sessionChanges(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	switch driver.Kind {
	case "dsh":
		return driver.dshSessionChanges(ctx, src)
	case "codex":
		return driver.codexSessionChanges(ctx, src)
	case "agy":
		return driver.agySessionChanges(ctx, src)
	default:
		return nil, protocol.ErrUnsupported
	}
}

func (driver *Driver) dshSessionChanges(ctx context.Context, src protocol.HistorySource) (any, error) {
	if p, err := driver.attachedPeer(src); err == nil && p != nil {
		if result, err := call(p.client, ctx, "_capri/catalog/changes", object{"sessionId": p.id}); err == nil {
			if items := stdio.Map(result["items"]); items != nil {
				if files := stdio.List(items["files"]); len(files) > 0 {
					return object{"files": files}, nil
				}
			}
		}
	}
	rows, err := driver.Replay(ctx, src)
	if err != nil {
		return object{"files": []timeline.SessionDiffFile{}}, nil
	}
	acc := timeline.NewSessionDiffAccumulator(src.Cwd)
	acc.CollectFromReplay(rows)
	return object{"files": acc.Files()}, nil
}

func (driver *Driver) codexSessionChanges(ctx context.Context, src protocol.HistorySource) (any, error) {
	acc := timeline.NewSessionDiffAccumulator(src.Cwd)
	if rows, err := driver.Replay(ctx, src); err == nil {
		acc.CollectFromReplay(rows)
	}
	if p, err := driver.attachedPeer(src); err == nil && p != nil {
		p.mu.Lock()
		liveDiff := p.codex.turnDiff
		activeTurn := p.turn != ""
		p.mu.Unlock()
		if liveDiff != "" && (activeTurn || len(acc.Files()) == 0) {
			acc.AddMultiFilePatch(liveDiff)
		}
	}
	return object{"files": acc.Files()}, nil
}

func (driver *Driver) agySessionChanges(ctx context.Context, src protocol.HistorySource) (any, error) {
	rows, ok, err := driver.replayAGYLocal(ctx, src)
	if !ok || err != nil {
		return object{"files": []timeline.SessionDiffFile{}}, nil
	}
	acc := timeline.NewSessionDiffAccumulator(src.Cwd)
	acc.CollectFromReplay(rows)
	return object{"files": acc.Files()}, nil
}
