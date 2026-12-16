package rpc

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

var _ protocol.SessionArchive = (*Driver)(nil)

func publicSessionID(kind, nativeID string) string {
	hash := sha256.Sum256([]byte(nativeID))
	return kind + "_" + hex.EncodeToString(hash[:16])
}

func (driver *Driver) ArchiveID(nativeID string) string {
	return publicSessionID(driver.Kind, nativeID)
}

// Keep reads off the writable connection. Listing and paging history must
// never resume a thread, subscribe to its events, or interrupt a live turn
// when a browser abandons a large read. Reuse the process across a burst.
type archiveClient struct {
	mu     sync.Mutex
	client *stdio.Client
	idle   *time.Timer
	home   string
	closed bool
}

func (driver *Driver) CloseArchive() {
	reader := &driver.archive
	reader.mu.Lock()
	reader.closed = true
	client := reader.client
	reader.client = nil
	if reader.idle != nil {
		reader.idle.Stop()
	}
	reader.mu.Unlock()
	if client != nil {
		client.Close()
	}
}

func (driver *Driver) archiveReader(ctx context.Context) (*stdio.Client, func(), error) {
	reader := &driver.archive
	reader.mu.Lock()
	if reader.closed || ctx.Err() != nil {
		reader.mu.Unlock()
		return nil, nil, cmp.Or(ctx.Err(), context.Canceled)
	}
	if reader.idle != nil {
		reader.idle.Stop()
	}
	if reader.client != nil {
		select {
		case <-reader.client.Done():
			reader.client = nil
		default:
		}
	}
	if reader.client == nil {
		var args []string
		if driver.Kind == "dsh" {
			patch, cleanup, err := harnessPatch()
			if err != nil {
				reader.mu.Unlock()
				return nil, nil, err
			}
			defer cleanup()
			args = []string{"--patch", patch}
		}
		client, reply, err := driver.spawnInitialized(ctx, args...)
		if err != nil {
			reader.mu.Unlock()
			return nil, nil, err
		}
		reader.home = stdio.Text(reply["codexHome"])
		reader.client = client
	}
	client := reader.client
	return client, func() {
		var timer *time.Timer
		timer = time.AfterFunc(25*time.Second, func() {
			reader.mu.Lock()
			if reader.idle != timer || reader.client != client {
				reader.mu.Unlock()
				return
			}
			reader.client = nil
			reader.mu.Unlock()
			client.Close()
		})
		reader.idle = timer
		reader.mu.Unlock()
	}, nil
}

func number(value any) int64 {
	n, _ := value.(float64)
	return int64(n)
}

func codexRoot(thread object) bool {
	source := stdio.Map(thread["source"])
	return thread["parentThreadId"] == nil && thread["ephemeral"] != true && source["subagent"] == nil && source["subAgent"] == nil && source["internal"] == nil
}

func (driver *Driver) ArchiveSessions(ctx context.Context) ([]protocol.DiscoveredSession, error) {
	client, release, err := driver.archiveReader(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	var rows []object
	switch driver.Kind {
	case "codex":
		rows, err = codexHistoryPages(ctx, client, "thread/list", object{
			"archived": false, "modelProviders": []string{}, "sourceKinds": []string{"cli", "vscode", "appServer", "exec"}, "sortKey": "updated_at",
		})
		if err != nil {
			return nil, err
		}
	case "dsh":
		listing, err := call(client, ctx, "_capri/archive/list", object{})
		if err != nil {
			return nil, err
		}
		items, ok := listing["items"].([]any)
		if !ok {
			return nil, protocol.ErrConflict
		}
		for _, v := range items {
			rows = append(rows, stdio.Map(v))
		}
	default:
		return nil, protocol.ErrUnsupported
	}
	var result []protocol.DiscoveredSession
	for _, row := range rows {
		id, cwd := stdio.Text(row["id"]), stdio.Text(row["cwd"])
		if id == "" || !filepath.IsAbs(cwd) {
			continue
		}
		created, updated := number(row["createdAt"]), number(row["updatedAt"])
		if driver.Kind == "codex" {
			if !codexRoot(row) {
				continue
			}
			created *= 1000
			updated *= 1000
		}
		title := strings.TrimSpace(stdio.Text(row["name"]))
		if title == "" {
			preview := []rune(strings.Join(strings.Fields(stdio.Text(row["preview"])), " "))
			title = string(preview[:min(len(preview), 120)])
		}
		if title == "" && row["unreadable"] != true {
			continue
		}
		source := protocol.HistorySource{ID: driver.ArchiveID(id), NativeID: id, Cwd: filepath.Clean(cwd)}
		result = append(result, protocol.DiscoveredSession{HistorySource: source, Title: title, Created: created, Updated: max(created, updated)})
	}
	return result, nil
}

func (driver *Driver) Replay(ctx context.Context, source protocol.HistorySource) ([]object, error) {
	if source.ID == "" || source.NativeID == "" || !filepath.IsAbs(source.Cwd) {
		return nil, protocol.ErrInvalid
	}
	client, release, err := driver.archiveReader(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	replay := archiveReplay{source: source}
	switch driver.Kind {
	case "dsh":
		reply, err := call(client, ctx, "_capri/archive/read", object{"sessionId": source.NativeID, "cwd": source.Cwd})
		if err != nil {
			return nil, err
		}
		events, ok := reply["events"].([]any)
		if !ok || reply["sessionId"] != source.NativeID || !branchDirectory(source.Cwd, stdio.Text(reply["cwd"])) {
			return nil, protocol.ErrConflict
		}
		replay.dshEvents(events)
	case "codex":
		info, err := call(client, ctx, "thread/read", object{"threadId": source.NativeID, "includeTurns": false})
		if err != nil {
			return nil, err
		}
		thread := stdio.Map(info["thread"])
		if thread["id"] != source.NativeID || !codexRoot(thread) || !branchDirectory(source.Cwd, stdio.Text(thread["cwd"])) {
			return nil, protocol.ErrConflict
		}
		turns, err := codexTurns(ctx, client, source.NativeID)
		if err != nil {
			return nil, err
		}
		thread["archiveHome"] = driver.archive.home
		codexArchiveUsage(ctx, thread, turns)
		replay.codexEvents(turns, number(thread["createdAt"])*1000)
	default:
		return nil, protocol.ErrUnsupported
	}
	return replay.rows, ctx.Err()
}
