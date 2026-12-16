package rpc

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// The app-server's turn pages omit billing. Read only the rollout belonging
// to the already authenticated thread, under this app-server's own Codex home.
func codexRollout(thread object) (*os.File, int64, error) {
	home, path, id := stdio.Text(thread["archiveHome"]), stdio.Text(thread["path"]), stdio.Text(thread["id"])
	if id == "" || !filepath.IsAbs(home) || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, 0, protocol.ErrInvalid
	}
	rel, err := filepath.Rel(filepath.Join(home, "sessions"), path)
	if err != nil || !filepath.IsLocal(rel) ||
		!strings.HasPrefix(filepath.Base(rel), "rollout-") || !strings.HasSuffix(filepath.Base(rel), "-"+id+".jsonl") {
		return nil, 0, protocol.ErrInvalid
	}
	base, err := os.OpenRoot(home)
	if err != nil {
		return nil, 0, err
	}
	defer base.Close()
	info, err := base.Lstat("sessions")
	if err != nil || !info.IsDir() {
		return nil, 0, protocol.ErrInvalid
	}
	root, err := base.OpenRoot("sessions")
	if err != nil {
		return nil, 0, err
	}
	defer root.Close()
	info, err = root.Lstat(rel)
	if err != nil || !info.Mode().IsRegular() {
		return nil, 0, protocol.ErrInvalid
	}
	file, err := root.Open(rel)
	if err != nil {
		return nil, 0, err
	}
	current, err := file.Stat()
	if err != nil || !os.SameFile(info, current) {
		file.Close()
		return nil, 0, protocol.ErrConflict
	}
	return file, current.Size(), nil
}

type rolloutTurn struct {
	model                        string
	charges, snapshots           []protocol.UsageDelta
	started, records, incomplete bool
	total                        int64
	responses                    map[string]bool
}

func codexArchiveUsage(ctx context.Context, thread object, turns []object) {
	if len(turns) == 0 {
		return
	}
	bills := make(map[string]*rolloutTurn, len(turns))
	for _, turn := range turns {
		delete(turn, "archiveUsage")
		delete(turn, "archiveModel")
		turn["archiveUsageIncomplete"] = true
		if id := stdio.Text(turn["id"]); id != "" {
			bills[id] = &rolloutTurn{}
		}
	}
	if ctx.Err() != nil {
		return
	}
	file, size, err := codexRollout(thread)
	if err != nil {
		return
	}
	defer file.Close()
	if !scanCodexUsage(ctx, io.LimitReader(file, size), thread, bills) {
		return
	}
	for _, turn := range turns {
		bill := bills[stdio.Text(turn["id"])]
		if bill == nil {
			continue
		}
		deltas := bill.charges
		if !bill.records {
			deltas = bill.snapshots
		}
		if len(deltas) == 0 && (!bill.started || turn["status"] != "interrupted" && turn["status"] != "failed") {
			continue
		}
		turn["archiveUsage"] = deltas
		turn["archiveModel"] = bill.model
		turn["archiveUsageIncomplete"] = bill.incomplete
	}
}

type rolloutPayload struct {
	Type, Model string
	ThreadID    string `json:"thread_id"`
	TurnID      string `json:"turn_id"`
	ResponseID  string `json:"response_id"`
	Usage       codexTokens
	ThreadUsage codexTokens `json:"thread_token_usage"`
	Info        *struct {
		Last  codexTokens `json:"last_token_usage"`
		Total codexTokens `json:"total_token_usage"`
	}
}

func scanCodexUsage(ctx context.Context, src io.Reader, thread object, bills map[string]*rolloutTurn) bool {
	scanner := bufio.NewScanner(src)
	scanner.Buffer(make([]byte, 64<<10), 64<<20)
	var header struct {
		Type    string
		Payload struct{ ID, Cwd string }
	}
	if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &header) != nil || header.Type != "session_meta" ||
		header.Payload.ID != thread["id"] || !branchDirectory(header.Payload.Cwd, stdio.Text(thread["cwd"])) {
		return false
	}
	var active string
	var total int64
	for scanner.Scan() {
		if ctx.Err() != nil {
			return false
		}
		var row struct {
			Type    string
			Payload rolloutPayload
		}
		if json.Unmarshal(scanner.Bytes(), &row) != nil || row.Type == "session_meta" {
			return false
		}
		data := &row.Payload
		bill := bills[data.TurnID]
		switch row.Type {
		case "turn_context":
			if bill != nil && bill.model == "" && (data.ThreadID == "" || data.ThreadID == header.Payload.ID) {
				bill.model = data.Model
			}
		case "token_usage_record":
			if bill != nil {
				bill.addRecord(data, header.Payload.ID)
			}
		case "event_msg":
			if data.ThreadID != "" && data.ThreadID != header.Payload.ID {
				continue
			}
			// Older rollouts only have token_count. Count an advance once
			// while inside the exact task_started/task_complete boundary.
			switch data.Type {
			case "task_started", "turn_started":
				active = data.TurnID
				if bill != nil {
					bill.started = true
				}
			case "task_complete", "turn_complete", "turn_aborted":
				active = ""
			case "token_count":
				if data.Info == nil || data.Info.Total.Total <= total {
					continue
				}
				total = data.Info.Total.Total
				if data.TurnID != "" && data.TurnID != active {
					continue
				}
				if bill := bills[active]; bill != nil && !bill.records {
					if delta, ok := data.Info.Last.delta(); ok {
						bill.snapshots = append(bill.snapshots, delta)
					} else {
						bill.incomplete = true
					}
				}
			}
		}
	}
	return scanner.Err() == nil && ctx.Err() == nil
}

func (bill *rolloutTurn) addRecord(data *rolloutPayload, threadID string) {
	bill.records = true
	if data.ThreadID != threadID {
		bill.incomplete = true
		return
	}
	usage, ok := data.Usage.delta()
	if !ok {
		bill.incomplete = true
		return
	}
	// A response ID need not be unique across providers. Prefer
	// the monotonic thread counter when the server records it.
	if cumulative := data.ThreadUsage.Total; cumulative > 0 {
		if cumulative <= bill.total {
			return
		}
		bill.total = cumulative
	} else if data.ResponseID != "" {
		if bill.responses == nil {
			bill.responses = map[string]bool{}
		}
		if bill.responses[data.ResponseID] {
			return
		}
		bill.responses[data.ResponseID] = true
	} else {
		bill.incomplete = true
		return
	}
	if data.Model != "" {
		bill.model = data.Model
	}
	bill.charges = append(bill.charges, usage)
}
