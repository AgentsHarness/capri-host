package rpc

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// codexRelPath resolves target relative to base, falling back to symlink and
// canonical-case resolution when either side uses symlinks, junctions, or
// differing case on Windows.
func codexRelPath(base, target string) (string, error) {
	rel, err := filepath.Rel(base, target)
	if err == nil && filepath.IsLocal(rel) {
		return rel, nil
	}
	resolvedBase := base
	if b, e := filepath.EvalSymlinks(base); e == nil {
		resolvedBase = b
	}
	resolvedDir := filepath.Dir(target)
	if d, e := filepath.EvalSymlinks(resolvedDir); e == nil {
		resolvedDir = d
	}
	return filepath.Rel(resolvedBase, filepath.Join(resolvedDir, filepath.Base(target)))
}

// cleanCodexRolloutPath strips Windows verbatim prefixes (\\?\, \\?\UNC\)
// emitted by Rust std::fs::canonicalize while still rejecting uncleaned paths
// or traversal segments.
func cleanCodexRolloutPath(raw string) (string, bool) {
	if raw == "" || strings.ContainsRune(raw, 0) {
		return "", false
	}
	stripped := filepath.FromSlash(protocol.StripWindowsVerbatim(raw))
	if !filepath.IsAbs(stripped) || filepath.Clean(stripped) != stripped {
		return "", false
	}
	return protocol.NormalizePath(stripped), true
}

// Open only a native, local rollout. Codex compresses old JSONL logs in
// place, retaining the original path in the thread index.
func codexRollout(thread object) (io.Reader, func(), error) {
	home := protocol.NormalizePath(stdio.Text(thread["archiveHome"]))
	path, ok := cleanCodexRolloutPath(stdio.Text(thread["path"]))
	id := stdio.Text(thread["id"])
	if id == "" || !filepath.IsAbs(home) || !ok {
		return nil, nil, protocol.ErrInvalid
	}
	folder := "sessions"
	if thread["historyBase"] == true {
		if archivedRel, err := codexRelPath(filepath.Join(home, "archived_sessions"), path); err == nil && filepath.IsLocal(archivedRel) {
			folder = "archived_sessions"
		}
	}
	suffix := "-" + id
	if rollout := stdio.Text(thread["rolloutID"]); rollout != "" && rollout != id {
		suffix += "_" + rollout
	} else if _, rollout, ok := strings.Cut(strings.TrimSuffix(filepath.Base(path), ".jsonl"), suffix+"_"); ok && rollout != "" {
		// Rewind creates a new immutable rollout for the same logical thread.
		suffix += "_" + rollout
	}
	rel, err := codexRelPath(filepath.Join(home, folder), path)
	if err != nil || !filepath.IsLocal(rel) ||
		!strings.HasPrefix(filepath.Base(rel), "rollout-") || !strings.HasSuffix(filepath.Base(rel), suffix+".jsonl") {
		return nil, nil, protocol.ErrInvalid
	}
	base, err := os.OpenRoot(home)
	if err != nil {
		return nil, nil, err
	}
	defer base.Close()
	info, err := base.Lstat(folder)
	if err != nil || !info.IsDir() {
		return nil, nil, protocol.ErrInvalid
	}
	root, err := base.OpenRoot(folder)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	info, err = root.Lstat(rel)
	compressed := os.IsNotExist(err)
	if compressed {
		rel += ".zst"
		info, err = root.Lstat(rel)
	}
	if err != nil || !info.Mode().IsRegular() {
		return nil, nil, protocol.ErrInvalid
	}
	file, err := root.Open(rel)
	if err != nil {
		return nil, nil, err
	}
	current, err := file.Stat()
	if err != nil || !os.SameFile(info, current) {
		file.Close()
		return nil, nil, protocol.ErrConflict
	}
	src := io.LimitReader(file, current.Size())
	closeFile := func() { file.Close() }
	if !compressed {
		return src, closeFile, nil
	}
	reader, err := readZstd(src)
	if err != nil {
		file.Close()
		return nil, nil, err
	}
	return reader, func() { reader.Close(); file.Close() }, nil
}

type rolloutTurn struct {
	views                        map[string]object
	model, permission            string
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
		delete(turn, "archivePermission")
		turn["archiveUsageIncomplete"] = true
		if id := stdio.Text(turn["id"]); id != "" {
			bills[id] = &rolloutTurn{views: missingImageViews(turn)}
		}
	}
	if ctx.Err() != nil {
		return
	}
	file, closeFile, err := codexRollout(thread)
	if err != nil {
		return
	}
	defer closeFile()
	if !scanCodexUsage(ctx, file, thread, bills) {
		return
	}
	for _, turn := range turns {
		bill := bills[stdio.Text(turn["id"])]
		if bill == nil {
			continue
		}
		if bill.permission != "" {
			turn["archivePermission"] = bill.permission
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
	Sandbox     any    `json:"sandbox_policy"`
	Reviewer    string `json:"approvals_reviewer"`
	Approval    any    `json:"approval_policy"`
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

func (data *rolloutPayload) permission() string {
	switch stdio.Text(stdio.Map(data.Sandbox)["type"]) {
	case "read-only":
		return "read-only"
	case "danger-full-access":
		if data.Approval == "never" {
			return "danger-full-access"
		}
	case "workspace-write":
		if data.Approval == "on-request" {
			switch data.Reviewer {
			case "auto_review", "guardian_subagent":
				return "auto"
			case "user", "":
				return defaultCodexPermission
			}
		}
	case "":
		return ""
	}
	return "custom"
}

func scanCodexUsage(ctx context.Context, src io.Reader, thread object, bills map[string]*rolloutTurn) bool {
	scanner := logScanner(src)
	validHeader := func(line []byte) bool {
		var header struct {
			Type    string
			Payload struct{ ID, Cwd string }
		}
		return json.Unmarshal(line, &header) == nil && header.Type == "session_meta" &&
			matchesCodexSession(thread, header.Payload.ID, header.Payload.Cwd)
	}
	if !scanner.Scan() || !validHeader(scanner.Bytes()) {
		return false
	}
	threadID := stdio.Text(thread["id"])
	var active string
	var images rolloutImages
	var total int64
	for scanner.Scan() {
		if ctx.Err() != nil {
			return false
		}
		var row struct {
			Type    string
			Payload rolloutPayload
		}
		if json.Unmarshal(scanner.Bytes(), &row) != nil {
			return false
		}
		if row.Type == "session_meta" {
			if !validHeader(scanner.Bytes()) {
				return false
			}
			continue
		}
		data := &row.Payload
		if current := bills[active]; current != nil && len(current.views) > 0 &&
			(data.ThreadID == "" || data.ThreadID == threadID) && (data.TurnID == "" || data.TurnID == active) {
			images.projected(scanner.Bytes(), row.Type, data.Type, current.views)
		}
		bill := bills[data.TurnID]
		switch row.Type {
		case "turn_context":
			if data.TurnID == "" {
				bill = bills[active]
			}
			if bill != nil && (data.ThreadID == "" || data.ThreadID == threadID) {
				if bill.model == "" {
					bill.model = data.Model
				}
				if permission := data.permission(); permission != "" {
					bill.permission = permission
				}
			}
		case "token_usage_record":
			if bill != nil {
				bill.addRecord(data, threadID)
			}
		case "event_msg":
			if data.ThreadID != "" && data.ThreadID != threadID {
				continue
			}
			// Older rollouts only have token_count. Count an advance once
			// while inside the exact task_started/task_complete boundary.
			switch data.Type {
			case "task_started", "turn_started":
				images = rolloutImages{}
				active = data.TurnID
				if bill != nil {
					bill.started = true
				}
			case "task_complete", "turn_complete", "turn_completed", "turn_aborted":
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
