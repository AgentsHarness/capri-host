package rpc

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// A fork refers to an immutable prefix of a specific rollout. The parent's
// current database view may already include later turns or a rollback.
type historyBase struct {
	ThreadID  string `json:"thread_id"`
	RolloutID string `json:"rollout_id"`
	End       int64  `json:"end_byte_offset"`
}

type rolloutHeader struct {
	Type    string
	Payload struct {
		ID, Cwd string
		Base    *historyBase `json:"history_base"`
	}
}

func codexHeader(thread object) (rolloutHeader, error) {
	var header rolloutHeader
	file, closeFile, err := codexRollout(thread)
	if err != nil {
		return header, err
	}
	defer closeFile()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(nil, 64<<20)
	if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &header) != nil || header.Type != "session_meta" || header.Payload.ID != thread["id"] {
		return header, protocol.ErrConflict
	}
	return header, nil
}

func (base *historyBase) prefix(ctx context.Context, home string, depth int) ([]object, error) {
	if base == nil || base.End == 0 {
		return nil, nil
	}
	if depth >= 64 || base.ThreadID == "" || base.End < 0 {
		return nil, protocol.ErrConflict
	}
	root, err := os.OpenRoot(home)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	// Codex stores the referenced rollout in history_base.thread_id unless
	// rollout_id is explicit. A fork can reference another thread's rollout.
	rolloutID := cmp.Or(base.RolloutID, base.ThreadID)
	var path, owner string
	for _, folder := range []string{"sessions", "archived_sessions"} {
		err := fs.WalkDir(root.FS(), folder, func(name string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			threadID, segment := codexRolloutIDs(entry.Name())
			if !entry.Type().IsRegular() || segment != rolloutID || base.RolloutID != "" && threadID != base.ThreadID {
				return nil
			}
			owner = threadID
			path = filepath.Join(home, filepath.FromSlash(strings.TrimSuffix(name, ".zst")))
			return fs.SkipAll
		})
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		if path != "" {
			break
		}
	}
	if path == "" {
		return nil, fmt.Errorf("%w，找不到 Codex 历史分段 %q", protocol.ErrConflict, rolloutID)
	}
	thread := object{"archiveHome": home, "path": path, "id": owner, "historyBase": true, "rolloutID": rolloutID, "endOffset": base.End}
	header, err := codexHeader(thread)
	if err != nil {
		return nil, err
	}
	thread["cwd"] = header.Payload.Cwd
	inherited, err := header.Payload.Base.prefix(ctx, home, depth+1)
	if err != nil {
		return nil, err
	}
	return codexRolloutTurns(ctx, thread, inherited)
}
