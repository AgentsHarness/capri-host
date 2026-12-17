package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
)

// A CLI-only installation may have rollouts before the state database has
// been created. Use the same bounded head scan as Codex's file catalog.
func codexFiles(ctx context.Context, home, id string) ([]codexThread, error) {
	root, err := os.OpenRoot(home)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Lstat("sessions")
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, nil
	}
	latest := map[string]codexThread{}
	err = fs.WalkDir(root.FS(), "sessions", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		name := strings.TrimSuffix(entry.Name(), ".zst")
		if !entry.Type().IsRegular() || !strings.HasPrefix(name, "rollout-") || !strings.HasSuffix(name, ".jsonl") {
			return nil
		}
		// YYYY-MM-DDThh-mm-ss is followed by the thread's UUID.
		stem := strings.TrimSuffix(name, ".jsonl")
		prefix := len("rollout-2006-01-02T15-04-05-")
		if len(stem) <= prefix {
			return nil
		}
		owner, rollout, _ := strings.Cut(stem[prefix:], "_")
		if id != "" && owner != id {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		file := filepath.Join(home, filepath.FromSlash(strings.TrimSuffix(path, ".zst")))
		t := codexThread{id: owner, path: file, updated: info.ModTime().UnixMilli()}
		if file > latest[owner].path && t.readHead(ctx, home, rollout) {
			latest[owner] = t
		}
		return nil
	})
	threads := make([]codexThread, 0, len(latest))
	for _, t := range latest {
		threads = append(threads, t)
	}
	return threads, err
}

func (t *codexThread) readHead(ctx context.Context, home, rollout string) bool {
	src, closeFile, err := codexRollout(object{"archiveHome": home, "path": t.path, "id": t.id, "rolloutID": rollout})
	if err != nil {
		return false
	}
	defer closeFile()
	lines := 0
	err = scanLog(ctx, src, func(line []byte) error {
		if lines >= 210 {
			return io.EOF
		}
		lines++
		var row struct {
			Type    string
			Payload object
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		p := row.Payload
		if lines == 1 {
			if row.Type != "session_meta" || p["id"] != t.id || p["attached_thread"] == true || p["parent_thread_id"] != nil {
				return io.EOF
			}
			switch p["source"] {
			case "cli", "vscode", "appServer", "app_server", "exec":
			default:
				return io.EOF
			}
			t.cwd = stdio.Text(p["cwd"])
			t.created = t.updated
			if stamp, err := time.Parse(time.RFC3339Nano, stdio.Text(p["timestamp"])); err == nil {
				t.created = stamp.UnixMilli()
			}
			return nil
		}
		if row.Type != "event_msg" {
			return nil
		}
		switch p["type"] {
		case "user_message":
			t.preview = stdio.Text(p["message"])
		case "thread_goal_updated":
			t.preview = stdio.Text(stdio.Map(p["goal"])["objective"])
		case "item_completed":
			item := stdio.Map(p["item"])
			if item["type"] == "UserMessage" {
				for _, block := range stdio.List(item["content"]) {
					if text := stdio.Text(stdio.Map(block)["text"]); text != "" {
						t.preview = text
						break
					}
				}
			}
		}
		if t.preview != "" {
			return io.EOF
		}
		return nil
	})
	return errors.Is(err, io.EOF) && filepath.IsAbs(t.cwd) && t.preview != ""
}
