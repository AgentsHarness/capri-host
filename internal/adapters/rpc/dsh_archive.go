package rpc

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type dshHeader struct {
	Type, ID, Cwd, Origin string
	CreatedAt             int64
	Version               int
}

func (h dshHeader) visible() bool {
	return h.ID != "" && filepath.IsAbs(h.Cwd) && h.Origin != "side" && h.Origin != "subagent"
}

type dshLog struct {
	dshHeader
	path    string
	updated int64
	db      *sql.DB
}

// DSH escapes unsafe UTF-16 code units, including the escape character.
func dshSegment(id string) string {
	var b strings.Builder
	for _, c := range utf16.Encode([]rune(id)) {
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.' && id != "." && id != ".." {
			b.WriteByte(byte(c))
		} else {
			fmt.Fprintf(&b, "~%04X", c)
		}
	}
	return b.String()
}

var dshLogName = regexp.MustCompile(`^session(?:\.v([1-9][0-9]*))?\.jsonl(?:\.zstd)?$`)

func (log dshLog) readFile(root *os.Root, read func(io.Reader) error) error {
	info, err := root.Lstat(log.path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return protocol.ErrInvalid
	}
	file, err := root.Open(log.path)
	if err != nil {
		return err
	}
	defer file.Close()
	src := io.LimitReader(file, info.Size())
	if !strings.HasSuffix(log.path, ".zstd") {
		return read(src)
	}
	decoder, err := readZstd(src)
	if err != nil {
		return err
	}
	defer decoder.Close()
	return read(decoder)
}

// Only inspect the first frame for the catalog. A migration can leave older
// generations beside the committed file and temporary files in the directory.
func dshFile(root *os.Root, dir string) (dshLog, error) {
	var log dshLog
	entries, err := fs.ReadDir(root.FS(), filepath.ToSlash(dir))
	if err != nil {
		return log, err
	}
	latest := -1
	for _, entry := range entries {
		match := dshLogName.FindStringSubmatch(entry.Name())
		if match == nil || !entry.Type().IsRegular() {
			continue
		}
		version, _ := strconv.Atoi(match[1])
		if version < latest {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return log, err
		}
		latest = version
		log.path = filepath.Join(dir, entry.Name())
		log.updated = info.ModTime().UnixMilli()
	}
	if log.path == "" {
		return log, fs.ErrNotExist
	}
	err = log.readFile(root, func(src io.Reader) error {
		line, err := bufio.NewReader(io.LimitReader(src, 4<<20)).ReadBytes('\n')
		if err != nil {
			return err
		}
		return json.Unmarshal(line, &log.dshHeader)
	})
	if err != nil {
		return log, err
	}
	if log.Type != "session" || dshSegment(log.ID) != filepath.Base(dir) {
		return log, protocol.ErrConflict
	}
	return log, nil
}

func visitDSH(ctx context.Context, home, id string, visit func(*os.Root, dshLog) error) error {
	root, err := os.OpenRoot(home)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	info, err := root.Lstat("sessions")
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return protocol.ErrInvalid
	}
	buckets, err := fs.ReadDir(root.FS(), "sessions")
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, bucket := range buckets {
		if bucket.IsDir() && bucket.Name() == ".segments" {
			if err := visitDSHSegments(ctx, root, id, seen, visit); err != nil {
				return err
			}
		}
	}
	if id != "" && seen[id] {
		return nil
	}
	segment := dshSegment(id)
	for _, bucket := range buckets {
		if !bucket.IsDir() || bucket.Name() == ".segments" {
			continue
		}
		dir := filepath.Join("sessions", bucket.Name())
		entries, err := fs.ReadDir(root.FS(), filepath.ToSlash(dir))
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !entry.IsDir() || id != "" && entry.Name() != segment {
				continue
			}
			log, err := dshFile(root, filepath.Join(dir, entry.Name()))
			if err != nil || !log.visible() || seen[log.ID] {
				continue
			}
			if err := visit(root, log); err != nil {
				return err
			}
			if id != "" {
				return nil
			}
		}
	}
	return nil
}

func (log dshLog) summary(ctx context.Context, root *os.Root) (string, string, int64, error) {
	var cache struct {
		Record struct {
			Identity struct {
				CreatedAt     int64
				Cwd           string
				FormatVersion int
			}
			Rows struct {
				Title      struct{ Val string }
				TitleInput struct {
					Val struct{ First struct{ Text string } }
				}
				TitleSnapshot struct {
					Val struct {
						Title     string
						UpdatedAt int64
					}
				}
				SessionListMetadata struct {
					Val struct {
						Blank        bool
						LastPromptAt int64
					}
				}
			}
		}
	}
	var title, preview string
	updated := log.updated
	path := filepath.Join("storages", "session_projcache", "sessions", dshSegment(log.ID)+".json")
	if data, err := root.ReadFile(path); err == nil && json.Unmarshal(data, &cache) == nil {
		identity := cache.Record.Identity
		if identity.CreatedAt == log.CreatedAt && identity.Cwd == log.Cwd && identity.FormatVersion == log.Version {
			rows := cache.Record.Rows
			meta := rows.SessionListMetadata.Val
			snapshot := rows.TitleSnapshot.Val
			title = rows.Title.Val
			if title == "" {
				title = snapshot.Title
			}
			preview = rows.TitleInput.Val.First.Text
			updated = max(updated, meta.LastPromptAt, snapshot.UpdatedAt)
			if (title != "" || preview != "") && !meta.Blank {
				return title, preview, updated, nil
			}
		}
	}
	first := true
	err := log.events(ctx, root, func(event dshEvent) error {
		updated = max(updated, event.Time)
		if event.Type == "session/title" {
			title = stdio.Text(event.Data["title"])
		}
		if first && event.Type == "user/message" && event.user() {
			first = false
			for _, v := range stdio.List(event.Data["content"]) {
				block := stdio.Map(v)
				if block["type"] == "text" && strings.TrimSpace(stdio.Text(block["text"])) != "" {
					preview = stdio.Text(block["text"])
					break
				}
				if block["type"] == "image" {
					preview = "图片"
				}
			}
		}
		return nil
	})
	return title, preview, updated, err
}

func (driver *Driver) dshSessions(ctx context.Context, home string) ([]protocol.DiscoveredSession, error) {
	var items []protocol.DiscoveredSession
	err := visitDSH(ctx, home, "", func(root *os.Root, log dshLog) error {
		title, preview, updated, err := log.summary(ctx, root)
		// Retain an existing snapshot on a failed read.
		if err != nil {
			title, preview = "", ""
		}
		if err != nil || title != "" || preview != "" {
			items = append(items, driver.discovered(log.ID, log.Cwd, title, preview, log.CreatedAt, updated))
		}
		return ctx.Err()
	})
	return items, err
}

func (driver *Driver) replayDSH(ctx context.Context, home string, replay *archiveReplay) error {
	found := false
	err := visitDSH(ctx, home, replay.source.NativeID, func(root *os.Root, log dshLog) error {
		if log.ID != replay.source.NativeID || !branchDirectory(log.Cwd, replay.source.Cwd) {
			return protocol.ErrConflict
		}
		found = true
		var events []any
		err := log.events(ctx, root, func(event dshEvent) error {
			if projected := event.project(root); projected != nil {
				events = append(events, projected)
			}
			return nil
		})
		if err == nil {
			replay.dshEvents(events)
		}
		return err
	})
	if err == nil && !found {
		return protocol.ErrConflict
	}
	return err
}
