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
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type dshHeader struct {
	Type, ID, Cwd, Origin, AgentPreset string
	CreatedAt                          int64
	Version                            int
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
	path := dshCachePath(log.ID)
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
		if preview == "" {
			if command := event.shellCommand(); command != "" {
				preview = "!" + command
			}
		}
		if first && event.Type == "user/message" && event.visibleInput() {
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

// Both DSH storage backends hold the session's exclusive write lease for
// the lifetime of the attached agent, including its maintenance operations.
func (p *peer) HoldsArchiveWriter() bool {
	return p.driver.Kind == "dsh"
}

func (driver *Driver) ArchiveChanges() <-chan string {
	if driver.Kind == "agy" {
		return driver.agyArchiveChanges()
	}
	if driver.Kind != "dsh" {
		return nil
	}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if driver.scheduler.committed == nil {
		driver.scheduler.committed = make(chan string, 64)
	}
	return driver.scheduler.committed
}

func (driver *Driver) ArchiveSession(ctx context.Context, id string) (protocol.DiscoveredSession, error) {
	if driver.Kind == "agy" {
		return driver.agyArchiveSession(ctx, id)
	}
	var empty protocol.DiscoveredSession
	if driver.Kind != "dsh" || id == "" {
		return empty, protocol.ErrUnsupported
	}
	home, err := driver.archiveHome()
	if err != nil {
		return empty, err
	}
	rows, err := driver.dshCatalogSessions(ctx, home, id, false)
	if err != nil {
		return empty, err
	}
	if len(rows) != 1 || rows[0].NativeID != id {
		return empty, protocol.ErrNotFound
	}
	return rows[0], nil
}

func dshCachePath(id string) string {
	return filepath.Join("storages", "session_projcache", "sessions", dshSegment(id)+".json")
}

func (driver *Driver) dshCatalogSessions(ctx context.Context, home, id string, archived bool) ([]protocol.DiscoveredSession, error) {
	var workspace struct {
		Global struct{ ArchivedSessionIDs []string }
	}
	data, err := os.ReadFile(filepath.Join(home, "storages", "workspace.json"))
	if err == nil {
		if err := json.Unmarshal(data, &workspace); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	hidden := map[string]bool{}
	for _, id := range workspace.Global.ArchivedSessionIDs {
		hidden[id] = true
	}
	var items []protocol.DiscoveredSession
	err = visitDSH(ctx, home, id, func(root *os.Root, log dshLog) error {
		if hidden[log.ID] != archived {
			return nil
		}
		title, preview, updated, err := log.summary(ctx, root)
		// Retain an existing snapshot on a failed read.
		if err != nil {
			title, preview = "", ""
		}
		if archived || err != nil || title != "" || preview != "" {
			items = append(items, driver.discovered(log.ID, log.Cwd, title, preview, log.CreatedAt, updated))
		}
		return ctx.Err()
	})
	return items, err
}

func (driver *Driver) RestoreControls(ctx context.Context, source protocol.HistorySource) (capri.ModelCatalog, capri.ModePatch) {
	return driver.restoreControls(ctx, source, nil)
}

func (driver *Driver) RestoreModes(ctx context.Context, source protocol.HistorySource, state *capri.RuntimeModes) {
	_, mode := driver.restoreControls(ctx, source, state)
	if mode.Permission != "" {
		state.Permission = mode.Permission
	}
	for _, preset := range state.AgentPresets {
		if preset.ID == state.AgentPreset {
			state.Plan = nil
			if preset.SupportsPlan {
				state.Plan = new(false)
			}
		}
	}
	if mode.Plan != nil && state.Plan != nil {
		state.Plan = mode.Plan
	}
}

func (driver *Driver) restoreControls(ctx context.Context, source protocol.HistorySource, state *capri.RuntimeModes) (capri.ModelCatalog, capri.ModePatch) {
	var models capri.ModelCatalog
	var mode capri.ModePatch
	if driver.Kind != "dsh" || source.NativeID == "" {
		return models, mode
	}
	if connection, err := driver.harnessPeer(source); err == nil {
		if state, err := connection.Modes(ctx, capri.ModePatch{}); err == nil {
			mode.Permission, mode.Plan, mode.AgentPreset = state.Permission, state.Plan, state.AgentPreset
		}
		return connection.acpModels(), mode
	}
	home, err := driver.archiveHome()
	if err != nil {
		return models, mode
	}
	var pending, last capri.ModelCatalog
	err = visitDSH(ctx, home, source.NativeID, func(root *os.Root, log dshLog) error {
		if log.ID != source.NativeID || !protocol.SameWorkspace(log.Cwd, source.Cwd) {
			return protocol.ErrConflict
		}
		preset := log.AgentPreset
		if preset == "" {
			if preview, err := driver.dshModes(home, permissionOptions()); err == nil && preview.AgentPreset != "" {
				preset = preview.AgentPreset
			} else {
				preset = "standard"
			}
		}
		mode.AgentPreset = preset
		if state != nil && log.AgentPreset != "" {
			state.AgentPreset = log.AgentPreset
		}
		return log.events(ctx, root, func(event dshEvent) error {
			switch event.Type {
			case "permission/preset":
				mode.Permission = stdio.Text(event.Data["preset"])
			case "plan/mode":
				if active, ok := event.Data["active"].(bool); ok {
					mode.Plan = &active
				}
			case "model/selection":
				pending = dshSelection(event.Data)
			case "request/header":
				header := stdio.Map(event.Data["header"])
				last = dshSelection(stdio.Map(header["config"]))
				if stdio.Map(header["adapterDefaults"])["reasoningEffort"] == true {
					last.ReasoningEffort = ""
				}
				if pending.CurrentModelID == last.CurrentModelID && pending.ReasoningEffort == last.ReasoningEffort {
					pending = capri.ModelCatalog{}
				}
			}
			return nil
		})
	})
	if err != nil {
		return models, capri.ModePatch{}
	}
	if pending.CurrentModelID != "" {
		return pending, mode
	}
	return last, mode
}

func dshSelection(data object) capri.ModelCatalog {
	provider, model := stdio.Text(data["provider"]), stdio.Text(data["model"])
	if provider == "" || model == "" {
		return capri.ModelCatalog{}
	}
	var value strings.Builder
	encoder := json.NewEncoder(&value)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode([]string{provider, model}); err != nil {
		return capri.ModelCatalog{}
	}
	return capri.ModelCatalog{CurrentModelID: strings.TrimSpace(value.String()), ReasoningEffort: stdio.Text(data["reasoningEffort"])}
}

func (driver *Driver) replayDSH(ctx context.Context, home string, replay *archiveReplay) error {
	found := false
	err := visitDSH(ctx, home, replay.source.NativeID, func(root *os.Root, log dshLog) error {
		if log.ID != replay.source.NativeID || !protocol.SameWorkspace(log.Cwd, replay.source.Cwd) {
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
