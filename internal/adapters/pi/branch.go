package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Even opening a Pi session can migrate entries or append missing settings.
// Run branch operations on a private snapshot, never the live peer or file.
func (driver Driver) Branch(ctx context.Context, source protocol.HistorySource, action capri.BranchAction, entryID string) (protocol.BranchResult, error) {
	var out protocol.BranchResult
	command := object{}
	switch action {
	case capri.BranchActionList:
		command["type"] = "get_fork_messages"
	case capri.BranchActionTree:
		command["type"] = "get_tree"
	case capri.BranchActionClone:
		command["type"] = "clone"
	case capri.BranchActionFork:
		command["type"], command["entryId"] = "fork", entryID
	default:
		return out, protocol.ErrInvalid
	}
	if source.Limit == 0 && source.File != "" {
		info, err := os.Stat(source.File)
		if err == nil {
			source.Limit = info.Size()
		} else if !errors.Is(err, os.ErrNotExist) {
			return out, err
		}
	}
	if source.Limit == 0 {
		switch action {
		case capri.BranchActionList:
			out.Data.Messages = []capri.BranchMessage{}
		case capri.BranchActionTree:
			out.Data.Tree = []capri.BranchNode{}
			out.Data.LeafID = new("")
		default:
			return out, fmt.Errorf("%w，请先保存一轮对话", protocol.ErrConflict)
		}
		return out, nil
	}
	dir, err := os.MkdirTemp("", "capri-pi-branch-*")
	if err != nil {
		return out, err
	}
	defer os.RemoveAll(dir)
	snapshot := filepath.Join(dir, "source.jsonl")
	if err := copySnapshot(source, snapshot); err != nil {
		return out, err
	}
	path, err := readBranchPath(snapshot, source, "")
	if err != nil {
		return out, err
	}
	if path.legacy && action != capri.BranchActionClone {
		return out, fmt.Errorf("%w，旧版 Pi 历史缺少稳定的节点 ID，请先完整复制后再选择分叉点", protocol.ErrConflict)
	}
	leaf := path.leaf
	if action == capri.BranchActionFork {
		node := path.entries[entryID]
		if !node.user {
			return out, protocol.ErrInvalid
		}
		leaf = node.parent
	}
	args := []string{"--mode", "rpc", "--session", snapshot, "--session-dir", dir,
		"--offline", "--no-tools", "--no-extensions", "--no-context-files", "--no-mcp", "--no-approve"}
	client, err := stdio.Spawn(driver.Executable(), source.Cwd, driver.Env, args, func(*stdio.Client, object) {})
	if err != nil {
		return out, err
	}
	defer client.Close()
	state, err := client.Call(ctx, object{"type": "get_state"})
	if err != nil {
		return out, err
	}
	if state["sessionId"] != source.NativeID || state["sessionFile"] != snapshot {
		return out, protocol.ErrConflict
	}
	if path.legacy {
		path, err = readBranchPath(snapshot, source, "")
		if err != nil || path.legacy {
			return out, protocol.ErrConflict
		}
		leaf = path.leaf
	}
	result, err := client.Call(ctx, command)
	if err != nil {
		if action == capri.BranchActionFork && strings.Contains(err.Error(), "Invalid entry ID for forking") {
			return out, fmt.Errorf("%w，分支起点不是有效的用户消息", protocol.ErrInvalid)
		}
		return out, err
	}
	switch action {
	case capri.BranchActionList:
		out.Data.Messages = path.branchMessages(stdio.List(result["messages"]))
		return out, nil
	case capri.BranchActionTree:
		out.Data.Tree = path.branchTreeRows(stdio.List(result["tree"]))
		out.Data.LeafID = new(path.leaf)
		return out, nil
	}
	if result["cancelled"] != false {
		return out, fmt.Errorf("%w，Pi 已取消分支操作", protocol.ErrConflict)
	}
	if action == capri.BranchActionFork && stdio.Text(result["text"]) == "" {
		return out, protocol.ErrInvalid
	}
	state, err = client.Call(ctx, object{"type": "get_state"})
	if err != nil {
		return out, err
	}
	id, file := stdio.Text(state["sessionId"]), stdio.Text(state["sessionFile"])
	if id == "" || id == source.NativeID || file == snapshot || filepath.Dir(file) != dir || filepath.Ext(file) != ".jsonl" {
		return out, protocol.ErrConflict
	}
	nativeCwd, err := filepath.EvalSymlinks(source.Cwd)
	if err != nil {
		return out, err
	}
	child := protocol.DiscoveredSession{HistorySource: protocol.HistorySource{ID: sessionID(nativeCwd, id), NativeID: id,
		Cwd: nativeCwd, File: filepath.Join(filepath.Dir(source.File), filepath.Base(file))}, Title: stdio.Text(state["sessionName"])}
	// Publish only a fully verified file. A concurrent native discovery must
	// never index a partial JSONL or an incorrect parent chain.
	staging, err := os.MkdirTemp(filepath.Dir(source.File), ".capri-branch-*")
	if err != nil {
		return out, err
	}
	defer os.RemoveAll(staging)
	staged := child.HistorySource
	staged.File = filepath.Join(staging, "child.tmp")
	child.Limit, err = saveBranch(ctx, client, file, source.File, staged)
	if err != nil {
		return out, err
	}
	saved, err := readBranchPath(staged.File, staged, source.File)
	if err != nil || saved.legacy || !slices.Equal(path.history(leaf), saved.history(saved.leaf)) {
		return out, fmt.Errorf("%w，Pi 子会话的父链或历史与所选起点不符", protocol.ErrConflict)
	}
	if err := os.Link(staged.File, child.File); err != nil {
		return out, err
	}
	// Discovery hashes the native header; the host keeps its original workspace alias.
	child.Cwd = source.Cwd
	out.Session = &child
	if action == capri.BranchActionFork {
		out.Data.Text = new(stdio.Text(result["text"]))
	}
	return out, nil
}

func copySnapshot(source protocol.HistorySource, path string) error {
	info, err := os.Lstat(source.File)
	if err != nil || !info.Mode().IsRegular() || !filepath.IsAbs(source.File) {
		return protocol.ErrConflict
	}
	in, err := os.Open(source.File)
	if err != nil {
		return err
	}
	defer in.Close()
	reader := bufio.NewReaderSize(io.LimitReader(in, source.Limit), 512<<10)
	first, err := reader.ReadSlice('\n')
	var header object
	if err != nil || json.Unmarshal(first, &header) != nil || header["type"] != "session" || header["id"] != source.NativeID || !sameWorkspace(header["cwd"], source.Cwd) {
		return errors.New("Pi 会话头与索引不匹配")
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if _, err = file.Write(first); err == nil {
		_, err = io.CopyN(file, reader, source.Limit-int64(len(first)))
	}
	return errors.Join(err, file.Close())
}

// Restore the real parent link instead of retaining the temporary snapshot.
// Pi defers creating a file until the first conversation message, so a fork
// before the first prompt must retain the in-memory settings via get_entries.
func saveBranch(ctx context.Context, client *stdio.Client, path, parent string, child protocol.HistorySource) (size int64, err error) {
	var entries io.Reader
	var header object
	if info, err := os.Lstat(path); err == nil && !info.Mode().IsRegular() {
		return 0, protocol.ErrConflict
	}
	in, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		data, err := client.Call(ctx, object{"type": "get_entries"})
		if err != nil {
			return 0, err
		}
		raw, ok := data["entries"].([]any)
		if !ok {
			return 0, protocol.ErrConflict
		}
		header = object{"type": "session", "version": 3, "id": child.NativeID, "cwd": child.Cwd, "timestamp": time.Now().UTC().Format(time.RFC3339Nano)}
		var lines strings.Builder
		encoder := json.NewEncoder(&lines)
		for _, entry := range raw {
			if err := encoder.Encode(entry); err != nil {
				return 0, err
			}
		}
		entries = strings.NewReader(lines.String())
	} else if err != nil {
		return 0, err
	} else {
		defer in.Close()
		reader := bufio.NewReaderSize(in, 512<<10)
		line, err := reader.ReadSlice('\n')
		if err != nil || json.Unmarshal(line, &header) != nil || header["type"] != "session" || header["id"] != child.NativeID || !sameWorkspace(header["cwd"], child.Cwd) {
			return 0, protocol.ErrConflict
		}
		if client != nil && header["parentSession"] != filepath.Join(filepath.Dir(path), "source.jsonl") {
			return 0, protocol.ErrConflict
		}
		entries = reader
	}
	header["parentSession"], header["cwd"] = parent, child.Cwd
	out, err := os.OpenFile(child.File, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return 0, err
	}
	defer func() {
		err = errors.Join(err, out.Close())
		if err != nil {
			os.Remove(child.File)
		}
	}()
	if err := json.NewEncoder(out).Encode(header); err != nil {
		return 0, err
	}
	if _, err := io.Copy(out, entries); err != nil {
		return 0, err
	}
	return out.Seek(0, io.SeekCurrent)
}
