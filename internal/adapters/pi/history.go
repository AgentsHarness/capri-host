package pi

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func sameWorkspace(raw any, cwd string) bool {
	path, _ := raw.(string)
	return protocol.SameWorkspace(path, cwd)
}

func sessionID(cwd, nativeID string) string {
	// --session-id already gave host-created sessions their public ID.
	if suffix, ok := strings.CutPrefix(nativeID, "pi_"); ok && len(suffix) == 32 {
		if _, err := hex.DecodeString(suffix); err == nil {
			return nativeID
		}
	}
	key := sha256.Sum256([]byte(cwd + "\x00" + nativeID))
	return "pi_" + hex.EncodeToString(key[:16])
}

func (driver Driver) Discover() []protocol.DiscoveredSession {
	var records []protocol.DiscoveredSession
	if !filepath.IsAbs(driver.SessionsDir) {
		return nil
	}
	_ = filepath.WalkDir(driver.SessionsDir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() || filepath.Ext(path) != ".jsonl" {
			return nil
		}
		if row, err := driver.Describe(protocol.HistorySource{File: path}); err == nil {
			records = append(records, row)
		}
		return nil
	})
	return records
}

func (Driver) Describe(source protocol.HistorySource) (protocol.DiscoveredSession, error) {
	var row protocol.DiscoveredSession
	file, err := os.Open(source.File)
	if err != nil {
		return row, err
	}
	defer file.Close()
	row, scanner, err := readHeader(file, source)
	if err != nil {
		return row, err
	}
	var name string
	for scanner.Scan() {
		// A rename may be the last entry of a large session. Skip decoding
		// assistant and tool payloads when only the title is needed.
		line := scanner.Bytes()
		if !bytes.Contains(line, []byte(`"session_info"`)) && (row.Title != "" || !bytes.Contains(line, []byte(`"user"`))) {
			continue
		}
		var entry object
		if json.Unmarshal(line, &entry) != nil {
			continue
		}
		if entry["type"] == "session_info" {
			name = strings.TrimSpace(stdio.Text(entry["name"]))
		}
		message := stdio.Map(entry["message"])
		if row.Title != "" || message["role"] != "user" {
			continue
		}
		body := stdio.Text(message["content"])
		for _, part := range stdio.List(message["content"]) {
			body += stdio.Text(stdio.Map(part)["text"])
		}
		title := []rune(strings.TrimSpace(body))
		row.Title = string(title[:min(70, len(title))])
		if row.Title == "" {
			row.Title = "图片"
		}
	}
	if name != "" {
		row.Title = name
	}
	return row, scanner.Err()
}

func readHeader(file *os.File, source protocol.HistorySource) (protocol.DiscoveredSession, *bufio.Scanner, error) {
	var row protocol.DiscoveredSession
	info, err := file.Stat()
	if err != nil {
		return row, nil, err
	}
	scanner := bufio.NewScanner(io.LimitReader(file, info.Size()))
	scanner.Buffer(make([]byte, 4096), 64<<20)
	var header object
	if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &header) != nil || header["type"] != "session" {
		return row, nil, protocol.ErrInvalid
	}
	cwd, id := stdio.Text(header["cwd"]), stdio.Text(header["id"])
	if !filepath.IsAbs(cwd) || id == "" || source.NativeID != "" && (id != source.NativeID || !sameWorkspace(cwd, source.Cwd)) {
		return row, nil, protocol.ErrConflict
	}
	created, _ := time.Parse(time.RFC3339Nano, stdio.Text(header["timestamp"]))
	row.HistorySource = protocol.HistorySource{ID: sessionID(cwd, id), NativeID: id, File: source.File, Cwd: cwd, Limit: info.Size()}
	row.Created, row.Updated = created.UnixMilli(), info.ModTime().UnixMilli()
	return row, scanner, nil
}

func readNative(ctx context.Context, record protocol.HistorySource, visit func(object, bool)) error {
	file, err := os.Open(record.File)
	if err != nil {
		return err
	}
	defer file.Close()
	var source io.Reader = file
	if record.Limit > 0 {
		source = io.LimitReader(file, record.Limit)
	}
	scanner := bufio.NewScanner(source)
	scanner.Buffer(make([]byte, 65536), 64<<20)
	var header object
	if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &header) != nil || header["type"] != "session" || header["id"] != record.NativeID || !sameWorkspace(header["cwd"], record.Cwd) {
		return errors.New("Pi 会话头与索引不匹配")
	}
	legacy := header["version"] == nil || header["version"] == float64(1)
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		var entry object
		if json.Unmarshal(scanner.Bytes(), &entry) != nil {
			continue
		}
		visit(entry, legacy)
	}
	return scanner.Err()
}

func (driver Driver) History(ctx context.Context, record protocol.HistorySource) ([]object, error) {
	entries := map[string]object{}
	leaf := ""
	var branch []object
	err := readNative(ctx, record, func(entry object, legacy bool) {
		if id := stdio.Text(entry["id"]); id != "" {
			entries[id] = entry
			leaf = id
		} else if legacy {
			// v1 is linear. Display the original messages without inventing
			// node IDs or asking Pi to migrate the source on disk.
			branch = append(branch, entry)
		}
	})
	if err != nil {
		return nil, err
	}
	if leaf == "" {
		slices.Reverse(branch)
	} else {
		branch = nil
	}
	for leaf != "" {
		entry := entries[leaf]
		if entry == nil {
			return nil, errors.New("Pi 会话的分支记录不完整")
		}
		delete(entries, leaf)
		branch = append(branch, entry)
		leaf = stdio.Text(entry["parentId"])
	}
	var rows []object
	tools := toolCalls{cwd: record.Cwd}
	promptID := ""
	branchID := ""
	var started float64
	for index := len(branch) - 1; index >= 0; index-- {
		entry := branch[index]
		message := stdio.Map(entry["message"])
		if message == nil && entry["type"] != "compaction" {
			continue
		}
		stamp, _ := message["timestamp"].(float64)
		if stamp == 0 {
			if at, err := time.Parse(time.RFC3339Nano, stdio.Text(entry["timestamp"])); err == nil {
				stamp = float64(at.UnixMilli())
			}
		}
		role := stdio.Text(message["role"])
		if role == "user" || role == "bashExecution" {
			promptID = stdio.Text(entry["id"])
			started = stamp
			branchID = ""
			if role == "user" {
				branchID = promptID
			}
		}
		add := func(update object) object {
			meta := object{"agentTimestampMs": stamp, "promptId": promptID, "turnStartMs": started, "streamStartMs": started}
			row := object{"timestamp": stamp, "method": "session/update", "params": object{"sessionId": record.ID, "update": update, "_meta": meta}}
			if branchID != "" {
				row["branchEntryId"] = branchID
			}
			rows = append(rows, row)
			return meta
		}
		if entry["type"] == "compaction" {
			add(object{"sessionUpdate": string(protocol.CompactCompleted), "tokens_before": entry["tokensBefore"]})
			continue
		}
		if role == "bashExecution" {
			command := stdio.Text(message["command"])
			add(object{"sessionUpdate": "user_message_chunk", "content": object{"type": "text", "text": command, "_meta": object{"bash_command": command}}})
			add(bashTool(promptID, command, nil).Update(protocol.ToolCall))
			add(bashTool(promptID, command, message).Update(protocol.ToolUpdate))
			add(object{"sessionUpdate": "turn_completed", "prompt_id": promptID, "stop_reason": bashStop(message)})
			continue
		}
		if role == "toolResult" {
			event := tools.event(object{"type": "tool_execution_end", "toolName": message["toolName"], "toolCallId": message["toolCallId"], "result": message, "isError": message["isError"], "durationMs": message["durationMs"]}, time.Time{})
			if event.Tool != nil {
				add(event.Tool.Update(event.Type))
			}
			continue
		}
		if role != "user" && role != "assistant" {
			continue
		}
		parts := stdio.List(message["content"])
		if text, ok := message["content"].(string); ok {
			parts = []any{object{"type": "text", "text": text}}
		}
		spans := stdio.Map(message["capriThoughtSpans"])
		for i, value := range parts {
			part := stdio.Map(value)
			switch part["type"] {
			case "text", "image":
				kind := "agent_message_chunk"
				if role == "user" {
					kind = "user_message_chunk"
				}
				add(object{"sessionUpdate": kind, "content": object{"type": part["type"], "text": part["text"], "mimeType": part["mimeType"], "data": part["data"]}})
			case "thinking":
				if role != "assistant" || part["redacted"] == true || stdio.Text(part["thinking"]) == "" {
					continue
				}
				key := strconv.Itoa(i)
				span := thoughtSpan(stdio.Map(spans[key]))
				if span.ID == "" {
					id := stdio.Text(entry["id"])
					if id == "" {
						id = strconv.Itoa(len(branch) - index)
					}
					span.ID = id + ":thinking:" + key
				}
				meta := add(object{"sessionUpdate": "agent_thought_chunk", "content": object{"type": "text", "text": part["thinking"]}})
				span.Attach(meta)
			case "toolCall":
				event := tools.event(object{"type": "tool_execution_start", "toolName": part["name"], "toolCallId": part["id"], "args": part["arguments"]}, time.Time{})
				if event.Tool != nil {
					add(event.Tool.Update(event.Type))
				}
			}
		}
		if role == "assistant" && stdio.Map(message["usage"]) != nil {
			add(object{"sessionUpdate": "usage_update", "used": contextTokens(message), "usage": usageOf(message), "modelId": messageModel(message)})
		}
		if role == "assistant" && message["stopReason"] != "toolUse" {
			reason := "end_turn"
			if message["stopReason"] == "aborted" {
				reason = "cancelled"
			} else if message["stopReason"] == "error" {
				reason = "error"
			}
			add(object{"sessionUpdate": "turn_completed", "prompt_id": promptID, "stop_reason": reason, "agent_result": message["errorMessage"]})
		}
	}
	return rows, nil
}
