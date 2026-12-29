package rpc

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type dshEvent struct {
	Type string
	Time int64
	Data object
}

func (log dshLog) events(ctx context.Context, root *os.Root, visit func(dshEvent) error) error {
	if log.db != nil {
		return log.segmentEvents(ctx, root, visit)
	}
	return log.readFile(root, func(src io.Reader) error { return log.scan(ctx, src, visit) })
}

func (log dshLog) scan(ctx context.Context, src io.Reader, visit func(dshEvent) error) error {
	started := false
	err := scanLog(ctx, src, func(line []byte) error {
		if !started {
			var header dshHeader
			if json.Unmarshal(line, &header) != nil || !header.visible() || header.ID != log.ID || header.Cwd != log.Cwd || header.CreatedAt != log.CreatedAt {
				return protocol.ErrConflict
			}
			started = true
			return nil
		}
		var event dshEvent
		if err := json.Unmarshal(line, &event); err != nil {
			return err
		}
		return visit(event)
	})
	if err == nil && !started {
		return protocol.ErrConflict
	}
	return err
}

func dshImage(root *os.Root, ref object) object {
	missing := archiveText("[图片已失效]")
	digest, ok := strings.CutPrefix(stdio.Text(ref["attachmentId"]), "sha256:")
	size := number(ref["bytes"])
	mime := stdio.Text(ref["mediaType"])
	if root == nil || !ok || len(digest) != 64 || size <= 0 || size > 64<<20 || !strings.HasPrefix(mime, "image/") {
		return missing
	}
	if _, err := hex.DecodeString(digest); err != nil {
		return missing
	}
	file, err := root.Open(filepath.Join("attachments", "v1", "objects", digest[:2], digest))
	if err != nil {
		return missing
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, size+1))
	hash := sha256.Sum256(data)
	if err != nil || int64(len(data)) != size || hex.EncodeToString(hash[:]) != digest {
		return missing
	}
	return object{"type": "image", "mimeType": mime, "data": base64.StdEncoding.EncodeToString(data)}
}

func dshContent(root *os.Root, data object) []any {
	return dshBlocks(root, data, nil)
}

// Only committed assistant messages may project reasoning. Stream records
// describe the boundaries, never the text to display.
func dshBlocks(root *os.Root, data object, assistant *dshEvent) []any {
	var blocks []any
	for index, raw := range stdio.List(data["content"]) {
		block := stdio.Map(raw)
		switch block["type"] {
		case "reasoning":
			if text := stdio.Text(block["text"]); assistant != nil && text != "" {
				id := stdio.Text(data["id"])
				if id == "" {
					id = fmt.Sprintf("%v:%v:%d", assistant.Data["turn"], assistant.Data["step"], assistant.Time)
				}
				span := dshThought(id, index, text, stdio.List(assistant.Data["stream"]))
				blocks = append(blocks, object{"type": "reasoning", "text": text, "span": span})
			}
		case "text":
			if text := stdio.Text(block["text"]); text != "" {
				blocks = append(blocks, archiveText(text))
			}
		case "image":
			blocks = append(blocks, dshImage(root, stdio.Map(block["attachment"])))
		case "file":
			name := stdio.Text(stdio.Map(block["attachment"])["name"])
			if name != "" {
				blocks = append(blocks, archiveText("[文件："+filepath.Base(name)+"]"))
			}
		}
	}
	return blocks
}

func dshSpan(id string, index int, start, end int64) protocol.ThoughtSpan {
	span := protocol.ThoughtSpan{ID: fmt.Sprintf("%s:reasoning:%d", id, index)}
	if start > 0 {
		span.StartMs = start
		if end > start {
			span.EndMs = end
		}
	}
	return span
}

func dshThought(id string, index int, text string, stream []any) protocol.ThoughtSpan {
	var start, end, nextStart int64
	for _, raw := range stream {
		record := stdio.Map(raw)
		chunk := stdio.Map(record["chunk"])
		if record["type"] != "chunk" || chunk == nil {
			continue
		}
		chunkIndex, ok := chunk["index"].(float64)
		if !ok || chunkIndex != float64(int(chunkIndex)) {
			continue
		}
		if chunkIndex != float64(index) {
			// Match startsBlock in harness_stream.mjs even when the
			// provider skips block-start or defers all block-end frames.
			switch chunk["type"] {
			case "block-start", "reasoning-delta", "text-delta", "tool-call-delta":
				if ts := number(record["time"]); start > 0 && end == 0 && nextStart == 0 && ts > start {
					nextStart = ts
				}
			}
			continue
		}
		switch chunk["type"] {
		case "block-start":
			if chunk["blockType"] != "reasoning" || start != 0 || end != 0 {
				return dshSpan(id, index, 0, 0)
			}
			start = number(record["time"])
		case "reasoning-delta":
			if start == 0 {
				start = number(record["time"])
			}
		case "block-end":
			block := stdio.Map(chunk["block"])
			if start <= 0 || end != 0 || block["type"] != "reasoning" || block["text"] != text {
				return dshSpan(id, index, 0, 0)
			}
			end = number(record["time"])
		}
	}
	if start <= 0 || end <= start {
		return dshSpan(id, index, 0, 0)
	}
	if nextStart > start && nextStart < end {
		end = nextStart
	}
	return dshSpan(id, index, start, end)
}

func (p *peer) dshDelivery(params object) {
	id := stdio.Text(params["id"])
	if id == "" {
		return
	}
	var root *os.Root
	for _, raw := range stdio.List(params["content"]) {
		if stdio.Map(raw)["type"] == "image" {
			if home, err := p.driver.archiveHome(); err == nil {
				root, _ = os.OpenRoot(home)
			}
			break
		}
	}
	if root != nil {
		defer root.Close()
	}
	prompt := protocol.Prompt{ID: id, MessageID: id, Behavior: capri.Steer}
	for _, block := range dshContent(root, params) {
		prompt.Blocks = append(prompt.Blocks, stdio.Map(block))
	}
	if len(prompt.Blocks) > 0 {
		p.sink.Emit(protocol.Event{Type: protocol.NativeInput, Submission: &prompt})
	}
}

func (event dshEvent) user() bool { return stdio.Map(event.Data["source"])["kind"] == "user" }

func (event dshEvent) shellCommand() string {
	name := event.Data["name"]
	if event.Type == "command/run" && event.user() && (name == "bash" || name == "pwsh") && strings.HasPrefix(stdio.Text(event.Data["commandId"]), "capri-shell-") {
		return stdio.Text(event.Data["args"])
	}
	return ""
}

// Keep native deliveries visible on cold replay as they are on the live
// connection. In particular, an automated session may have no typed input.
func (event dshEvent) visibleInput() bool {
	source := stdio.Map(event.Data["source"])
	switch source["kind"] {
	case "user":
		return true
	case "agent-message":
		return source["form"] == "relay"
	case "schedule":
		for _, block := range stdio.List(event.Data["content"]) {
			if text := stdio.Text(stdio.Map(block)["text"]); text != "" {
				return !strings.HasPrefix(text, "[SCHEDULE CHANGE]")
			}
		}
	}
	return false
}

// Select committed conversation events only. Inference and system records
// can contain private runtime inputs and duplicate assistant deltas.
func (event dshEvent) project(root *os.Root) object {
	d := event.Data
	e := object{"type": event.Type, "time": float64(event.Time)}
	switch event.Type {
	case "turn/start":
		e["turn"] = d["turn"]
	case "turn/end":
		reason := stdio.Map(d["reason"])
		e["reason"] = reason["kind"]
		if reason["kind"] == "error" {
			e["message"] = stdio.RedactText(stdio.Text(stdio.Map(reason["error"])["message"]))
		}
	case "user/message":
		if !event.visibleInput() {
			return nil
		}
		e["id"], e["content"] = d["id"], dshContent(root, d)
		if !event.user() {
			e["id"] = "dsh-delivery-" + stdio.Text(d["id"])
		}
	case "assistant/message":
		msg := stdio.Map(d["message"])
		model := stdio.Map(msg["source"])["model"]
		if m, ok := model.(object); ok {
			model = m["id"]
		}
		e["model"], e["usage"], e["content"] = stdio.Text(model), d["usage"], dshBlocks(root, msg, &event)
	case "tool/call":
		e["id"], e["name"], e["args"] = d["callId"], d["name"], d["arguments"]
	case "tool/result":
		msg := stdio.Map(d["message"])
		// The v4 migration unwraps the tool-result block of legacy user messages.
		if msg["role"] == "user" {
			blocks := stdio.List(msg["content"])
			if len(blocks) == 0 || stdio.Map(blocks[0])["type"] != "tool-result" {
				return nil
			}
			msg = stdio.Map(blocks[0])
		}
		e["id"], e["error"], e["content"] = msg["toolCallId"], msg["isError"], dshContent(root, msg)
	case "command/run":
		if !event.user() {
			return nil
		}
		switch d["name"] {
		case "permission", "model", "plan", "compact":
			return nil
		}
		e["id"], e["name"], e["args"] = d["commandId"], d["name"], d["args"]
		if command := event.shellCommand(); command != "" {
			e["shell"] = command
		}
	case "command/done":
		e["id"], e["text"], e["reason"] = d["commandId"], d["text"], d["kind"]
	default:
		return nil
	}
	return e
}
