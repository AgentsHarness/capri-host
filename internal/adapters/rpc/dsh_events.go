package rpc

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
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
	if !ok || len(digest) != 64 || size <= 0 || size > 64<<20 || !strings.HasPrefix(mime, "image/") {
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
	var blocks []any
	for _, raw := range stdio.List(data["content"]) {
		block := stdio.Map(raw)
		switch block["type"] {
		case "text":
			if text := stdio.Text(block["text"]); text != "" {
				blocks = append(blocks, archiveText(text))
			}
		case "image":
			blocks = append(blocks, dshImage(root, stdio.Map(block["attachment"])))
		}
	}
	return blocks
}

func (event dshEvent) user() bool { return stdio.Map(event.Data["source"])["kind"] == "user" }

// Select committed conversation events only. Inference and system records
// can contain private runtime inputs and duplicate assistant deltas.
func (event dshEvent) project(root *os.Root) object {
	d := event.Data
	e := object{"type": event.Type, "time": float64(event.Time)}
	switch event.Type {
	case "turn/start":
		e["turn"] = d["turn"]
	case "turn/end":
		e["reason"] = stdio.Map(d["reason"])["kind"]
	case "user/message":
		if !event.user() {
			return nil
		}
		e["id"], e["content"] = d["id"], dshContent(root, d)
	case "assistant/message":
		msg := stdio.Map(d["message"])
		model := stdio.Map(msg["source"])["model"]
		if m, ok := model.(object); ok {
			model = m["id"]
		}
		e["model"], e["usage"], e["content"] = stdio.Text(model), d["usage"], dshContent(root, msg)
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
	case "command/done":
		e["id"], e["text"], e["reason"] = d["commandId"], d["text"], d["kind"]
	default:
		return nil
	}
	return e
}
