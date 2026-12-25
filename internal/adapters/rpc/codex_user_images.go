package rpc

import (
	"encoding/base64"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
)

const codexLocalImageMaxBytes = 8 << 20

// Capri's projected items use `url`; newer rollout items use `image_url`,
// which can also be wrapped in an object.
func codexImageURL(block object) string {
	if url := stdio.Text(block["url"]); url != "" {
		return url
	}
	switch value := block["image_url"].(type) {
	case string:
		return value
	default:
		return stdio.Text(stdio.Map(value)["url"])
	}
}

func codexDataImageBlock(rawURL string) object {
	typ, data, ok := strings.Cut(rawURL, ";base64,")
	switch typ {
	case "data:image/png", "data:image/jpeg", "data:image/gif", "data:image/webp":
		if ok && data != "" {
			return object{"type": "image", "mimeType": strings.TrimPrefix(typ, "data:"), "data": data}
		}
	}
	return nil
}

// Codex stores locally referenced images as paths outside the session log.
// Read the file while it still exists and cap it to keep replay snapshots
// bounded.
func codexLocalImageBlock(path string) object {
	if path == "" || strings.ContainsRune(path, 0) {
		return nil
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > codexLocalImageMaxBytes {
		return nil
	}
	file, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer file.Close()
	current, err := file.Stat()
	if err != nil || !os.SameFile(info, current) {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(file, codexLocalImageMaxBytes+1))
	if err != nil || len(data) == 0 || len(data) > codexLocalImageMaxBytes {
		return nil
	}
	mime := http.DetectContentType(data)
	switch mime {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
		return object{"type": "image", "mimeType": mime, "data": base64.StdEncoding.EncodeToString(data)}
	}
	return nil
}
