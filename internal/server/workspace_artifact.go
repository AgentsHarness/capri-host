package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-hub/wire"
)

// Bound each JSON response, not the file. Older clients expect a single
// response and must never receive a silently truncated download.
const maxArtifactChunk = 4 << 20

type artifactPart struct {
	MimeType string `json:"mimeType"`
	Data     []byte `json:"data"`
	Size     int64  `json:"size"`
	Offset   int64  `json:"offset"`
	Version  string `json:"version"`
}

func readWorkspaceArtifact(ctx context.Context, root *os.Root, body workspaceRequest) (any, error) {
	if body.SessionID == "" || !validGitFile(root, body.Path) || body.Offset < 0 || body.ChunkSize < 0 || body.ChunkSize > maxArtifactChunk {
		return nil, protocol.ErrInvalid
	}
	if body.Offset > 0 && (body.Version == "" || body.ChunkSize == 0) {
		return nil, protocol.ErrInvalid
	}
	name := filepath.FromSlash(body.Path)
	f, err := root.Open(name)
	if err != nil {
		return nil, protocol.ErrNotFound
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, protocol.ErrNotFound
	}
	size := info.Size()
	// Inspect the same prefix on every request, including resumed image reads.
	header := make([]byte, min(size, 32<<10))
	if _, err = f.ReadAt(header, 0); err != nil {
		return nil, protocol.ErrConflict
	}
	mime, err := artifactType(header, strings.ToLower(filepath.Ext(body.Path)), body.ImageOnly)
	if err != nil {
		return nil, err
	}
	hash := sha256.New()
	fmt.Fprintf(hash, "%d:%d:%s\x00", size, info.ModTime().UnixNano(), body.Path)
	hash.Write(header)
	version := fmt.Sprintf("%x", hash.Sum(nil))
	if body.Version != "" && body.Version != version {
		return nil, protocol.ErrConflict
	}
	if body.Offset > size {
		return nil, protocol.ErrInvalid
	}
	count := min(int64(body.ChunkSize), size-body.Offset)
	if body.ChunkSize == 0 {
		if size > int64(wire.DefaultLimits.MaxRelayBody-1024)/4*3 {
			return nil, protocol.ErrUnsupported
		}
		count = size
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data := make([]byte, count)
	if _, err = io.ReadFull(io.NewSectionReader(f, body.Offset, count), data); err != nil {
		return nil, protocol.ErrConflict
	}
	after, err := root.Lstat(name)
	if err != nil || !os.SameFile(info, after) || after.Size() != size || !after.ModTime().Equal(info.ModTime()) {
		return nil, protocol.ErrConflict
	}
	return artifactPart{MimeType: mime, Data: data, Size: size, Offset: body.Offset, Version: version}, nil
}

func artifactType(header []byte, ext string, imageOnly bool) (string, error) {
	if imageOnly {
		switch ext {
		case ".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp", ".svg":
		default:
			return "", protocol.ErrUnsupported
		}
	}
	mime := http.DetectContentType(header)
	switch mime {
	case "image/jpeg", "image/png", "image/gif", "image/webp", "image/bmp":
		return mime, nil
	}
	if ext == ".svg" && svgDocument(header) {
		return "image/svg+xml", nil
	}
	if imageOnly {
		return "", protocol.ErrUnsupported
	}
	if mime == "application/pdf" {
		return mime, nil
	}
	// A prefix may end halfway through a UTF-8 character.
	if len(header) == 32<<10 {
		start := len(header) - 1
		for start > 0 && !utf8.RuneStart(header[start]) {
			start--
		}
		if !utf8.FullRune(header[start:]) {
			header = header[:start]
		}
	}
	if bytes.IndexByte(header, 0) >= 0 || !utf8.Valid(header) {
		return "application/octet-stream", nil
	}
	if ext == ".html" || ext == ".htm" {
		return "text/html", nil
	}
	return "text/plain", nil
}

func svgDocument(data []byte) bool {
	decoder := xml.NewDecoder(bytes.NewReader(data))
	for {
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		if el, ok := token.(xml.StartElement); ok {
			return el.Name.Local == "svg" && el.Name.Space == "http://www.w3.org/2000/svg"
		}
	}
}
