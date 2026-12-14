package server

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// The search dialog uses case-insensitive literal matches, one hit per
// line. Share the picker's file enumeration and ignore policy.
func searchContent(ctx context.Context, root *os.Root, body workspaceRequest) (any, error) {
	query := strings.TrimSpace(body.Query)
	if query == "" || len(query) > 512 {
		return nil, protocol.ErrInvalid
	}
	pattern := regexp.MustCompile("(?i)" + regexp.QuoteMeta(query))
	limit := body.Limit
	if limit <= 0 || limit > 200 {
		limit = 200
	}
	files := []map[string]any{}
	total, budget, remaining := 0, workspaceSearchBudget, 64<<20
	skipped := false
	visit := func(name string) {
		if !validGitFile(root, name) {
			return
		}
		path := filepath.FromSlash(name)
		info, err := root.Lstat(path)
		if err != nil || !info.Mode().IsRegular() {
			return
		}
		if info.Size() > 2<<20 {
			skipped = true
			return
		}
		f, err := root.Open(path)
		if err != nil {
			return
		}
		defer f.Close()
		data, err := io.ReadAll(io.LimitReader(f, 2<<20+1))
		remaining -= len(data)
		if remaining <= 0 {
			budget = 0
		}
		if err != nil || len(data) > 2<<20 || bytes.IndexByte(data, 0) >= 0 || !utf8.Valid(data) {
			return
		}
		hits := []map[string]any{}
		lineNo := 0
		for line := range bytes.SplitSeq(data, []byte("\n")) {
			lineNo++
			if ctx.Err() != nil {
				break
			}
			if len(line) > 4096 {
				skipped = true
				continue
			}
			loc := pattern.FindIndex(line)
			if loc == nil {
				continue
			}
			hits = append(hits, map[string]any{"line": lineNo, "content": strings.TrimSuffix(string(line), "\r"), "matchStart": len(utf16.Encode([]rune(string(line[:loc[0]])))), "matchEnd": len(utf16.Encode([]rune(string(line[:loc[1]]))))})
			total++
			if total >= limit {
				budget = 0
				break
			}
		}
		if len(hits) > 0 {
			files = append(files, map[string]any{"path": name, "name": filepath.Base(path), "matches": hits})
		}
	}
	cut := visitWorkspace(ctx, root, visit, &budget)
	return map[string]any{"files": files, "totalFiles": len(files), "totalMatches": total, "truncated": cut || skipped}, nil
}
