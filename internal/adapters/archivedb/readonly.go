// Package archivedb opens native runtime archives without modifying them.
package archivedb

import (
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/embed"
)

// resolveReparsePath follows Windows junctions/symlinks in path components.
// The embedded SQLite VFS cannot open a database reached through a junction
// such as %USERPROFILE%\.codex or %USERPROFILE%\.gemini, while plain Go file
// APIs can. Resolve those components before handing the path to SQLite.
func resolveReparsePath(path string) string {
	clean := filepath.Clean(path)
	if !filepath.IsAbs(clean) {
		return clean
	}
	vol := filepath.VolumeName(clean)
	rest := strings.TrimPrefix(clean, vol)
	sep := string(filepath.Separator)
	cur := vol + sep
	for _, part := range strings.Split(rest, sep) {
		if part == "" {
			continue
		}
		next := filepath.Join(cur, part)
		target, err := os.Readlink(next)
		if err != nil {
			cur = next
			continue
		}
		target = strings.TrimPrefix(target, `\\?\`)
		target = strings.TrimPrefix(target, `\??\`)
		if !filepath.IsAbs(target) {
			target = filepath.Join(filepath.Dir(next), target)
		}
		cur = filepath.Clean(target)
	}
	return cur
}

// Open reads committed WAL transactions too. Immutable mode would miss
// recent writes by the desktop app or a running CLI.
func Open(path string) (*sql.DB, error) {
	if path == "" {
		return nil, os.ErrNotExist
	}
	path = resolveReparsePath(path)
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, protocol.ErrInvalid
	}
	return sql.Open("sqlite3", readOnlyURI(path))
}

func readOnlyURI(path string) string {
	// SQLite decodes the filename before passing it to Go's VFS. Escape it
	// as a whole so a drive stays C:/ (not /C:/) and UNC has no URI host.
	name := url.PathEscape(filepath.ToSlash(path))
	return "file:" + name + "?mode=ro&_pragma=query_only(1)&_pragma=trusted_schema(0)&_pragma=busy_timeout(1500)"
}
