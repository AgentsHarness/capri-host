// Package archivedb opens native runtime archives without modifying them.
package archivedb

import (
	"database/sql"
	"net/url"
	"os"
	"path/filepath"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/embed"
)

// Open reads committed WAL transactions too. Immutable mode would miss
// recent writes by the desktop app or a running CLI.
func Open(path string) (*sql.DB, error) {
	if path == "" {
		return nil, os.ErrNotExist
	}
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
