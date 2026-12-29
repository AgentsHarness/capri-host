package archivedb

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/ncruces/go-sqlite3/vfs"
)

// Observe the filename after SQLite parses the URI, even on non-Windows CI.
type pathProbe struct {
	vfs.VFS
	name string
}

func (p *pathProbe) FullPathname(name string) (string, error) {
	p.name = name
	return "", os.ErrNotExist
}

func TestSQLiteArchiveFilename(t *testing.T) {
	probe := &pathProbe{}
	vfs.Register("archive-probe", probe)
	defer vfs.Unregister("archive-probe")
	for _, name := range []string{
		"C:/Users/测试 用户/.codex/state_5.sqlite",
		"//server/share/folder #1/opencode.db",
		"/tmp/100%25+?mode=rw&vfs=invalid/file.db",
	} {
		probe.name = ""
		db, err := sql.Open("sqlite3", readOnlyURI(filepath.FromSlash(name))+"&vfs=archive-probe")
		if err != nil {
			t.Fatal(err)
		}
		err = db.Ping()
		db.Close()
		if probe.name != name {
			t.Errorf("VFS got %q, want %q (ping: %v)", probe.name, name, err)
		}
	}
}

func TestReadOnlyArchive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "归档 #1 100%.sqlite")
	writer, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := writer.Exec("PRAGMA journal_mode=WAL; CREATE TABLE records (id INTEGER); INSERT INTO records VALUES (42)"); err != nil {
		t.Fatal(err)
	}
	reader, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var id int
	if err := reader.QueryRow("SELECT id FROM records").Scan(&id); err != nil || id != 42 {
		t.Fatalf("read committed record: id=%d, err=%v", id, err)
	}
	if _, err := reader.Exec("DELETE FROM records"); err == nil {
		t.Fatal("archive accepted a write")
	}
}
