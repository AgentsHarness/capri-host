package acp

import (
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Replayed fork records can still name their parent's live log. Only open
// session-local log files. Otherwise use the surviving timeline text alone.
func openActivityFile(updates, path string) (*os.File, error) {
	dir := filepath.Dir(updates)
	rel, err := filepath.Rel(dir, path)
	if err != nil || !filepath.IsLocal(rel) || filepath.Clean(path) != path {
		return nil, protocol.ErrInvalid
	}
	if path != updates && (filepath.Ext(rel) != ".log" || filepath.Dir(rel) != "." && filepath.Dir(rel) != "terminal") {
		return nil, protocol.ErrInvalid
	}
	return openSessionFile(dir, path)
}

// A native session's history, checkpoints and logs must be independent files.
func openSessionFile(dir, path string) (*os.File, error) {
	// Check from sessions/<encoded cwd>/<sessionId> down. The configured
	// data root itself may be a platform alias (e.g. /var on macOS).
	rootDir := filepath.Dir(filepath.Dir(dir))
	local, err := filepath.Rel(rootDir, path)
	if err != nil || !filepath.IsLocal(local) {
		return nil, protocol.ErrInvalid
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	var checked os.FileInfo
	name := ""
	for _, part := range strings.Split(local, string(filepath.Separator)) {
		name = filepath.Join(name, part)
		info, err := root.Lstat(name)
		if err != nil {
			return nil, err
		}
		checked = info
		if name == local && !info.Mode().IsRegular() || name != local && !info.IsDir() {
			return nil, protocol.ErrInvalid
		}
	}
	file, err := root.Open(local)
	if err != nil {
		return nil, err
	}
	if actual, err := file.Stat(); err != nil || !os.SameFile(checked, actual) {
		file.Close()
		return nil, protocol.ErrConflict
	}
	if _, links, err := rewindIdentity(file); err != nil || links != 1 {
		file.Close()
		return nil, protocol.ErrConflict
	}
	return file, nil
}

func readSessionFile(dir, name string) ([]byte, error) {
	file, err := openSessionFile(dir, filepath.Join(dir, name))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(file)
}

func validActivityLog(updates, path string) bool {
	if path == "" || updates == path {
		return false
	}
	file, err := openActivityFile(updates, path)
	if err != nil {
		return false
	}
	file.Close()
	return true
}
