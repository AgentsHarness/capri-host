package protocol

import (
	"context"
	"os"
	pathpkg "path"
	"path/filepath"
	"runtime"
	"strings"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// SessionArchive reads the runtime's own conversations without opening a
// writable session. A successful list is a complete snapshot of visible roots.
type SessionArchive interface {
	ArchiveID(nativeID string) string
	CloseArchive()
	ArchiveSessions(context.Context) ([]DiscoveredSession, error)
	Replay(context.Context, HistorySource) ([]map[string]any, error)
}

// Some older Host transcripts omitted native items. Supplement the decoded
// local view without replacing its messages, prompt IDs or on-disk record.
type HistorySupplement interface {
	SupplementHistory(context.Context, HistorySource, []map[string]any) []map[string]any
}

// An agent may commit a turn without an attached Host peer. Its notification
// identifies a single row to reread from the native, visible catalog.
type ActiveArchive interface {
	SessionArchive
	ArchiveChanges() <-chan string
	ArchiveSession(context.Context, string) (DiscoveredSession, error)
}

type HistoryMatch struct {
	DiscoveredSession
	Snippet string
}

// SessionLibrary operates on native identities resolved by the Host. The
// archive list is distinct from the regular visible conversation catalog.
type SessionLibrary interface {
	SessionArchive
	SearchHistory(context.Context, string, int, func([]HistoryMatch)) ([]HistoryMatch, error)
	ArchivedSessions(context.Context) ([]DiscoveredSession, error)
	ChangeArchive(context.Context, HistorySource, string) error
}

// StoreArchive lets a SessionStore-backed runtime expose archived conversations
// and archive/restore/delete operations without joining Manager's file index.
type StoreArchive interface {
	ArchivedSessions(context.Context) ([]DiscoveredSession, error)
	ChangeArchive(context.Context, HistorySource, string) (DiscoveredSession, error)
}

// StoreSearch lets a SessionStore-backed runtime serve /api/session/search
// through its native index without joining Manager's archive file index.
type StoreSearch interface {
	SearchHistory(ctx context.Context, query string, limit int) (hits []capri.NativeSessionHit, bootstrapping bool, err error)
}

// Direct deletion is independent of archive support and legacy index hiding.
type NativeDeleter interface {
	DeleteNative(context.Context, HistorySource) error
}

func isASCIILetter(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

// HasWindowsVerbatimPrefix reports whether p starts with a Windows verbatim or
// device namespace prefix (\\?\, //?/, \\.\, //./).
func HasWindowsVerbatimPrefix(p string) bool {
	return strings.HasPrefix(p, `\\?\`) || strings.HasPrefix(p, `//?/`) ||
		strings.HasPrefix(p, `\\.\`) || strings.HasPrefix(p, `//./`)
}

// StripWindowsVerbatim removes \\?\UNC\ -> \\ and \\?\X:\ -> X:\ prefixes
// without resolving relative segments, so callers can still reject "..".
func StripWindowsVerbatim(p string) string {
	if !HasWindowsVerbatimPrefix(p) {
		return p
	}
	rest := p[4:]
	if len(rest) >= 4 && strings.EqualFold(rest[:3], "UNC") && (rest[3] == '\\' || rest[3] == '/') {
		if p[0] == '/' {
			return "//" + rest[4:]
		}
		return `\\` + rest[4:]
	}
	return rest
}

// NormalizeWindowsPath canonicalizes a Windows path string (pure string logic,
// safe to unit test on any OS): strips \\?\ / \\?\UNC\ verbatim prefixes,
// cleans separators, uppercases the drive letter, and preserves drive roots.
func NormalizeWindowsPath(p string) string {
	if p == "" {
		return ""
	}
	p = StripWindowsVerbatim(p)
	p = strings.ReplaceAll(p, `\`, "/")
	if strings.HasPrefix(p, "//") {
		p = "//" + pathpkg.Clean(strings.TrimPrefix(p, "//"))
	} else {
		p = pathpkg.Clean(p)
	}
	if len(p) == 2 && isASCIILetter(p[0]) && p[1] == ':' {
		p += "/"
	}
	if len(p) >= 2 && isASCIILetter(p[0]) && p[1] == ':' {
		p = strings.ToUpper(p[:1]) + p[1:]
	}
	return strings.ReplaceAll(p, "/", `\`)
}

// looksWindowsPath reports whether p is a Windows drive or UNC path.
func looksWindowsPath(p string) bool {
	if HasWindowsVerbatimPrefix(p) || strings.HasPrefix(p, `\\`) {
		return true
	}
	return len(p) >= 2 && isASCIILetter(p[0]) && p[1] == ':' && (len(p) == 2 || p[2] == '\\' || p[2] == '/')
}

// NormalizePath cleans a workspace or file path for the current OS. On Windows
// (or for Windows verbatim paths), it also strips \\?\ prefixes and uppercases
// the drive letter so native adapters and Host agree on one spelling.
func NormalizePath(p string) string {
	if p == "" {
		return ""
	}
	if runtime.GOOS == "windows" || HasWindowsVerbatimPrefix(p) {
		return NormalizeWindowsPath(p)
	}
	return filepath.Clean(p)
}

// WorkspaceKey returns a grouping key for a workspace directory. On Windows
// paths it folds ASCII/Unicode case after normalization so D:\program\aipaste,
// D:\Program\aipaste, d:\program\aipaste, and \\?\D:\Program\aipaste group together.
func WorkspaceKey(cwd string) string {
	norm := NormalizePath(cwd)
	if runtime.GOOS == "windows" || looksWindowsPath(norm) {
		return strings.ToLower(NormalizeWindowsPath(norm))
	}
	return norm
}

// SameWorkspace compares a native working directory to the path the Host
// opened. CLIs can resolve symlinks such as /var on macOS or emit Windows \\?\
// prefixes and drive-letter casing differences. Keep the public spelling, and
// accept aliases that identify the same directory.
func SameWorkspace(left, right string) bool {
	left = NormalizePath(left)
	right = NormalizePath(right)
	if !filepath.IsAbs(left) || !filepath.IsAbs(right) {
		return false
	}
	if left == right {
		return true
	}
	a, err := os.Stat(left)
	if err != nil || !a.IsDir() {
		return false
	}
	b, err := os.Stat(right)
	return err == nil && os.SameFile(a, b)
}
