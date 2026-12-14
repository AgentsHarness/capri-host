package gitinfo

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/procattr"
)

// Local works without an agent process or a vendor extension.
func Local(cwd string) map[string]any {
	worktree, main := ProbeWorktree(cwd)
	return map[string]any{"branch": runGit(cwd, "branch", "--show-current"), "isWorktree": worktree, "mainRepo": main}
}

// ProbeWorktree reports whether cwd lives in a grok worktree and, if so,
// the main repo path (shortened to ~/… under $HOME). Mirrors the TUI's
// get_worktree_info minus the worktree metadata DB (a Go-side read of the
// Rust DB format is deferred): the standalone-clone marker is checked first
// (priority, matching the TUI), then the linked-worktree check
// (git-dir != common-dir ⇒ worktree).
func ProbeWorktree(cwd string) (bool, string) {
	if main, ok := grokMarkerMainRepo(cwd); ok {
		return true, shortenHome(main)
	}
	// rev-parse 的这两个输出可能一个是绝对路径、一个是相对 cwd 的（在主仓库的
	// 子目录里查询时 git 就是这么给的），直接比字符串会把「主仓库的子目录」误判
	// 成 linked worktree——先各自规范化成绝对路径再比。
	gitDir := absFromCwd(cwd, runGit(cwd, "rev-parse", "--git-dir"))
	commonDir := absFromCwd(cwd, runGit(cwd, "rev-parse", "--git-common-dir"))
	if gitDir == "" || commonDir == "" || gitDir == commonDir {
		return false, ""
	}
	return true, shortenHome(filepath.Dir(commonDir))
}

// absFromCwd normalizes a path printed by git (which may be relative to the
// query cwd) into an absolute, symlink-resolved path so two of them can be
// compared. macOS resolves /var → /private/var, so without EvalSymlinks the
// absolute form and the cwd-relative form of the same `.git` still differ.
func absFromCwd(cwd, p string) string {
	if p == "" {
		return ""
	}
	if !filepath.IsAbs(p) {
		p = filepath.Join(cwd, p)
	}
	p = filepath.Clean(p)
	if r, err := filepath.EvalSymlinks(p); err == nil {
		return r
	}
	return p
}

// grokMarkerMainRepo walks up from cwd looking for a `.git` directory that
// carries the standalone-clone back-pointer `grok-worktree-source` (written
// by the fast-worktree copy; the content is the source repo root). The scan
// stops at the first existing `.git` — a nested independent repo must not
// inherit its parent's marker (matches the TUI's ancestor walk).
func grokMarkerMainRepo(cwd string) (string, bool) {
	dir := filepath.Clean(cwd)
	for {
		if contents, err := os.ReadFile(filepath.Join(dir, ".git", "grok-worktree-source")); err == nil {
			if trimmed := strings.TrimSpace(string(contents)); trimmed != "" {
				return trimmed, true
			}
		}
		if _, err := os.Stat(filepath.Join(dir, ".git")); err == nil {
			return "", false
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false
		}
		dir = parent
	}
}

// shortenHome tilde-collapses a path under $HOME to `~/…`, with a
// component-prefix guard (`/Users/dev` must not match `/Users/dev2`).
// Paths outside $HOME are returned verbatim.
func shortenHome(path string) string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return path
	}
	rel, err := filepath.Rel(home, path)
	if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "~/" + rel
	}
	return path
}

// runGit executes git plumbing in cwd and returns trimmed stdout ("" on
// failure — non-repo, detached plumbing errors, etc.).
func runGit(cwd string, args ...string) string {
	cmd := exec.Command("git", append([]string{"-C", cwd}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")
	// Output is captured, so no window is needed — and this runs often enough
	// that an unsuppressed console would flash repeatedly under the GUI build.
	procattr.HideConsole(cmd)
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}
