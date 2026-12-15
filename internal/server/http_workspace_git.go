package server

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/gitinfo"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type gitRequest struct {
	capri.Target
	Paths            []string `json:"paths"`
	Path             string   `json:"path"`
	Version          string   `json:"version"`
	Patch            string   `json:"patch"`
	Hunk             string   `json:"hunk"`
	From             string   `json:"from"`
	To               string   `json:"to"`
	Message          string   `json:"message"`
	Amend            bool     `json:"amend"`
	Signoff          bool     `json:"signoff"`
	IncludeUntracked bool     `json:"includeUntracked"`
	Branch           string   `json:"branch"`
	Checkout         bool     `json:"checkout"`
	Force            bool     `json:"force"`
	Remote           string   `json:"remote"`
	SetUpstream      bool     `json:"setUpstream"`
	Rebase           bool     `json:"rebase"`
	Prune            bool     `json:"prune"`
	Index            string   `json:"index"`
	Range            string   `json:"range"`
	Skip             int      `json:"skip"`
	MaxCount         int      `json:"maxCount"`
	Label            string   `json:"label"`
}

type gitWorkspace struct {
	ctx    context.Context
	root   *os.Root
	prefix string
}

type gitResult = map[string]any

type gitAction func(gitWorkspace, gitRequest) (gitResult, error)

func (s *Server) registerGitRoutes(mux *http.ServeMux) {
	slots := make(chan struct{}, 8)
	register := func(path string, write, remote bool, action gitAction) {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			if write && !s.workspaceWriteAllowed(w, remote) {
				return
			}
			var body gitRequest
			r.Body = http.MaxBytesReader(w, r.Body, 2<<20)
			if !readBody(w, r, &body) {
				return
			}
			root, err := s.openWorkspace(workspaceRequest{SessionID: body.SessionID, Cwd: body.Cwd})
			if err != nil {
				writeProtocolError(w, err)
				return
			}
			defer root.Close()
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			default:
				writeJSON(w, 429, gitResult{"ok": false, "error": "Git 操作繁忙"})
				return
			}
			timeout := 15 * time.Second
			if remote || write {
				timeout = 60 * time.Second
			}
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			repo := gitWorkspace{ctx: ctx, root: root}
			var result gitResult
			repo.prefix, err = worktreePrefix(ctx, root.Name())
			if path == capri.GitInitPath {
				if !canInitWorkspace(root.Name(), err) {
					err = protocol.ErrConflict
				} else {
					result, err = repo.write(nil, "init")
				}
			} else if err == nil {
				// Operations affecting the entire index, refs or checkout require an
				// explicit worktree root. Path operations stay relative to the cwd.
				scoped := path == capri.WorkspaceGitStagePath || path == capri.WorkspaceGitUnstagePath ||
					path == capri.WorkspaceGitDiscardPath || path == capri.WorkspaceGitStageHunkPath
				if write && repo.prefix != "" && !scoped {
					err = protocol.ErrInvalid
				} else {
					result, err = action(repo, body)
				}
			}
			if err != nil {
				if !writeProtocolError(w, err) {
					failure := gitResult{"ok": false, "error": err.Error()}
					switch path {
					case capri.GitLogPath:
						failure["commits"] = []capri.GitLogEntry{}
					case capri.GitStashListPath:
						failure["stashes"] = []gitResult{}
					}
					writeJSON(w, 200, failure)
				}
				return
			}
			if strings.HasPrefix(path, capri.WorkspaceGitPath) {
				result = gitResult{"result": result}
			}
			result["ok"] = true
			writeJSON(w, 200, result)
		})
	}
	register(capri.GitInitPath, true, false, nil)
	register(capri.GitLogPath, false, false, gitWorkspace.log)
	register(capri.GitStatePath, false, false, gitWorkspace.state)
	register(capri.GitStashListPath, false, false, gitWorkspace.stashes)
	registerSync := func(path, op string) {
		register(path, true, true, func(g gitWorkspace, b gitRequest) (gitResult, error) { return g.sync(op, b) })
	}
	registerSync(capri.GitFetchPath, "fetch")
	registerSync(capri.GitPullPath, "pull")
	registerSync(capri.GitPushPath, "push")
	registerMutation := func(path, op string) {
		register(path, true, false, func(g gitWorkspace, b gitRequest) (gitResult, error) { return g.mutate(op, b) })
	}
	registerMutation(capri.GitStashPopPath, "stash/pop")
	registerMutation(capri.GitStashDropPath, "stash/drop")
	registerMutation(capri.GitBranchCreatePath, "branch/create")
	registerMutation(capri.GitBranchDeletePath, "branch/delete")
	registerMutation(capri.WorkspaceGitStagePath, "stage")
	registerMutation(capri.WorkspaceGitUnstagePath, "unstage")
	registerMutation(capri.WorkspaceGitDiscardPath, "discard")
	registerMutation(capri.WorkspaceGitCommitPath, "commit")
	registerMutation(capri.WorkspaceGitCheckoutPath, "checkout")
	registerMutation(capri.WorkspaceGitStashPath, "stash")
	register(capri.WorkspaceGitStageHunkPath, true, false, gitWorkspace.stageHunk)
	register(capri.WorkspaceGitBranchesPath, false, false, gitWorkspace.branches)
	register(capri.WorkspaceGitDiffsPath, false, false, gitWorkspace.compare)
	register(capri.WorkspaceGitFilesPath, false, false, gitWorkspace.files)
	register(capri.WorkspaceGitWorktreeCreatePath, true, false, gitWorkspace.createWorktree)
}

func worktreePrefix(ctx context.Context, cwd string) (string, error) {
	out, cut, err := workspaceGit(ctx, cwd, 8192, "rev-parse", "--is-inside-work-tree", "--show-prefix")
	if err != nil {
		return "", err
	}
	prefix, ok := strings.CutPrefix(strings.TrimSuffix(string(out), "\n"), "true\n")
	if cut || !ok {
		return "", protocol.ErrInvalid
	}
	return prefix, nil
}

func canInitWorkspace(cwd string, probeErr error) bool {
	if probeErr == nil || !strings.Contains(probeErr.Error(), "not a git repository") {
		return false
	}
	_, err := os.Lstat(filepath.Join(cwd, ".git"))
	return errors.Is(err, fs.ErrNotExist)
}

func (g gitWorkspace) read(limit int, args ...string) ([]byte, error) {
	data, cut, err := workspaceGit(g.ctx, g.root.Name(), limit, args...)
	if cut {
		return nil, errors.New("Git 输出超过上限，请缩小范围")
	}
	return data, err
}

func (g gitWorkspace) text(args ...string) (string, error) {
	data, err := g.read(1<<20, args...)
	return strings.TrimSuffix(string(data), "\n"), err
}

func (g gitWorkspace) write(input []byte, args ...string) (gitResult, error) {
	remote := args[0] == "push" || args[0] == "pull" || args[0] == "fetch"
	out, cut, err := gitinfo.Run(g.ctx, g.root.Name(), 64<<10, input, true, remote, args...)
	return gitResult{"output": strings.TrimSpace(string(out)), "truncated": cut}, err
}

// Accept missing paths (deleted tracked files), never directories, symlinks
// or pathspec magic. Check ancestors too, including links back into .git.
func validGitFile(root *os.Root, name string) bool {
	if !workspacePath(name) {
		return false
	}
	path := ""
	for part := range strings.SplitSeq(name, "/") {
		path = filepath.Join(path, part)
		info, err := root.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) {
			return true
		}
		if err != nil || info.Mode()&fs.ModeSymlink != 0 {
			return false
		}
		if filepath.ToSlash(path) == name {
			return info.Mode().IsRegular()
		}
		if !info.IsDir() {
			return false
		}
	}
	return false
}
