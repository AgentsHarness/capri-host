package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/procattr"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

const (
	workspaceMaxChanges = 1000
	workspacePatchBytes = 256 << 10
	workspacePatchLines = 1000
)

// Do not inherit another repository from a host started by a Git hook.
func workspaceGit(ctx context.Context, dir string, limit int, args ...string) ([]byte, bool, error) {
	flags := []string{"--no-pager", "--no-optional-locks", "--literal-pathspecs", "-c", "core.fsmonitor=false", "-c", "core.untrackedCache=false"}
	cmd := exec.CommandContext(ctx, "git", append(flags, args...)...)
	cmd.Dir = dir
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(strings.ToUpper(kv), "GIT_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, "GIT_NO_LAZY_FETCH=1", "GIT_ALLOW_PROTOCOL=", "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	procattr.HideConsole(cmd)
	cmd.WaitDelay = 250 * time.Millisecond
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, false, err
	}
	if err := cmd.Start(); err != nil {
		return nil, false, err
	}
	data, err := io.ReadAll(io.LimitReader(stdout, int64(limit)+1))
	truncated := len(data) > limit
	if truncated || err != nil {
		_ = cmd.Process.Kill()
	}
	waitErr := cmd.Wait()
	if err != nil {
		return nil, false, err
	}
	if truncated {
		return data[:limit], true, nil
	}
	return data, false, waitErr
}

type workspaceChange struct {
	Path      string `json:"path"`
	Type      string `json:"type"`
	Additions int    `json:"additions"`
	Deletions int    `json:"deletions"`
	Patch     string `json:"patch,omitempty"`
}

type workspaceStatus struct {
	Branch      string            `json:"branch,omitempty"`
	Commit      string            `json:"commit,omitempty"`
	Staged      []workspaceChange `json:"staged"`
	Unstaged    []workspaceChange `json:"unstaged"`
	Truncated   bool              `json:"truncated,omitempty"`
	Unavailable string            `json:"unavailable,omitempty"`
}

func workspaceGitStatus(ctx context.Context, root *os.Root, _ workspaceRequest) (any, error) {
	return workspaceChanges(ctx, root.Name(), ".")
}

func workspaceChanges(ctx context.Context, cwd, path string) (workspaceStatus, error) {
	status := workspaceStatus{Staged: []workspaceChange{}, Unstaged: []workspaceChange{}}
	// Porcelain -z names are repo-relative even when the pathspec is scoped to a subdirectory.
	prefix, _, err := workspaceGit(ctx, cwd, 8192, "rev-parse", "--show-prefix")
	if err != nil {
		if ctx.Err() != nil {
			return status, ctx.Err()
		}
		if errors.Is(err, exec.ErrNotFound) {
			status.Unavailable = "宿主机未安装 Git"
		} else {
			status.Unavailable = "当前工作目录不是可用的 Git 仓库"
		}
		return status, nil
	}
	base := strings.TrimSuffix(string(prefix), "\n")
	out, truncated, err := workspaceGit(ctx, cwd, 1<<20, "status", "--porcelain=v2", "-z", "--branch", "--no-ahead-behind", "--no-renames", "--ignore-submodules=all", "--untracked-files=all", "--", path)
	if err != nil {
		return status, errors.New("无法读取 Git 工作区状态")
	}
	status.Truncated = truncated
	// A partial trailing record must never become a selectable path.
	for line := range strings.SplitSeq(string(out[:bytes.LastIndexByte(out, 0)+1]), "\x00") {
		var xy, name string
		switch {
		case strings.HasPrefix(line, "# branch.head "):
			status.Branch = strings.TrimPrefix(line, "# branch.head ")
			continue
		case strings.HasPrefix(line, "# branch.oid "):
			if hash := strings.TrimPrefix(line, "# branch.oid "); hash != "(initial)" {
				status.Commit = hash
			}
			continue
		case strings.HasPrefix(line, "? "):
			xy, name = ".?", line[2:]
		case strings.HasPrefix(line, "1 "), strings.HasPrefix(line, "u "):
			n := 9
			if line[0] == 'u' {
				n = 11
			}
			fields := strings.SplitN(line, " ", n)
			if len(fields) != n || len(fields[1]) != 2 {
				continue
			}
			xy, name = fields[1], fields[n-1]
			if line[0] == 'u' {
				xy = ".U"
			}
		default:
			continue
		}
		name, inside := strings.CutPrefix(name, base)
		if !inside || !workspacePath(name) {
			continue
		}
		for i, code := range xy {
			if code == '.' {
				continue
			}
			if len(status.Staged)+len(status.Unstaged) >= workspaceMaxChanges {
				status.Truncated = true
				return status, nil
			}
			change := workspaceChange{Path: name, Type: "edit"}
			switch code {
			case '?':
				change.Type = "untracked"
			case 'A':
				change.Type = "create"
			case 'D':
				change.Type = "delete"
			case 'T':
				change.Type = "typechange"
			}
			if i == 0 {
				status.Staged = append(status.Staged, change)
			} else {
				status.Unstaged = append(status.Unstaged, change)
			}
		}
	}
	return status, nil
}

type workspaceDiff struct {
	Files []workspaceChange `json:"files"`
	Note  string            `json:"note,omitempty"`
}

func workspaceGitDiff(ctx context.Context, root *os.Root, body workspaceRequest) (any, error) {
	if !workspacePath(body.Path) {
		return nil, protocol.ErrInvalid
	}
	path := filepath.FromSlash(body.Path)
	info, err := root.Lstat(path)
	if (err != nil && !errors.Is(err, fs.ErrNotExist)) || (info != nil && !info.Mode().IsRegular()) {
		return nil, protocol.ErrInvalid
	}
	// Recheck the exact path instead of trusting client-supplied change types.
	// This also keeps ignored and clean files out of the untracked preview.
	status, err := workspaceChanges(ctx, root.Name(), body.Path)
	if err != nil {
		return nil, err
	}
	changes := status.Unstaged
	if body.Staged {
		changes = status.Staged
	}
	res := workspaceDiff{Files: []workspaceChange{}, Note: status.Unavailable}
	if len(changes) != 1 || changes[0].Path != body.Path {
		if res.Note == "" {
			res.Note = "该文件已无此项改动，请刷新工作区"
		}
		return res, nil
	}
	file := changes[0]
	var patch []byte
	var truncated bool
	if file.Type == "untracked" {
		if info == nil {
			return nil, protocol.ErrNotFound
		}
		f, err := root.Open(path)
		if err != nil {
			return nil, protocol.ErrNotFound
		}
		defer f.Close()
		content, err := io.ReadAll(io.LimitReader(f, workspacePatchBytes+1))
		if err != nil {
			return nil, protocol.ErrNotFound
		}
		if len(content) > workspacePatchBytes {
			truncated = true
			content = content[:workspacePatchBytes]
			for start := len(content) - 1; start >= len(content)-utf8.UTFMax; start-- {
				if utf8.RuneStart(content[start]) {
					if !utf8.FullRune(content[start:]) {
						content = content[:start]
					}
					break
				}
			}
		}
		if bytes.IndexByte(content, 0) >= 0 || !utf8.Valid(content) {
			res.Note = "二进制文件，无内容预览"
		} else if len(content) == 0 {
			res.Note = "空文件"
		} else {
			patch = append([]byte("+"), bytes.ReplaceAll(bytes.TrimSuffix(content, []byte("\n")), []byte("\n"), []byte("\n+"))...)
		}
	} else {
		args := []string{"diff", "--relative", "--no-ext-diff", "--no-textconv", "--no-color", "--no-renames", "--ignore-submodules=all"}
		if body.Staged {
			args = append(args, "--cached")
		}
		patch, truncated, err = workspaceGit(ctx, root.Name(), workspacePatchBytes, append(args, "--", body.Path)...)
		if err != nil {
			return nil, errors.New("无法读取文件改动")
		}
	}
	if len(patch) > workspacePatchBytes {
		patch, truncated = patch[:workspacePatchBytes], true
	}
	lines := bytes.SplitN(patch, []byte("\n"), workspacePatchLines+1)
	if len(lines) > workspacePatchLines {
		truncated = truncated || len(lines[workspacePatchLines]) > 0
		lines = lines[:workspacePatchLines]
	}
	for _, line := range lines {
		if bytes.HasPrefix(line, []byte("+")) && !bytes.HasPrefix(line, []byte("+++ ")) {
			file.Additions++
		} else if bytes.HasPrefix(line, []byte("-")) && !bytes.HasPrefix(line, []byte("--- ")) {
			file.Deletions++
		}
	}
	file.Patch = string(bytes.Join(lines, []byte("\n")))
	if truncated && res.Note == "" {
		res.Note = "文件较大，仅显示部分改动"
	}
	res.Files = append(res.Files, file)
	return res, nil
}
