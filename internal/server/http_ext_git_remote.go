package server

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type GitRepoState struct {
	MergeInProgress      bool     `json:"mergeInProgress"`
	RebaseInProgress     bool     `json:"rebaseInProgress"`
	CherryPickInProgress bool     `json:"cherryPickInProgress"`
	Conflicts            []string `json:"conflicts"`
	ConflictCount        int      `json:"conflictCount"`
}

func (g gitWorkspace) state(_ gitRequest) (gitResult, error) {
	dir, err := g.text("rev-parse", "--absolute-git-dir")
	if err != nil {
		return nil, err
	}
	exists := func(name string) bool {
		_, err := os.Stat(filepath.Join(dir, name))
		return err == nil
	}
	state := GitRepoState{
		MergeInProgress:      exists("MERGE_HEAD"),
		RebaseInProgress:     exists("rebase-merge") || exists("rebase-apply"),
		CherryPickInProgress: exists("CHERRY_PICK_HEAD"),
		Conflicts:            []string{},
	}
	paths, err := g.text("diff", "--relative", "--name-only", "-z", "--diff-filter=U", "--", ".")
	if err != nil {
		return nil, err
	}
	for name := range strings.SplitSeq(paths, "\x00") {
		if workspacePath(name) {
			state.Conflicts = append(state.Conflicts, name)
		}
	}
	state.ConflictCount = len(state.Conflicts)
	return gitResult{"state": state}, nil
}

func (g gitWorkspace) stashes(_ gitRequest) (gitResult, error) {
	list := []gitResult{}
	out, err := g.text("stash", "list", "--pretty=format:%gd%x00%h%x00%cI%x00%gs")
	for line := range strings.SplitSeq(out, "\n") {
		fields := strings.SplitN(line, "\x00", 4)
		if len(fields) == 4 {
			list = append(list, gitResult{"index": len(list), "ref": fields[0], "hash": fields[1], "date": fields[2], "message": fields[3]})
		}
	}
	return gitResult{"stashes": list}, err
}

func (g gitWorkspace) branches(_ gitRequest) (gitResult, error) {
	list := []gitResult{}
	out, err := g.text("for-each-ref", "--format=%(refname:strip=2)%00%(HEAD)%00%(upstream:short)%00%(objectname)", "refs/heads/")
	for line := range strings.SplitSeq(out, "\n") {
		fields := strings.Split(line, "\x00")
		if len(fields) == 4 {
			list = append(list, gitResult{"name": fields[0], "current": fields[1] == "*", "upstream": fields[2], "commit": fields[3]})
		}
	}
	return gitResult{"branches": list}, err
}

// Resolve only commit names. Do not accept arbitrary object/path expressions
// or allow a revision to become an option or a pathspec.
func (g gitWorkspace) revision(name string) (string, error) {
	if name == "" || len(name) > 512 || strings.HasPrefix(name, "-") || strings.ContainsAny(name, " :\t\n\r\x00\\") || strings.Contains(name, "..") {
		return "", protocol.ErrInvalid
	}
	hash, err := g.text("rev-parse", "--verify", "--end-of-options", name+"^{commit}")
	if err != nil && name == "@{upstream}" {
		return "", errors.New("当前分支未配置 upstream")
	}
	return hash, err
}

func (g gitWorkspace) log(b gitRequest) (gitResult, error) {
	if b.Skip < 0 {
		return nil, protocol.ErrInvalid
	}
	count := b.MaxCount
	if count <= 0 {
		count = 30
	}
	count = min(count, 500)
	commits := []capri.GitLogEntry{}
	var rev string
	if b.Range != "" {
		left, right, ok := strings.Cut(b.Range, "..")
		if !ok {
			return nil, protocol.ErrInvalid
		}
		sep := ".."
		if strings.HasPrefix(right, ".") {
			sep = "..."
			right = right[1:]
		}
		a, err := g.revision(left)
		if err != nil {
			return nil, err
		}
		z, err := g.revision(right)
		if err != nil {
			return nil, err
		}
		rev = a + sep + z
	} else {
		name := b.Branch
		if name == "" {
			name = "HEAD"
		}
		var err error
		rev, err = g.revision(name)
		if err != nil {
			if name == "HEAD" {
				if _, symErr := g.text("symbolic-ref", "-q", "HEAD"); symErr == nil {
					return gitResult{"commits": commits, "hasMore": false}, nil
				}
			}
			return nil, err
		}
	}
	out, err := g.read(4<<20, "log", "-z", "--no-show-signature",
		"--format=%H%x00%h%x00%an%x00%ae%x00%at%x00%aI%x00%P%x00%D%x00%s%x00%b",
		fmt.Sprintf("--max-count=%d", count+1), fmt.Sprintf("--skip=%d", b.Skip), rev, "--")
	if err != nil {
		return nil, err
	}
	fields := strings.Split(string(out), "\x00")
	for len(fields) >= 10 {
		ts, err := strconv.ParseInt(fields[4], 10, 64)
		if err != nil {
			return nil, err
		}
		commits = append(commits, capri.GitLogEntry{
			Hash: fields[0], ShortHash: fields[1], Author: fields[2], Email: fields[3],
			Timestamp: ts, Date: fields[5], Parents: strings.Fields(fields[6]),
			Refs: fields[7], Message: fields[8], Body: strings.TrimRight(fields[9], "\n"),
		})
		fields = fields[10:]
	}
	return gitResult{"commits": commits[:min(count, len(commits))], "hasMore": len(commits) > count}, nil
}

func (g gitWorkspace) compare(b gitRequest) (gitResult, error) {
	to, err := g.revision(b.To)
	if err != nil {
		return nil, err
	}
	args := []string{"diff", "--no-renames", "--relative", "--no-color", "--no-textconv", "--no-ext-diff", "--ignore-submodules=all"}
	if b.From == "empty" {
		// A root commit has no parent. diff-tree --root also works in SHA-256 repositories.
		args[0] = "diff-tree"
		args = append(args, "--no-commit-id", "--root", "-r")
	} else {
		from, err := g.revision(b.From)
		if err != nil {
			return nil, err
		}
		args = append(args, from)
	}
	paths := b.Paths
	if len(paths) == 0 {
		paths = []string{"."}
	} else {
		for _, p := range paths {
			if !workspacePath(p) {
				return nil, protocol.ErrInvalid
			}
		}
	}
	args = append(args, to, "--")
	args = append(args, paths...)
	run := func(format string) ([]byte, error) {
		return g.read(2<<20, append([]string{args[0], format, "-z"}, args[1:]...)...)
	}
	names, err := run("--name-status")
	if err != nil {
		return nil, err
	}
	patches, err := run("-p")
	if err != nil {
		return nil, err
	}
	chunks := bytes.Split(patches, []byte("\ndiff --git "))
	fields := strings.Split(string(names), "\x00")
	files := []workspaceChange{}
	for len(fields) >= 2 {
		if !workspacePath(fields[1]) || len(files) >= len(chunks) {
			return nil, protocol.ErrInvalid
		}
		patch := string(chunks[len(files)])
		if len(files) > 0 {
			patch = "diff --git " + patch
		}
		file := workspaceChange{Type: "edit", Path: fields[1], Patch: patch}
		switch fields[0] {
		case "A":
			file.Type = "create"
		case "D":
			file.Type = "delete"
		case "T":
			file.Type = "typechange"
		}
		for line := range strings.SplitSeq(patch, "\n") {
			if strings.HasPrefix(line, "+") && !strings.HasPrefix(line, "+++ ") {
				file.Additions++
			}
			if strings.HasPrefix(line, "-") && !strings.HasPrefix(line, "--- ") {
				file.Deletions++
			}
		}
		files = append(files, file)
		fields = fields[2:]
	}
	return gitResult{"files": files}, nil
}

func (g gitWorkspace) files(b gitRequest) (gitResult, error) {
	if len(b.Paths) == 0 || len(b.Paths) > 32 {
		return nil, protocol.ErrInvalid
	}
	version := b.Version
	if version == "" {
		version = "working"
	}
	rev := ""
	if version != "working" && version != "index" {
		var err error
		rev, err = g.revision(version)
		if err != nil {
			return nil, err
		}
	}
	files := []gitResult{}
	remaining := 2 << 20
	for _, p := range b.Paths {
		if !validGitFile(g.root, p) {
			return nil, protocol.ErrInvalid
		}
		var data []byte
		var err error
		if version == "working" {
			if visible, e := g.text("ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", p); e != nil || visible != p+"\x00" {
				return nil, protocol.ErrNotFound
			}
			data, err = readWorkspaceFile(g.root, p, remaining)
		} else {
			data, err = g.read(remaining, "cat-file", "blob", rev+":"+g.prefix+p)
		}
		if err != nil {
			return nil, err
		}
		remaining -= len(data)
		binary := bytes.IndexByte(data, 0) >= 0 || !utf8.Valid(data)
		if binary {
			data = nil
		}
		files = append(files, gitResult{"path": p, "version": version, "content": string(data), "isBinary": binary})
	}
	return gitResult{"files": files}, nil
}
