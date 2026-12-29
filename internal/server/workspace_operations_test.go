package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestWorkspaceHandshakeAndOfflinePolicy(t *testing.T) {
	m := runtime.New(runtime.Config{HostID: "device", Dir: t.TempDir()}, minimalDriver{})
	defer m.Shutdown()
	s := New(config.Config{WorkspaceOffline: true}, m)
	rec := httptest.NewRecorder()
	s.http.Handler.ServeHTTP(rec, httptest.NewRequest("GET", "http://127.0.0.1:8765/api/runtimes", nil))
	caps := getStatus(t, s)["workspace"].(gitResult)
	if !reflect.DeepEqual(caps, readSSEHello(t, s)["workspace"]) || !reflect.DeepEqual(caps, decodeBody(t, rec)["workspace"]) {
		t.Fatal("workspace handshake mismatch", caps, rec.Body)
	}
	if caps["version"] != 1.0 || caps["gitSync"] != false || caps["gitWrite"] != caps["gitRead"] || caps["mkdir"] != true {
		t.Fatal(caps)
	}
	for _, op := range []string{"push", "pull", "fetch"} {
		if rec := postJSON(t, s, "/api/git/"+op, `{}`); rec.Code != http.StatusForbidden {
			t.Fatal(op, rec.Code)
		}
	}
}

func TestWorkspaceOperationsWithoutNativeBackend(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip(err)
	}
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("HOME", t.TempDir())
	base := t.TempDir()
	cwd := mkTestDir(t, base, "中文 repo")
	m := runtime.New(runtime.Config{HostID: "device", Dir: t.TempDir()}, minimalDriver{})
	defer m.Shutdown()
	s := New(config.Config{}, m)
	session := createActiveSessionIn(t, s, cwd, "example")
	call := func(route string, params gitResult) gitResult {
		t.Helper()
		body := gitResult{"cwd": cwd, "sessionId": session}
		for k, v := range params {
			body[k] = v
		}
		raw, _ := json.Marshal(body)
		rec := postJSON(t, s, "/api/"+route, string(raw))
		data := decodeBody(t, rec)
		if rec.Code != 200 || data["ok"] != true {
			t.Fatalf("%s: %d %s", route, rec.Code, rec.Body)
		}
		if result, ok := data["result"].(gitResult); ok {
			return result
		}
		return data
	}
	git := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%q: %s", args, out)
		}
		return strings.TrimSpace(string(out))
	}
	configure := func(dir string) {
		git(dir, "config", "user.email", "test@example.invalid")
		git(dir, "config", "user.name", "Test")
	}
	if call("local/dirs", gitResult{"path": cwd})["path"] != cwd {
		t.Fatal("picker")
	}
	call("local/mkdir", gitResult{"parent": cwd, "name": "src"})
	if got := call("workspace/git/status", nil); got["canInit"] != true {
		t.Fatal(got)
	}
	call("git/init", nil)
	configure(cwd)
	git(cwd, "symbolic-ref", "HEAD", "refs/heads/main")
	if len(call("git/log", nil)["commits"].([]any)) != 0 {
		t.Fatal("unborn")
	}
	if call("git-info", nil)["branch"] != "main" {
		t.Fatal("branch")
	}
	name := "src/中文 file.txt"
	lines := strings.Repeat("context\n", 20)
	workspaceFile(t, cwd, name, "first\n"+lines+"last\n")
	workspaceFile(t, cwd, ".gitignore", "*.secret\n")
	workspaceFile(t, cwd, "hidden.secret", "first")
	workspaceFile(t, cwd, "binary", "first\x00")
	if got := call("workspace/search", gitResult{"query": "中文"}); got["total"] != 1.0 {
		t.Fatal(got)
	}
	if got := call("workspace/content", gitResult{"query": "FIRST"}); got["totalMatches"] != 1.0 {
		t.Fatal(got)
	}
	paths := gitResult{"paths": []string{name}}
	// Two-file unborn unstage must only remove the targeted path from the index.
	second := "second.txt"
	workspaceFile(t, cwd, second, "line1\r\nline2\r\n")
	if got := call("workspace/git/diff", gitResult{"path": second}); !strings.Contains(got["files"].([]any)[0].(gitResult)["patch"].(string), "+line1\n+line2") ||
		strings.Contains(got["files"].([]any)[0].(gitResult)["patch"].(string), "\r") {
		t.Fatalf("untracked CRLF diff should strip \\r: %v", got)
	}
	call("workspace/git/stage", gitResult{"paths": []string{name, second}})
	call("workspace/git/unstage", gitResult{"paths": []string{second}})
	if got := strings.TrimSpace(git(cwd, "-c", "core.quotepath=false", "ls-files")); got != name {
		t.Fatalf("unborn single-file unstage removed sibling file: ls-files = %q, want %q", got, name)
	}
	call("workspace/git/unstage", paths)
	if git(cwd, "ls-files") != "" {
		t.Fatal("unborn unstage")
	}
	if err := os.Remove(filepath.Join(cwd, second)); err != nil {
		t.Fatal(err)
	}
	call("workspace/git/stage", paths)
	call("workspace/git/commit", gitResult{"message": "base\n\nbody one\nbody two"})
	baseHash := git(cwd, "rev-parse", "HEAD")
	if got := call("workspace/git/diffs", gitResult{"from": "empty", "to": baseHash}); len(got["files"].([]any)) != 1 {
		t.Fatal(got)
	}
	workspaceFile(t, cwd, name, "FIRST\n"+lines+"LAST\n")
	subdir := filepath.Join(cwd, "src")
	sub := gitResult{"cwd": subdir, "sessionId": "", "path": filepath.Base(name)}
	if got := call("workspace/git/status", sub); got["subdirectory"] != true || got["hasOrigin"] != false {
		t.Fatal(got)
	}
	subPatch := call("workspace/git/diff", sub)["files"].([]any)[0].(gitResult)["patch"].(string)
	sub["patch"] = subPatch
	_, chunks, _ := strings.Cut(subPatch, "\n@@ ")
	header, _, _ := strings.Cut(chunks, "\n")
	sub["hunk"] = "@@ " + header
	call("workspace/git/stage-hunk", sub)
	if got := git(cwd, "show", ":"+name); got != "FIRST\n"+lines+"last" {
		t.Fatalf("wrong subdirectory index: %q", got)
	}
	call("workspace/git/unstage", paths)
	diff := call("workspace/git/diff", gitResult{"path": name})
	patch := diff["files"].([]any)[0].(gitResult)["patch"].(string)
	hunk := ""
	for line := range strings.SplitSeq(patch, "\n") {
		if strings.HasPrefix(line, "@@ ") {
			hunk = line
		}
	}
	stage := gitResult{"path": name, "patch": patch, "hunk": hunk}
	call("workspace/git/stage-hunk", stage)
	if got := git(cwd, "show", ":"+name); got != "first\n"+lines+"LAST" {
		t.Fatalf("wrong index: %q", got)
	}
	if got := call("workspace/git/files", gitResult{"paths": []string{name}, "version": "index"}); !strings.HasPrefix(got["files"].([]any)[0].(gitResult)["content"].(string), "first") {
		t.Fatal(got)
	}
	if got := call("workspace/git/files", gitResult{"paths": []string{"binary"}}); got["files"].([]any)[0].(gitResult)["isBinary"] != true {
		t.Fatal(got)
	}
	wt := call("workspace/git/worktree/create", gitResult{"label": "分支 test"})["worktreePath"].(string)
	if git(wt, "show", ":"+name) != git(cwd, "show", ":"+name) || git(wt, "diff") != git(cwd, "diff") {
		t.Fatal("copy changed staging")
	}
	if got := call("git-info", gitResult{"sessionId": "", "cwd": wt}); got["isWorktree"] != true {
		t.Fatal(got)
	}
	call("workspace/git/discard", paths)
	if git(cwd, "diff") != "" {
		t.Fatal("discard")
	}
	call("workspace/git/commit", gitResult{"message": "second"})
	call("git/branch/create", gitResult{"branch": "feature", "checkout": true})
	git(cwd, "mv", name, "renamed")
	call("workspace/git/commit", gitResult{"message": "rename"})
	call("workspace/git/checkout", gitResult{"branch": "main"})
	git(cwd, "merge", "--no-ff", "feature", "-m", "merge")
	history := call("git/log", gitResult{"maxCount": 1, "branch": "main"})
	merge := history["commits"].([]any)[0].(gitResult)
	if len(merge["parents"].([]any)) != 2 || history["hasMore"] != true || merge["refs"] == nil {
		t.Fatal(history)
	}
	got := call("git/log", gitResult{"skip": 3})["commits"].([]any)[0].(gitResult)
	if got["body"] != "body one\nbody two" || got["timestamp"].(float64) > 1e11 {
		t.Fatal(got)
	}
	if _, err := time.Parse(time.RFC3339, got["date"].(string)); err != nil {
		t.Fatal(err)
	}
	if got := call("workspace/git/diffs", gitResult{"from": baseHash, "to": "HEAD"}); len(got["files"].([]any)) != 2 {
		t.Fatal(got)
	}
	call("git/branch/delete", gitResult{"branch": "feature"})
	if got := call("workspace/git/branches", nil); len(got["branches"].([]any)) < 1 {
		t.Fatal(got)
	}
	for _, op := range []string{"pop", "drop"} {
		workspaceFile(t, cwd, "renamed", op)
		call("workspace/git/stash", nil)
		if len(call("git/stash/list", nil)["stashes"].([]any)) != 1 {
			t.Fatal("stash")
		}
		call("git/stash/"+op, gitResult{"index": "stash@{0}"})
	}
	remote := filepath.Join(base, "remote.git")
	git(base, "init", "--bare", remote)
	git(cwd, "remote", "add", "origin", remote)
	call("git/push", gitResult{"setUpstream": true})
	other := filepath.Join(base, "second")
	git(base, "clone", "-b", "main", remote, other)
	configure(other)
	git(other, "commit", "--allow-empty", "-m", "remote change")
	git(other, "push")
	call("git/fetch", nil)
	if got := call("workspace/git/status", nil); got["behind"] != 1.0 {
		t.Fatal(got)
	}
	call("git/pull", nil)
	if got := call("git/log", gitResult{"range": "@{upstream}..HEAD"}); len(got["commits"].([]any)) != 0 {
		t.Fatal(got)
	}
	if git(cwd, "rev-parse", "HEAD") != git(other, "rev-parse", "HEAD") {
		t.Fatal("not pulled")
	}
	denied := New(config.Config{WorkspaceReadOnly: true}, m)
	readBody, _ := json.Marshal(gitResult{"sessionId": session, "cwd": cwd})
	for _, path := range []string{"git/log", "workspace/git/status", "git/state", "git/stash/list"} {
		rec := postJSON(t, denied, "/api/"+path, string(readBody))
		if decodeBody(t, rec)["ok"] != true {
			t.Fatal(path, rec.Body)
		}
	}
	if caps := getStatus(t, denied)["workspace"].(gitResult); caps["gitWrite"] != false || caps["gitSync"] != false || caps["gitRead"] != true {
		t.Fatal(caps)
	}
	for _, route := range []string{"git/init", "git/push", "git/pull", "git/fetch", "git/branch/create", "git/stash/drop", "workspace/git/stage", "workspace/git/worktree/create", "workspace/git/commit", "local/mkdir"} {
		if rec := postJSON(t, denied, "/api/"+route, `{}`); rec.Code != http.StatusForbidden {
			t.Fatal(route, rec.Code)
		}
	}
	if err := os.Symlink(base, filepath.Join(cwd, "outside")); err != nil {
		t.Skip(err)
	}
	for route, params := range map[string]gitResult{
		"git/log": {"range": "--all..HEAD"}, "git/push": {"remote": "--mirror"}, "git/branch/create": {"branch": "-b"}, "git/stash/pop": {"index": "--index"}, "workspace/git/files": {"paths": []string{".git/config"}}, "workspace/git/stage": {"paths": []string{"../bad"}}, "workspace/git/discard": {"paths": []string{"outside/test"}}, "workspace/git/stage-hunk": stage, "git-info": {"cwd": base}, "git/fetch": {"cwd": wt}, "workspace/content": {"cwd": wt, "query": "a"},
	} {
		if params["cwd"] == nil {
			params["cwd"] = cwd
		}
		params["sessionId"] = session
		raw, _ := json.Marshal(params)
		rec := postJSON(t, s, "/api/"+route, string(raw))
		if rec.Code == 200 && decodeBody(t, rec)["ok"] == true {
			t.Fatal(route, rec.Body)
		}
	}
	if rec := postJSON(t, s, capri.GitLogPath, `{"cwd":"/"}`); rec.Code != 400 {
		t.Fatal(rec.Code)
	}
}
