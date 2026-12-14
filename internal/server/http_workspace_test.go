package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/config"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type workspaceBridge struct {
	coreAPI
	cwd string
}

func (b workspaceBridge) SessionStateOf(id string) *capri.SessionState {
	if id == "pi-session" {
		return &capri.SessionState{SessionID: id, Cwd: b.cwd, RuntimeID: "pi"}
	}
	return nil
}

func workspaceServer(t *testing.T, cwd string) *Server {
	t.Helper()
	return New(config.Config{}, workspaceBridge{cwd: cwd})
}

func workspaceResult[T any](t *testing.T, s *Server, endpoint string, body workspaceRequest) T {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	rec := postJSON(t, s, "/api/workspace/"+endpoint, string(payload))
	var response struct {
		OK     bool `json:"ok"`
		Result T    `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil || rec.Code != 200 || !response.OK {
		t.Fatalf("%s returned %d: %s (%v)", endpoint, rec.Code, rec.Body, err)
	}
	return response.Result
}

func workspaceFile(t *testing.T, dir, name, content string) {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

func TestWorkspaceScope(t *testing.T) {
	cwd := t.TempDir()
	s := workspaceServer(t, cwd)
	for _, tc := range []struct {
		body workspaceRequest
		code int
	}{
		{workspaceRequest{}, 400},
		{workspaceRequest{Cwd: "../"}, 400},
		{workspaceRequest{Cwd: cwd + "/../"}, 400},
		{workspaceRequest{Cwd: t.TempDir(), SessionID: "pi-session"}, 404},
		{workspaceRequest{Cwd: cwd, SessionID: "unknown"}, 404},
	} {
		payload, _ := json.Marshal(tc.body)
		for _, endpoint := range []string{"search", "git/status", "git/diff"} {
			rec := postJSON(t, s, "/api/workspace/"+endpoint, string(payload))
			if rec.Code != tc.code {
				t.Errorf("%s %s: %d, %s", endpoint, payload, rec.Code, rec.Body)
			}
		}
	}
	outside := t.TempDir()
	workspaceFile(t, outside, "private.txt", "outside")
	paths := []string{"", ".", "../private.txt", "a/../private.txt", filepath.Join(outside, "private.txt"), `..\private.txt`, "C:/private.txt", ".git/config", "sub/.GiT/index", ":(top)*"}
	if os.Symlink(outside, filepath.Join(cwd, "outside")) == nil {
		paths = append(paths, "outside/private.txt")
	}
	if os.Symlink(filepath.Join(outside, "private.txt"), filepath.Join(cwd, "link")) == nil {
		paths = append(paths, "link")
	}
	for _, p := range paths {
		payload, _ := json.Marshal(workspaceRequest{Cwd: cwd, Path: p})
		if rec := postJSON(t, s, "/api/workspace/git/diff", string(payload)); rec.Code != http.StatusBadRequest {
			t.Errorf("%q returned %d: %s", p, rec.Code, rec.Body)
		}
	}
}

func TestWorkspaceSearchWithoutGit(t *testing.T) {
	cwd := t.TempDir()
	s := workspaceServer(t, cwd)
	t.Setenv("PATH", t.TempDir())
	workspaceFile(t, cwd, ".gitignore", "build/\n*.bak\n!keep.bak\n/root-only.ts\nsrc/**/deny*\n**/private/data*\n")
	workspaceFile(t, cwd, "src/.gitignore", "secret*\n")
	for _, name := range []string{"src/🧪/PiPicker.ts", "src/zip-picker.ts", "root-only.ts", "src/root-only.ts", "build/PiPicker.ts", "src/secret-picker.ts", "src/deny-picker.ts", "src/a/b/deny-picker.ts", "src/private/data-picker.ts", ".git/PiPicker.ts", "node_modules/PiPicker.ts", "z.bak", "keep.bak"} {
		workspaceFile(t, cwd, name, "hello")
	}
	outside := t.TempDir()
	workspaceFile(t, outside, "PiPicker.ts", "outside")
	_ = os.Symlink(outside, filepath.Join(cwd, "alias"))
	search := func(query string, limit int) workspaceMatches {
		return workspaceResult[workspaceMatches](t, s, "search", workspaceRequest{Cwd: cwd, Query: query, Limit: limit})
	}
	if got := search("", 0); got.Matches == nil || len(got.Matches) > 0 {
		t.Fatal(got)
	}
	if got := search("PICK", 1); got.Total != 2 || len(got.Matches) != 1 || got.Matches[0].Path != "src/🧪/PiPicker.ts" || !slices.Equal(got.Matches[0].Indices, []int{7, 8, 11, 12}) {
		t.Fatal(got)
	}
	for query, want := range map[string]string{"bak": "keep.bak", "root-only": "src/root-only.ts", "src/zip": "src/zip-picker.ts"} {
		if got := search(query, 20); got.Total != 1 || got.Matches[0].Path != want {
			t.Fatalf("%q: %#v", query, got)
		}
	}
	if got := workspaceResult[workspaceStatus](t, s, "git/status", workspaceRequest{Cwd: cwd}); got.Unavailable == "" || got.Staged == nil || got.Unstaged == nil {
		t.Fatal(got)
	}
}

func TestWorkspaceGitReadOnly(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip(err)
	}
	dir := t.TempDir()
	cwd := mkTestDir(t, dir, "sub")
	s := workspaceServer(t, cwd)
	if got := workspaceResult[workspaceStatus](t, s, "git/status", workspaceRequest{Cwd: cwd}); got.Unavailable == "" {
		t.Fatal(got)
	}
	git := func(args ...string) {
		t.Helper()
		if _, _, err := workspaceGit(t.Context(), dir, 4096, args...); err != nil {
			t.Fatalf("git %v: %v", args, err)
		}
	}
	git("init", "-q")
	workspaceFile(t, dir, ".gitignore", "*.secret\n")
	workspaceFile(t, dir, "other.txt", "outside")
	workspaceFile(t, cwd, "a space.txt", "index\n")
	git("add", "--", "sub/a space.txt")
	workspaceFile(t, cwd, "a space.txt", "working\n")
	workspaceFile(t, cwd, "ignored.secret", "sensitive")
	workspaceFile(t, cwd, "-new.txt", "new\nfile\n")
	workspaceFile(t, cwd, "binary.bin", "\x00binary")
	workspaceFile(t, cwd, "many.lines", strings.Repeat("line\n", 2000))
	t.Setenv("GIT_DIR", t.TempDir())
	index := filepath.Join(dir, ".git", "index")
	before, err := os.ReadFile(index)
	if err != nil {
		t.Fatal(err)
	}
	req := workspaceRequest{Cwd: cwd, SessionID: "pi-session"}
	status := workspaceResult[workspaceStatus](t, s, "git/status", req)
	if status.Branch == "" || status.Truncated || len(status.Staged) != 1 || status.Staged[0].Path != "a space.txt" || status.Staged[0].Type != "create" || len(status.Unstaged) != 4 {
		t.Fatal(status)
	}
	for _, change := range status.Unstaged {
		if strings.Contains(change.Path, "other") || strings.Contains(change.Path, "secret") || strings.HasPrefix(change.Path, "sub/") {
			t.Fatal(change)
		}
	}
	req.Query = "txt"
	if got := workspaceResult[workspaceMatches](t, s, "search", req); got.Total != 2 || got.Matches[0].Path != "-new.txt" || got.Matches[1].Path != "a space.txt" {
		t.Fatal(got)
	}
	req.Query = "ignored"
	if got := workspaceResult[workspaceMatches](t, s, "search", req); got.Total > 0 {
		t.Fatal(got)
	}
	diff := func(path string, staged bool) workspaceDiff {
		req.Path, req.Staged = path, staged
		return workspaceResult[workspaceDiff](t, s, "git/diff", req)
	}
	if got := diff("a space.txt", true); len(got.Files) != 1 || !strings.Contains(got.Files[0].Patch, "+index") || strings.Contains(got.Files[0].Patch, "working") {
		t.Fatal(got)
	}
	if got := diff("a space.txt", false); len(got.Files) != 1 || !strings.Contains(got.Files[0].Patch, "-index\n+working") || got.Files[0].Deletions != 1 {
		t.Fatal(got)
	}
	if got := diff("-new.txt", false); len(got.Files) != 1 || got.Files[0].Patch != "+new\n+file" || got.Files[0].Additions != 2 {
		t.Fatal(got)
	}
	if got := diff("binary.bin", false); len(got.Files) != 1 || got.Files[0].Patch != "" || got.Note == "" {
		t.Fatal(got)
	}
	if got := diff("many.lines", false); got.Note == "" || len(got.Files) != 1 || got.Files[0].Additions != workspacePatchLines {
		t.Fatal(got)
	}
	for _, name := range []string{"ignored.secret", "*.txt", "missing"} {
		if got := diff(name, false); len(got.Files) != 0 || got.Note == "" {
			t.Fatal(got)
		}
	}
	workspaceFile(t, cwd, "large.txt", strings.Repeat("文", workspacePatchBytes/3+10))
	if got := diff("large.txt", false); got.Note == "" || len(got.Files) != 1 || !strings.HasPrefix(got.Files[0].Patch, "+文") || len(got.Files[0].Patch) > workspacePatchBytes {
		t.Fatal("expected bounded text preview for UTF-8 file")
	}
	if err := os.Remove(filepath.Join(cwd, "a space.txt")); err != nil {
		t.Fatal(err)
	}
	if got := diff("a space.txt", false); len(got.Files) != 1 || got.Files[0].Type != "delete" || !strings.Contains(got.Files[0].Patch, "-index") {
		t.Fatal(got)
	}
	if after, err := os.ReadFile(index); err != nil || !bytes.Equal(before, after) {
		t.Fatalf("workspace queries modified index: %v", err)
	}
}
