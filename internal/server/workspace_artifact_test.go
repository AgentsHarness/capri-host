package server

import (
	"bytes"
	"encoding/json"
	"image"
	"image/png"
	"os"
	"path/filepath"
	"testing"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestWorkspaceBrowse(t *testing.T) {
	base := t.TempDir()
	cwd := filepath.Join(base, "work")
	dir := filepath.Join(base, "output")
	workspaceFile(t, cwd, "a", "local")
	workspaceFile(t, dir, "结果 #1%.txt", "abcdef")
	workspaceFile(t, dir, ".git/config", "config")
	server := workspaceServer(t, cwd)
	req := workspaceRequest{Cwd: cwd, SessionID: "pi-session", Path: "../output", Inspect: true}
	info := workspaceResult[artifactInfo](t, server, "file", req)
	if !info.Directory || info.Path != filepath.ToSlash(dir) || info.Parent != filepath.ToSlash(base) ||
		info.Total != 2 || len(info.Entries) != 2 || info.Entries[0] != (artifactEntry{Name: ".git", Directory: true}) ||
		info.Entries[1] != (artifactEntry{Name: "结果 #1%.txt"}) {
		t.Fatal(info)
	}
	req.Path = info.Path + "/" + info.Entries[1].Name
	metadata := workspaceResult[map[string]any](t, server, "file", req)
	if metadata["directory"] != false || metadata["path"] != req.Path || metadata["data"] != nil {
		t.Fatal(metadata)
	}
	req.Inspect, req.ChunkSize = false, 3
	first := workspaceResult[artifactPart](t, server, "file", req)
	req.Offset, req.Version = 3, first.Version
	last := workspaceResult[artifactPart](t, server, "file", req)
	if string(first.Data) != "abc" || string(last.Data) != "def" {
		t.Fatal(first, last)
	}
	req = workspaceRequest{Cwd: cwd, SessionID: "pi-session", Path: "../output/.git/config"}
	if data := workspaceResult[artifactPart](t, server, "file", req).Data; string(data) != "config" {
		t.Fatal(string(data))
	}
	req.Path = dir
	req.Offset = 1
	if page := workspaceResult[artifactInfo](t, server, "file", req); page.Total != 2 || len(page.Entries) != 1 || page.Entries[0].Name != "结果 #1%.txt" {
		t.Fatal(page)
	}
	req.Offset = 0
	req.Path = t.TempDir()
	if empty := workspaceResult[artifactInfo](t, server, "file", req); !empty.Directory || empty.Total != 0 {
		t.Fatal(empty)
	}
}

func TestWorkspaceFile(t *testing.T) {
	cwd := t.TempDir()
	s := workspaceServer(t, cwd)
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 2, 1))); err != nil {
		t.Fatal(err)
	}
	svg := "<svg xmlns=\"http://www.w3.org/2000/svg\"><circle r=\"1\"/></svg>"
	for _, item := range []struct {
		path, mime, contents string
		imageOnly            bool
	}{
		{"output/测试 1.PNG", "image/png", buf.String(), true}, {"diagram.svg", "image/svg+xml", svg, true},
		{"output/no-extension", "image/png", buf.String(), true},
		{"output/报告.txt", "text/plain", "你好", false},
		{"empty", "text/plain", "", false},
		{"report.html", "text/html", "<p>hello</p>", false},
		{"doc.pdf", "application/pdf", "%PDF-1.7", false},
		{"file.zip", "application/octet-stream", "PK\x00\xff", false},
	} {
		workspaceFile(t, cwd, item.path, item.contents)
		got := workspaceResult[struct {
			MimeType string
			Data     []byte
		}](t, s, "file", workspaceRequest{ImageOnly: item.imageOnly, Cwd: cwd, SessionID: "pi-session", Path: item.path})
		if got.MimeType != item.mime || string(got.Data) != item.contents {
			t.Fatal(got)
		}
	}
	outside := t.TempDir()
	workspaceFile(t, outside, "outside.png", buf.String())
	workspaceFile(t, cwd, "text.png", "not an image")
	workspaceFile(t, cwd, "unsafe.svg", "<html></html>")
	workspaceFile(t, cwd, "large.png", buf.String())
	if err := os.Truncate(filepath.Join(cwd, "large.png"), 32<<20); err != nil {
		t.Fatal(err)
	}
	reject := func(dir, sessionID, path string) {
		t.Helper()
		payload, _ := json.Marshal(workspaceRequest{Cwd: dir, SessionID: sessionID, Path: path, ImageOnly: true})
		rec := postJSON(t, s, capri.WorkspaceFilePath, string(payload))
		if rec.Code < 400 || rec.Code >= 500 {
			t.Fatalf("%s: %d", path, rec.Code)
		}
	}
	reject(cwd, "", "diagram.svg")
	reject(outside, "pi-session", "outside.png")
	reject(cwd, "unknown", "diagram.svg")
	for _, path := range []string{"text.png", "report.html", "large.png", "unsafe.svg", "missing.jpg", outside} {
		reject(cwd, "pi-session", path)
	}
	paths := []string{filepath.Join(outside, "outside.png")}
	if os.Symlink(outside, filepath.Join(cwd, "linked")) == nil {
		paths = append(paths, "linked/outside.png")
	}
	for _, path := range paths {
		part := workspaceResult[artifactPart](t, s, "file", workspaceRequest{Cwd: cwd, SessionID: "pi-session", Path: path, ImageOnly: true})
		if !bytes.Equal(part.Data, buf.Bytes()) {
			t.Fatal(path)
		}
	}
}

func TestWorkspaceArtifactResume(t *testing.T) {
	cwd := t.TempDir()
	s := workspaceServer(t, cwd)
	const size = int64(5<<30) + 7
	workspaceFile(t, cwd, "large.bin", "header")
	name := filepath.Join(cwd, "large.bin")
	f, err := os.OpenFile(name, os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt([]byte("last"), size-4); err != nil {
		t.Fatal(err)
	}
	f.Close()
	req := workspaceRequest{SessionID: "pi-session", Cwd: cwd, Path: "large.bin", ChunkSize: 6}
	first := workspaceResult[artifactPart](t, s, "file", req)
	if first.Size != size || string(first.Data) != "header" || first.Version == "" {
		t.Fatal(first)
	}
	req.Offset = size - 4
	req.Version = first.Version
	end := workspaceResult[artifactPart](t, s, "file", req)
	if end.Offset != req.Offset || string(end.Data) != "last" || end.Version != first.Version {
		t.Fatal(end)
	}
	check := func(r workspaceRequest, want int) {
		t.Helper()
		payload, _ := json.Marshal(r)
		rec := postJSON(t, s, capri.WorkspaceFilePath, string(payload))
		if rec.Code != want {
			t.Fatalf("code %d, want %d", rec.Code, want)
		}
	}
	invalid := req
	invalid.Version = ""
	check(invalid, 400)
	invalid = req
	invalid.Offset = -1
	check(invalid, 400)
	invalid.Offset = size + 1
	check(invalid, 400)
	invalid.Offset = 0
	invalid.ChunkSize = maxArtifactChunk + 1
	check(invalid, 400)
	workspaceFile(t, cwd, "large.bin", "replacement")
	check(req, 409)
}
