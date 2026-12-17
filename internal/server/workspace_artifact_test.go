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
	for _, path := range []string{"../outside.png", filepath.Join(outside, "outside.png"), ".git/objects/p.png", "text.png", "report.html", "large.png", "unsafe.svg", "missing.jpg"} {
		reject(cwd, "pi-session", path)
	}
	if os.Symlink(outside, filepath.Join(cwd, "linked")) == nil {
		reject(cwd, "pi-session", "linked/outside.png")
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
