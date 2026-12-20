package update

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReleaseSelectionAndIntegrity(t *testing.T) {
	raw := fmt.Sprintf(`{"tag_name":"v1.10.0","assets":[
        {"name":"Capri-host-v1.10.0-darwin-arm64.zip"},
        {"name":"Capri-v1.10.0-windows-arm64.zip","size":3,"digest":"sha256:%x"}
    ]}`, sha256.Sum256([]byte("zip")))
	var r release
	if err := json.Unmarshal([]byte(raw), &r); err != nil {
		t.Fatal(err)
	}
	p, err := r.selectPackage("v1.9.9", "windows-arm64")
	if err != nil || p.Version != r.Tag {
		t.Fatal(p, err)
	}
	for _, body := range []string{"zip", "bad", "zi", "zip!"} {
		err := p.verify(io.Discard, strings.NewReader(body))
		if (err == nil) != (body == "zip") {
			t.Fatalf("verify(%q): %v", body, err)
		}
	}
	for _, current := range []string{"v1.10.0", "v2.0.0"} {
		got, err := r.selectPackage(current, "windows-arm64")
		if err != nil || got.Version != "" {
			t.Fatalf("unexpected upgrade from %s: %+v, %v", current, got, err)
		}
	}
	if _, err := r.selectPackage("v1.0.0", "windows-amd64"); err == nil {
		t.Fatal("wrong architecture")
	}
	r.Assets[1].Digest = ""
	if _, err := r.selectPackage("v1.0.0", "windows-arm64"); err == nil {
		t.Fatal("missing digest")
	}
}

func TestUnpackValidatesLayout(t *testing.T) {
	for _, last := range []string{"Capri/Capri.exe", "Capri/../Capri.exe", "Capri/wrong.exe"} {
		dir := t.TempDir()
		file, err := os.Create(filepath.Join(dir, "test.zip"))
		if err != nil {
			t.Fatal(err)
		}
		z := zip.NewWriter(file)
		for _, name := range []string{"Capri/bin/Capri-host.exe", "Capri/bin/pi-approval.ts", last} {
			w, err := z.Create(name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(w, "test"); err != nil {
				t.Fatal(err)
			}
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		_, err = unpack(file.Name(), dir, "windows")
		if (err == nil) != (last == "Capri/Capri.exe") {
			t.Fatalf("%q: %v", last, err)
		}
	}
}
