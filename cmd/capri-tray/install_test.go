package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestWindowsUpdateRestoresFilesOnFailure(t *testing.T) {
	for _, fail := range []string{"", "copy", "launch"} {
		t.Run("fail-"+fail, func(t *testing.T) {
			dir := t.TempDir()
			stage := filepath.Join(dir, ".capri-update-123")
			files := []string{"Capri.exe", "bin/Capri-host.exe", "bin/pi-approval.ts"}
			for _, name := range files {
				for path, version := range map[string]string{dir: "old", filepath.Join(stage, "Capri"): "new"} {
					if fail == "copy" && version == "new" && name == "Capri.exe" {
						continue
					}
					dst := filepath.Join(path, name)
					if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(dst, []byte(version), 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
			err := replaceWindowsFiles(dir, stage, func() error {
				if fail == "launch" {
					return errors.New("launch failed")
				}
				return nil
			})
			if (err == nil) != (fail == "") {
				t.Fatal("unexpected result", err)
			}
			want := "new"
			if fail != "" {
				want = "old"
			}
			for _, name := range files {
				data, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil || string(data) != want {
					t.Fatalf("%s = %s, %v", name, data, err)
				}
			}
		})
	}
}
