package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

func validStage(dir, stage string) bool {
	return filepath.Dir(stage) == dir && strings.HasPrefix(filepath.Base(stage), ".capri-update-")
}

// Replace only the files shipped in the Windows zip. Users may have extracted
// it into an existing folder. The helper itself is running from stage.
func replaceWindowsFiles(dir, stage string, launch func() error) (err error) {
	files := []string{"bin/Capri-host.exe", "bin/pi-approval.ts", "Capri.exe"}
	backup := filepath.Join(stage, "backup")
	if err := os.Mkdir(backup, 0700); err != nil {
		return err
	}
	if err := os.Mkdir(filepath.Join(backup, "bin"), 0700); err != nil {
		return err
	}
	for _, name := range files {
		dst := filepath.Join(dir, name)
		old := filepath.Join(backup, name)
		if err := os.Rename(dst, old); err != nil {
			return err
		}
		defer func() {
			if err != nil {
				err = errors.Join(err, os.Rename(old, dst))
			}
		}()
		if err := copyUpdate(filepath.Join(stage, "Capri", name), dst); err != nil {
			return err
		}
	}
	return launch()
}

func copyUpdate(src, dst string) error {
	from, err := os.Open(src)
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0755)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(to, from)
	return errors.Join(copyErr, to.Close())
}
