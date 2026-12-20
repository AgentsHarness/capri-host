package update

import (
	"archive/zip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// Stage on the installation volume so switching versions only needs renames.
func unpack(archive, parent, platform string) (string, error) {
	z, err := zip.OpenReader(archive)
	if err != nil {
		return "", err
	}
	defer z.Close()
	dir, err := os.MkdirTemp(parent, ".capri-update-")
	if err != nil {
		return "", err
	}
	if err := extract(z.File, dir, platform); err != nil {
		os.RemoveAll(dir)
		return "", err
	}
	return dir, nil
}

func extract(files []*zip.File, dir, platform string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	prefix := "Capri.app/"
	required := []string{"Contents/MacOS/Capri", "Contents/MacOS/Capri-host", "Contents/Info.plist", "Contents/Resources/pi-approval.ts"}
	if platform == "windows" {
		prefix = "Capri/"
		required = []string{"Capri.exe", "bin/Capri-host.exe", "bin/pi-approval.ts"}
	}
	remaining := int64(512 << 20)
	for _, f := range files {
		if f.FileInfo().IsDir() {
			continue
		}
		name := f.Name
		if !strings.HasPrefix(name, prefix) || !fs.ValidPath(name) || strings.ContainsAny(name, "\\:") || !f.Mode().IsRegular() {
			return fmt.Errorf("更新包包含无效文件 %q", name)
		}
		if f.UncompressedSize64 > uint64(remaining) {
			return errors.New("解压后的更新包过大")
		}
		remaining -= int64(f.UncompressedSize64)
		if err := root.MkdirAll(filepath.Dir(name), 0755); err != nil {
			return err
		}
		if err := extractFile(root, f); err != nil {
			return err
		}
	}
	for _, name := range required {
		info, err := root.Stat(prefix + name)
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			return fmt.Errorf("更新包缺少 %s", name)
		}
	}
	return nil
}

func extractFile(root *os.Root, f *zip.File) error {
	src, err := f.Open()
	if err != nil {
		return err
	}
	defer src.Close()
	mode := os.FileMode(0644)
	if strings.HasPrefix(f.Name, "Capri.app/Contents/MacOS/") {
		mode = 0755
	}
	dst, err := root.OpenFile(f.Name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(dst, src)
	return errors.Join(copyErr, dst.Close())
}
