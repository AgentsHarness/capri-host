//go:build unix

package acp

import (
	"fmt"
	"os"
	"syscall"
)

func rewindIdentity(file *os.File) (string, uint64, error) {
	info, err := file.Stat()
	if err != nil {
		return "", 0, err
	}
	stat := info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%d:%d", stat.Dev, stat.Ino), uint64(stat.Nlink), nil
}
