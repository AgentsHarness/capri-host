package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"

	"github.com/ncruces/zenity"
	"golang.org/x/sys/windows"
)

func waitForExit(pid string) error {
	id, err := strconv.ParseUint(pid, 10, 32)
	if err != nil {
		return err
	}
	handle, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(id))
	if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
		return nil // already exited
	}
	if err != nil {
		return err
	}
	defer windows.CloseHandle(handle)
	result, err := windows.WaitForSingleObject(handle, 20000)
	if err != nil {
		return err
	}
	if result != windows.WAIT_OBJECT_0 {
		return errors.New("等待旧版 Capri 退出超时")
	}
	return nil
}

func startAfterUpdate(defaultStart bool) bool {
	if len(os.Args) == 5 && os.Args[1] == "--after-update" {
		return os.Args[3] == "true"
	}
	return defaultStart
}

// The staged tray must run before the singleton check. After it exits, the
// installed copy can remove the staging folder, including the helper itself.
func finishUpdate() bool {
	exe, err := os.Executable()
	if err != nil {
		return false
	}
	dir := filepath.Dir(exe)
	if len(os.Args) == 5 && os.Args[1] == "--after-update" {
		stage := filepath.Join(dir, os.Args[4])
		if os.Args[4] == filepath.Base(stage) && validStage(dir, stage) && waitForExit(os.Args[2]) == nil {
			if err := os.RemoveAll(stage); err != nil {
				logf("清理更新目录失败: %v", err)
			}
		}
		return false
	}
	if len(os.Args) != 4 || os.Args[1] != "--apply-update" {
		return false
	}
	stage := dir
	target := filepath.Dir(stage)
	if !validStage(target, stage) {
		return true
	}
	if err := waitForExit(os.Args[2]); err != nil {
		_ = zenity.Error(err.Error(), zenity.Title("Capri 更新失败"))
		return true
	}
	launch := func(cleanup string) error {
		cmd := exec.Command(filepath.Join(target, "Capri.exe"), "--after-update", strconv.Itoa(os.Getpid()), os.Args[3], cleanup)
		cmd.Dir = target
		return cmd.Start()
	}
	if err := replaceWindowsFiles(target, stage, func() error { return launch(filepath.Base(stage)) }); err != nil {
		// Preserve the backups if even one file could not be restored.
		err = errors.Join(err, launch(""))
		logf("安装更新失败: %v", err)
		_ = zenity.Error(fmt.Sprintf("安装更新失败：%v\n更新目录：%s", err, stage), zenity.Title("Capri"))
	}
	return true
}
