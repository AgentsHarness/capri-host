package acp

import (
	"fmt"
	"os"
	"runtime"

	"golang.org/x/sys/windows"
)

func rewindIdentity(file *os.File) (string, uint64, error) {
	var info windows.ByHandleFileInformation
	err := windows.GetFileInformationByHandle(windows.Handle(file.Fd()), &info)
	runtime.KeepAlive(file)
	return fmt.Sprintf("%d:%d:%d", info.VolumeSerialNumber, info.FileIndexHigh, info.FileIndexLow), uint64(info.NumberOfLinks), err
}
