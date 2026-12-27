package update

import (
	"unsafe"

	"golang.org/x/sys/windows"

	"github.com/AgentsHarness/capri-host/internal/config"
)

func proxyConfig() config.Config {
	cfg := config.Load()
	if cfg.Proxy != "" {
		return cfg
	}

	// WINHTTP_CURRENT_USER_IE_PROXY_CONFIG describes the active connection.
	var settings struct {
		autoDetect    uint32
		autoConfigURL *uint16
		proxy         *uint16
		bypass        *uint16
	}
	getSettings := windows.NewLazySystemDLL("winhttp.dll").NewProc("WinHttpGetIEProxyConfigForCurrentUser")
	if err := getSettings.Find(); err != nil {
		return cfg
	}
	ok, _, _ := getSettings.Call(uintptr(unsafe.Pointer(&settings)))
	if ok == 0 {
		return cfg
	}
	// WinHTTP allocates each non-null string with GlobalAlloc.
	free := windows.NewLazySystemDLL("kernel32.dll").NewProc("GlobalFree")
	for _, ptr := range []*uint16{settings.autoConfigURL, settings.proxy, settings.bypass} {
		if ptr != nil {
			defer free.Call(uintptr(unsafe.Pointer(ptr)))
		}
	}
	return withWindowsProxy(cfg, windows.UTF16PtrToString(settings.proxy), windows.UTF16PtrToString(settings.bypass))
}
