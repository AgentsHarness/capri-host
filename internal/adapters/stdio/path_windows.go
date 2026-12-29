package stdio

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/procattr"
	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/registry"
)

func systemLookup(ctx context.Context, name string) (string, string) {
	path := registryPath()
	if name == "" {
		return path, ""
	}
	dir, err := windows.GetSystemDirectory()
	if err != nil {
		return path, ""
	}
	// Restrict where.exe to PATH so a workspace-local file cannot win.
	cmd := exec.CommandContext(ctx, filepath.Join(dir, "where.exe"), "$PATH:"+name)
	cmd.Env = append(os.Environ(), "PATH="+mergedPath(path))
	procattr.HideConsole(cmd)
	output, err := cmd.Output()
	if err != nil {
		return path, ""
	}
	for line := range strings.SplitSeq(string(output), "\n") {
		if bin := executablePath(strings.TrimSuffix(line, "\r")); bin != "" {
			return path, bin
		}
	}
	return path, ""
}

func registryPath() string {
	var paths []string
	for _, source := range []struct {
		root registry.Key
		key  string
	}{
		{registry.LOCAL_MACHINE, "SYSTEM\\CurrentControlSet\\Control\\Session Manager\\Environment"},
		{registry.CURRENT_USER, "Environment"},
	} {
		key, err := registry.OpenKey(source.root, source.key, registry.QUERY_VALUE)
		if err != nil {
			continue
		}
		path, kind, err := key.GetStringValue("Path")
		key.Close()
		if err == nil && kind == registry.EXPAND_SZ {
			path, err = registry.ExpandString(path)
		}
		if err == nil && path != "" {
			paths = append(paths, path)
		}
	}
	return strings.Join(paths, ";")
}
