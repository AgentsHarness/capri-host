package stdio

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestFindNodeBins(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	for _, key := range []string{"NVM_DIR", "NVM_BIN", "NVM_SYMLINK", "VOLTA_HOME", "PNPM_HOME"} {
		t.Setenv(key, "")
	}
	command := "capri-test-agent"
	install := func(dir string) string {
		t.Helper()
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, command)
		if runtime.GOOS == "windows" {
			path += ".exe"
		}
		if err := os.WriteFile(path, nil, 0755); err != nil {
			t.Fatal(err)
		}
		return path
	}
	check := func(want string) {
		t.Helper()
		if got := Find(command); got != want {
			t.Fatalf("found %q, want %q", got, want)
		}
	}
	pathDir := filepath.Join(home, "custom path")
	t.Setenv("PATH", pathDir)
	check("")
	root := filepath.Join(home, ".nvm", "versions", "node")
	install(filepath.Join(root, "v22.9.0", "bin"))
	check(install(filepath.Join(root, "v22.10.0", "bin")))
	check(install(filepath.Join(home, ".volta", "bin")))
	active := filepath.Join(home, "active")
	t.Setenv("NVM_BIN", active)
	check(install(active))
	check(install(pathDir))
	if Find(filepath.Join(home, "missing", command)) != "" {
		t.Fatal("explicit missing path used a different installation")
	}
}

func TestFindRefreshedPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a POSIX shell fixture")
	}
	previous := refreshedPath.Load()
	t.Cleanup(func() { refreshedPath.Store(previous) })
	dir := t.TempDir()
	shell := filepath.Join(dir, "shell")
	t.Setenv("SHELL", shell)
	t.Setenv("PATH", t.TempDir())
	t.Setenv("TEST_PATH", dir)
	for name, body := range map[string]string{
		"shell":          "#!/bin/sh\necho startup\necho CAPRI_PATH=$TEST_PATH\n",
		"capri-new-tool": "#!/bin/sh\nexit 1\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0755); err != nil {
			t.Fatal(err)
		}
	}
	if Find("capri-new-tool") != "" {
		t.Fatal("unexpected PATH before refresh")
	}
	RefreshPath(t.Context())
	if got := Find("capri-new-tool"); got != filepath.Join(dir, "capri-new-tool") {
		t.Fatalf("refreshed path = %q", got)
	}
}

func TestProbeUsesShellResolutionAndRefreshesPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a POSIX shell fixture")
	}
	previous := refreshedPath.Load()
	t.Cleanup(func() { refreshedPath.Store(previous) })
	dir := t.TempDir()
	shell := filepath.Join(dir, "shell")
	bin := filepath.Join(t.TempDir(), "selected agent")
	// The shell has a cached command outside PATH and prints a startup banner.
	const script = `#!/bin/sh
printf 'welcome'
export PATH="$TEST_PATH"
exec /bin/sh -c "$2"
`
	const which = `#!/bin/sh
if [ "$1" = 'codex' ]; then
    printf '%s\n' "$TEST_BIN"
else
    printf 'alias %s=some-command\n' "$1"
fi
`
	if err := os.WriteFile(shell, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "which"), []byte(which), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bin, nil, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SHELL", shell)
	t.Setenv("TEST_PATH", dir)
	t.Setenv("TEST_BIN", bin)
	if got := Probe(t.Context(), "codex"); got != bin {
		t.Fatalf("which returned %q, want %q", got, bin)
	}
	if got := Find("which"); got != filepath.Join(dir, "which") {
		t.Fatalf("shell PATH was lost after startup banner: %q", got)
	}
	if got := Probe(t.Context(), "pi"); got != "" {
		t.Fatalf("accepted alias as an executable: %q", got)
	}
}

func TestProbeWindowsPrefersPathOverWorkingDirectory(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("requires where.exe")
	}
	previous := refreshedPath.Load()
	t.Cleanup(func() { refreshedPath.Store(previous) })
	work, binDir := t.TempDir(), t.TempDir()
	t.Chdir(work)
	t.Setenv("PATH", binDir)
	t.Setenv("PATHEXT", ".EXE;.CMD")
	const name = "capri-test-command"
	for _, dir := range []string{work, binDir} {
		if err := os.WriteFile(filepath.Join(dir, name+".cmd"), nil, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if got := Probe(t.Context(), name); !strings.EqualFold(got, filepath.Join(binDir, name+".cmd")) {
		t.Fatalf("unexpected where.exe result %q", got)
	}
}
