package stdio

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sync/atomic"
	"time"
)

// LaunchPath overrides a driver's startup binary for subsequent processes.
// A driver copied by value shares the same selection with its session handlers.
type LaunchPath struct {
	override atomic.Pointer[string]
}

func (p *LaunchPath) SetExecutable(path string) bool {
	if p == nil || path == "" {
		return false
	}
	p.override.Store(&path)
	return true
}

func (p *LaunchPath) PathOr(initial string) string {
	if p != nil {
		if path := p.override.Load(); path != nil {
			return *path
		}
	}
	return initial
}

var refreshedPath atomic.Pointer[string]

func RefreshPath(ctx context.Context) {
	Probe(ctx, "")
}

// Probe refreshes PATH and asks the platform to resolve a built-in command.
// An empty name only refreshes PATH for bulk discovery.
func Probe(ctx context.Context, name string) string {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	path, bin := systemLookup(ctx, name)
	if path != "" {
		refreshedPath.Store(&path)
	}
	return bin
}

func executablePath(candidate string) string {
	if !filepath.IsAbs(candidate) {
		return ""
	}
	return Find(candidate)
}

func searchPath() string {
	if extra := refreshedPath.Load(); extra != nil {
		return mergedPath(*extra)
	}
	return os.Getenv("PATH")
}

func mergedPath(extra string) string {
	path := os.Getenv("PATH")
	if extra != "" && extra != path {
		return extra + string(os.PathListSeparator) + path
	}
	return path
}

func Find(bin string) string {
	if bin == "" {
		return ""
	}
	if filepath.Base(bin) != bin {
		if path, err := exec.LookPath(bin); err == nil {
			return path
		}
		return ""
	}
	find := func(dirs []string) string {
		for _, dir := range dirs {
			if !filepath.IsAbs(dir) {
				continue
			}
			if path, err := exec.LookPath(filepath.Join(dir, bin)); err == nil {
				return path
			}
		}
		return ""
	}
	if path := find(filepath.SplitList(searchPath())); path != "" {
		return path
	}
	return find(fallbackDirs(bin))
}

func fallbackDirs(bin string) []string {
	home, _ := os.UserHomeDir()
	volta := cmp.Or(os.Getenv("VOLTA_HOME"), filepath.Join(home, ".volta"))
	dirs := []string{
		os.Getenv("NVM_BIN"), os.Getenv("NVM_SYMLINK"), filepath.Join(volta, "bin"), os.Getenv("PNPM_HOME"),
		filepath.Join(home, ".asdf", "shims"), filepath.Join(home, ".local", "share", "mise", "shims"),
		filepath.Join(home, ".local", "bin"), filepath.Join(home, ".npm-global", "bin"), filepath.Join(home, ".bun", "bin"),
	}
	if bin == "grok" || bin == "grok.exe" {
		dirs = append(dirs, filepath.Join(home, ".grok", "bin"))
	}
	if runtime.GOOS == "windows" {
		dirs = append(dirs, filepath.Join(os.Getenv("APPDATA"), "npm"),
			filepath.Join(os.Getenv("LOCALAPPDATA"), "Volta", "bin"), filepath.Join(os.Getenv("ProgramFiles"), "nodejs"))
	} else {
		dirs = append(dirs, filepath.Join(home, ".local", "share", "pnpm"), filepath.Join(home, "Library", "pnpm"),
			"/opt/homebrew/bin", "/home/linuxbrew/.linuxbrew/bin", "/usr/local/bin")
	}
	nvm := cmp.Or(os.Getenv("NVM_DIR"), filepath.Join(home, ".nvm"))
	if !filepath.IsAbs(nvm) {
		return dirs
	}
	root := filepath.Join(nvm, "versions", "node")
	versions, _ := os.ReadDir(root)
	parts := func(name string) []int {
		numbers := make([]int, 3)
		fmt.Sscanf(name, "v%d.%d.%d", &numbers[0], &numbers[1], &numbers[2])
		return numbers
	}
	slices.SortStableFunc(versions, func(left, right os.DirEntry) int {
		return slices.Compare(parts(right.Name()), parts(left.Name()))
	})
	for _, version := range versions {
		dirs = append(dirs, filepath.Join(root, version.Name(), "bin"))
	}
	return dirs
}
