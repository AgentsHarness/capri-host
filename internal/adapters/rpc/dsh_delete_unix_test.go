//go:build unix

package rpc

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestDeleteDSHFileGenerations(t *testing.T) {
	home := t.TempDir()
	d := &Driver{Kind: "dsh", Bin: "fixture", Env: []string{"DSH_HOME=" + home}}
	source := d.discovered("main", home, "", "", 0, 0).HistorySource
	dir := filepath.Join(home, "sessions", "project", "main")
	old := filepath.Join(dir, "session.jsonl")
	path := filepath.Join(dir, "session.v4.jsonl.zstd")
	cache := filepath.Join(home, dshCachePath("main"))
	other := filepath.Join(filepath.Dir(dir), "other", "session.jsonl")
	header := fmt.Sprintf("{\"type\":\"session\",\"id\":\"main\",\"cwd\":%q}\n", home)
	archiveFile(t, old, []byte(header))
	archiveFile(t, path, compressedFixture(t, header))
	archiveFile(t, cache, []byte("cache"))
	archiveFile(t, other, []byte("keep"))
	if !d.Info().Capabilities[capri.NativeDelete] {
		t.Fatal("missing delete capability")
	}
	reject := func() error { t.Fatal("unsafe file reached native removal"); return nil }
	if err := removeDSHFiles(home, source, old, reject); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal(err)
	}
	lock, err := os.OpenFile(filepath.Join(dir, "session.lock"), os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if err := removeDSHFiles(home, source, path, reject); !errors.Is(err, protocol.ErrSessionInUse) {
		t.Fatal(err)
	}
	lock.Close()
	fail := errors.New("registry failure")
	if err := removeDSHFiles(home, source, path, func() error { return fail }); !errors.Is(err, fail) {
		t.Fatal(err)
	}
	for _, file := range []string{old, path, cache} {
		if _, err := os.Stat(file); err != nil {
			t.Fatal(err)
		}
	}
	if err := removeDSHFiles(home, source, path, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{dir, cache} {
		if _, err := os.Stat(file); !os.IsNotExist(err) {
			t.Fatal("still on disk", file, err)
		}
	}
	if data, err := os.ReadFile(other); err != nil || string(data) != "keep" {
		t.Fatal("unrelated session changed", err)
	}
	archiveFile(t, filepath.Join(home, dshDB), nil)
	if d.Info().Capabilities[capri.NativeDelete] || !errors.Is(d.ChangeArchive(t.Context(), source, capri.DeleteArchivedSession), protocol.ErrUnsupported) {
		t.Fatal("shared storage allowed deletion")
	}
}
