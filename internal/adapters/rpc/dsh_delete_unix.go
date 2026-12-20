//go:build unix

package rpc

import (
	"context"
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Shared SQLite segments can belong to more than one conversation.
func (d *Driver) supportsDSHDelete() bool {
	home, err := d.archiveHome()
	if err != nil {
		return false
	}
	_, err = os.Lstat(filepath.Join(home, dshDB))
	return os.IsNotExist(err)
}

func (d *Driver) deleteArchivedDSH(ctx context.Context, source protocol.HistorySource) error {
	if !d.supportsDSHDelete() {
		return protocol.ErrUnsupported
	}
	home, err := d.archiveHome()
	if err != nil {
		return err
	}
	return d.withCatalog(ctx, func(client *stdio.Client) error {
		d.mu.RLock()
		busy := d.peers[source.NativeID] != nil || d.scheduler.targets[source.NativeID]
		d.mu.RUnlock()
		if busy {
			return protocol.ErrBusy
		}
		params := object{"sessionId": source.NativeID}
		result, err := call(client, ctx, "_capri/checkDelete", params)
		if err != nil {
			return err
		}
		if result["sessionId"] != source.NativeID {
			return protocol.ErrConflict
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return removeDSHFiles(home, source, stdio.Text(result["path"]), func() error {
			// Finish the registry write even if the browser disconnects. A lost
			// response must not race a rollback against a still-running write.
			commit, cancel := context.WithTimeout(context.WithoutCancel(ctx), 18*time.Second)
			defer cancel()
			reply, err := call(client, commit, "_capri/finishDelete", params)
			if err != nil {
				return err
			}
			if reply["sessionId"] != source.NativeID || reply["archived"] != false {
				return protocol.ErrConflict
			}
			return nil
		})
	})
}

// Use DSH's own writer lock. Move the whole directory out of discovery
// before clearing archive membership, including any pre-migration logs.
func removeDSHFiles(home string, source protocol.HistorySource, nativePath string, finish func() error) error {
	root, err := os.OpenRoot(home)
	if err != nil {
		return err
	}
	defer root.Close()
	path, err := filepath.Rel(home, nativePath)
	if err != nil || !filepath.IsLocal(path) {
		return protocol.ErrConflict
	}
	dir := filepath.Dir(path)
	bucket := filepath.Dir(dir)
	if filepath.Dir(bucket) != "sessions" || filepath.Base(bucket) == ".segments" || filepath.Base(dir) != dshSegment(source.NativeID) {
		return protocol.ErrConflict
	}
	for _, folder := range []string{"sessions", bucket, dir} {
		if info, err := root.Lstat(folder); err != nil || !info.IsDir() {
			return protocol.ErrConflict
		}
	}
	lockName := filepath.Join(dir, "session.lock")
	lock, err := root.OpenFile(lockName, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return protocol.ErrSessionInUse
		}
		return err
	}
	held, err := lock.Stat()
	if err != nil {
		return err
	}
	if info, err := root.Lstat(lockName); err != nil || !info.Mode().IsRegular() || !os.SameFile(held, info) {
		return protocol.ErrConflict
	}
	log, err := dshFile(root, dir)
	if err != nil || log.path != path || !log.visible() || log.ID != source.NativeID || !protocol.SameWorkspace(log.Cwd, source.Cwd) {
		return protocol.ErrConflict
	}
	entries, err := fs.ReadDir(root.FS(), filepath.ToSlash(dir))
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() || entry.Name() != "session.lock" && !dshLogName.MatchString(entry.Name()) {
			return protocol.ErrConflict
		}
	}
	cache := dshCachePath(source.NativeID)
	for folder := filepath.Dir(cache); folder != "."; folder = filepath.Dir(folder) {
		info, err := root.Lstat(folder)
		if !os.IsNotExist(err) && (err != nil || !info.IsDir()) {
			return protocol.ErrConflict
		}
	}
	info, err := root.Lstat(cache)
	hasCache := err == nil
	if hasCache && !info.Mode().IsRegular() {
		return protocol.ErrConflict
	}
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	parked := ".capri-delete-" + rand.Text()
	if err := root.Rename(dir, parked); err != nil {
		return err
	}
	parkedCache := filepath.Join(parked, "projection.json")
	if hasCache {
		if err := root.Rename(cache, parkedCache); err != nil {
			return errors.Join(err, root.Rename(parked, dir))
		}
	}
	if err := finish(); err != nil {
		if hasCache {
			err = errors.Join(err, root.Rename(parkedCache, cache))
		}
		return errors.Join(err, root.Rename(parked, dir))
	}
	return root.RemoveAll(parked)
}
