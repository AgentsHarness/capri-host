package rpc

import (
	"context"
	"os"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

const agyWatchInterval = 2 * time.Second

type agyFileStamp struct {
	exists bool
	size   int64
	mod    int64
}

type agyDBStamp struct {
	db  agyFileStamp
	wal agyFileStamp
}

type agyRowStamp struct {
	updated int64
	title   string
	preview string
	cwd     string
	extra   string
}

func readAGYFileStamp(path string) agyFileStamp {
	info, err := os.Stat(path)
	if err != nil {
		return agyFileStamp{}
	}
	return agyFileStamp{exists: true, size: info.Size(), mod: info.ModTime().UnixNano()}
}

func (d *Driver) agyArchiveChanges() <-chan string {
	return d.agyArchiveChan()
}

func (d *Driver) agyArchiveChan() chan string {
	d.agyArchiveMu.Lock()
	defer d.agyArchiveMu.Unlock()
	if d.agyArchiveCh == nil {
		d.agyArchiveCh = make(chan string, 64)
	}
	return d.agyArchiveCh
}

func (d *Driver) agyArchiveSession(ctx context.Context, id string) (protocol.DiscoveredSession, error) {
	var empty protocol.DiscoveredSession
	if d.archiveClosed.Load() {
		return empty, context.Canceled
	}
	if id == "" {
		return empty, protocol.ErrInvalid
	}
	path, err := d.agySummaryPath()
	if err != nil {
		return empty, err
	}
	db, err := archiveDB(path)
	if err != nil {
		return empty, err
	}
	defer db.Close()
	rows, err := d.queryAGYRows(ctx, db, id)
	if err != nil {
		return empty, err
	}
	if len(rows) != 1 || rows[0].source.NativeID != id {
		return empty, protocol.ErrNotFound
	}
	return rows[0].source, nil
}

func (d *Driver) agySnapshot(ctx context.Context, path string) (map[string]agyRowStamp, error) {
	db, err := archiveDB(path)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := d.queryAGYRows(ctx, db, "")
	if err != nil {
		return nil, err
	}
	snap := make(map[string]agyRowStamp, len(rows))
	for _, row := range rows {
		extra := ""
		if row.source.Roots != nil {
			extra = strings.Join(row.source.Roots.AdditionalDirectories, "\x00")
		}
		snap[row.source.NativeID] = agyRowStamp{
			updated: row.source.Updated,
			title:   row.source.Title,
			preview: row.preview,
			cwd:     row.source.Cwd,
			extra:   extra,
		}
	}
	return snap, nil
}

func (d *Driver) watchAGYArchive(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = agyWatchInterval
	}
	changes := d.agyArchiveChan()
	path, err := d.agySummaryPath()
	if err != nil {
		return
	}
	var lastFile agyDBStamp
	var baseline map[string]agyRowStamp
	step := func() {
		stamp := agyDBStamp{
			db:  readAGYFileStamp(path),
			wal: readAGYFileStamp(path + "-wal"),
		}
		if !stamp.db.exists && !stamp.wal.exists {
			if baseline == nil {
				baseline = map[string]agyRowStamp{}
			}
			return
		}
		if baseline != nil && stamp == lastFile {
			return
		}
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		snap, err := d.agySnapshot(readCtx, path)
		cancel()
		if err != nil {
			return
		}
		lastFile = stamp
		if baseline == nil {
			baseline = snap
			return
		}
		for id, next := range snap {
			if prev, ok := baseline[id]; ok && prev == next {
				continue
			}
			select {
			case changes <- id:
			default:
			}
		}
		baseline = snap
	}
	step()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if d.archiveClosed.Load() {
				return
			}
			step()
		}
	}
}
