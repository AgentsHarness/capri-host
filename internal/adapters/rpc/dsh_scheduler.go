package rpc

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
)

// One DSH process owns the native scheduler across its entire session pool.
// These fields share Driver.mu with the peer map and connection identity.
type dshScheduler struct {
	active    bool
	targets   map[string]bool
	changed   chan struct{}
	committed chan string
}

func (d *Driver) scheduleState(client *stdio.Client, params object) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.client != client {
		return
	}
	s := &d.scheduler
	if id := stdio.Text(params["committed"]); id != "" {
		// Keep the ACP reader nonblocking. Regular catalog scans also pick
		// up writes when the Host has no watcher or the queue is full.
		select {
		case s.committed <- id:
		default:
		}
	}
	s.targets = make(map[string]bool)
	for _, raw := range stdio.List(params["targets"]) {
		if id := stdio.Text(raw); id != "" {
			s.targets[id] = true
		}
	}
	for id, p := range d.peers {
		p.scheduled.Store(s.targets[id])
	}
	active := params["active"] == true
	if s.active == active {
		return
	}
	s.active = active
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

// Called with start held, so another operation cannot acquire the client
// between the final ownership check and Close.
func (d *Driver) unused() bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.peers) == 0 && !(d.scheduler.changed != nil && d.scheduler.active)
}

// This read only decides whether to start DSH. The native schedule service
// owns all timing, delivery, recovery and writes to the storage domain.
func (d *Driver) scheduledOnDisk() bool {
	home, err := d.archiveHome()
	if err != nil {
		return false
	}
	file, err := os.Open(filepath.Join(home, "storages", "schedule.json"))
	if err != nil {
		return false
	}
	defer file.Close()
	var domain struct {
		Unit   struct{ Name string }
		Tables struct {
			Tasks map[string]struct{ Status string }
		}
	}
	if json.NewDecoder(file).Decode(&domain) != nil || domain.Unit.Name != "schedule" {
		return false
	}
	for _, task := range domain.Tables.Tasks {
		if task.Status == "active" || task.Status == "" {
			return true
		}
	}
	return false
}

func (d *Driver) startScheduler(ctx context.Context) error {
	d.start.Lock()
	defer d.start.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	client, err := d.connect(ctx)
	if err != nil {
		return err
	}
	_, err = call(client, ctx, "_capri/startScheduler", object{})
	return err
}

// Startup and last-session close share the same process. A scheduled turn
// can wake a cold session without keeping every conversation attached.
func (d *Driver) RunBackground(ctx context.Context) {
	if d.Kind == "agy" {
		d.watchAGYArchive(ctx, 0)
		return
	}
	if d.Kind != "dsh" {
		return
	}
	changes := make(chan struct{}, 1)
	d.mu.Lock()
	d.scheduler.changed = changes
	d.mu.Unlock()
	defer func() {
		d.start.Lock()
		defer d.start.Unlock()
		d.mu.Lock()
		d.scheduler.changed = nil
		d.mu.Unlock()
		if d.client != nil && d.unused() {
			d.client.Close()
		}
	}()
	restore := true
	retry := time.Second
	for ctx.Err() == nil {
		var failed bool
		if restore && d.scheduledOnDisk() {
			if err := d.startScheduler(ctx); err != nil && ctx.Err() == nil {
				log.Printf("DSH 日程启动失败: %v", err)
				failed = true
			}
		}
		d.start.Lock()
		var done <-chan struct{}
		if d.client != nil {
			if d.unused() {
				d.client.Close()
			} else {
				done = d.client.Done()
			}
		}
		d.start.Unlock()
		// A failed spawn has no Done channel. Back off in the same way as
		// after a crash so a transient failure never loses future reminders.
		if !failed {
			select {
			case <-ctx.Done():
				return
			case <-changes:
				restore = false
				retry = time.Second
				continue
			case <-done:
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(retry):
			retry = min(retry*2, time.Minute)
			restore = true
		}
	}
}
