package grok

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/procattr"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Both Grok service commands run in the foreground. The Host owns only the
// children it launched. Native list/status/stop can also see external ones.
type cliServices struct {
	mu      sync.Mutex
	running sync.WaitGroup
	closed  bool
	active  map[string]*exec.Cmd
}

func (d *Driver) startService(ctx context.Context, action, cwd string, args []string) (map[string]any, error) {
	if action == "startWorker" {
		args = append(args, "--worker-dir", cwd)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	group := &d.services
	group.mu.Lock()
	if group.closed || group.active[action] != nil {
		group.mu.Unlock()
		return nil, protocol.ErrBusy
	}
	cmd := exec.Command(d.bin, args...)
	cmd.Dir = cwd
	cmd.Env = append(cmd.Environ(), d.env...)
	procattr.HideConsole(cmd)
	if err := cmd.Start(); err != nil {
		group.mu.Unlock()
		return nil, err
	}
	if group.active == nil {
		group.active = make(map[string]*exec.Cmd)
	}
	group.active[action] = cmd
	group.running.Add(1)
	group.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		defer group.running.Done()
		err := cmd.Wait()
		group.mu.Lock()
		delete(group.active, action)
		group.mu.Unlock()
		done <- err
	}()
	// Catch a bad configuration or a conflicting socket before displaying a
	// process ID. Registration is reported only by the native status command.
	select {
	case err := <-done:
		if err != nil {
			return nil, fmt.Errorf("Grok 服务启动失败，请检查本机服务配置和现有 Leader: %w", err)
		}
		return nil, errors.New("Grok 服务已退出")
	case <-ctx.Done():
		_ = cmd.Process.Kill()
		return nil, ctx.Err()
	case <-time.After(400 * time.Millisecond):
		return map[string]any{"ok": true, "result": map[string]any{"pid": cmd.Process.Pid, "cwd": cmd.Dir, "running": true}}, nil
	}
}

func (d *Driver) Shutdown() {
	group := &d.services
	group.mu.Lock()
	group.closed = true
	for _, cmd := range group.active {
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			_ = cmd.Process.Kill()
		}
	}
	group.mu.Unlock()
	if d.Bridge != nil {
		d.Bridge.Shutdown()
	}
	// Allow a worker to release its claims before terminating it. Bound the
	// wait if a CLI ignores the signal or the platform lacks Ctrl+C support.
	timer := time.AfterFunc(2*time.Second, func() {
		group.mu.Lock()
		defer group.mu.Unlock()
		for _, cmd := range group.active {
			_ = cmd.Process.Kill()
		}
	})
	group.running.Wait()
	timer.Stop()
}
