package rpc

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

const (
	agyProbeTimeout  = 5 * time.Second
	agyProbeMaxTasks = 4096
)

var _ protocol.TaskProber = (*Driver)(nil)

type agyLogHolder struct {
	PID     int
	Command string
}

// Injectable for deterministic, cross-platform unit tests.
var agyProbeOpenLogs = defaultAGYProbeOpenLogs

func agyCanonPath(p string) string {
	if r, err := filepath.EvalSymlinks(p); err == nil {
		return r
	}
	return filepath.Clean(p)
}

func splitAGYLsofLine(line string) (command, pid, name string, ok bool) {
	s := strings.TrimRight(line, "\r")
	var fields [8]string
	i := 0
	for col := range 8 {
		for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i >= len(s) {
			return "", "", "", false
		}
		start := i
		for i < len(s) && s[i] != ' ' && s[i] != '\t' {
			i++
		}
		fields[col] = s[start:i]
	}
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	if i >= len(s) {
		return "", "", "", false
	}
	return fields[0], fields[1], s[i:], true
}

func parseAGYLsofOutput(out string) map[string]agyLogHolder {
	holders := map[string]agyLogHolder{}
	for line := range strings.SplitSeq(out, "\n") {
		command, pidStr, name, ok := splitAGYLsofLine(line)
		if !ok || command == "COMMAND" {
			continue
		}
		pid, err := strconv.Atoi(pidStr)
		if err != nil || pid <= 0 {
			continue
		}
		path := agyCanonPath(name)
		if _, seen := holders[path]; seen {
			continue
		}
		holders[path] = agyLogHolder{PID: pid, Command: command}
	}
	return holders
}

func defaultAGYProbeOpenLogs(ctx context.Context, paths []string) (map[string]agyLogHolder, error) {
	if runtime.GOOS == "windows" {
		return nil, protocol.ErrUnsupported
	}
	open := make(map[string]agyLogHolder, len(paths))
	if len(paths) == 0 {
		return open, nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, agyProbeTimeout)
	defer cancel()

	canonPaths := make([]string, len(paths))
	for i, p := range paths {
		canonPaths[i] = agyCanonPath(p)
	}

	holders := map[string]agyLogHolder{}
	const chunkSize = 512
	for start := 0; start < len(canonPaths); start += chunkSize {
		end := min(start+chunkSize, len(canonPaths))
		args := make([]string, 0, end-start+1)
		args = append(args, "--")
		args = append(args, canonPaths[start:end]...)
		out, err := exec.CommandContext(probeCtx, "lsof", args...).Output()
		if probeCtx.Err() != nil {
			return nil, probeCtx.Err()
		}
		if err != nil {
			if errors.Is(err, exec.ErrNotFound) {
				return nil, protocol.ErrUnsupported
			}
			var exited *exec.ExitError
			if !errors.As(err, &exited) || exited.ExitCode() != 1 {
				return nil, err
			}
		}
		for path, holder := range parseAGYLsofOutput(string(out)) {
			if _, exists := holders[path]; !exists {
				holders[path] = holder
			}
		}
	}
	for i, p := range paths {
		if holder, ok := holders[canonPaths[i]]; ok {
			open[p] = holder
		}
	}
	return open, nil
}

func (d *Driver) agyProbe(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivityProcess], error) {
	var rows protocol.ActivityRows[capri.ActivityProcess]
	a, err := d.openAGYActivity(ctx, src)
	if err != nil {
		return rows, err
	}
	defer a.close()

	tasksInfo, err := a.root.Lstat("tasks")
	if errors.Is(err, os.ErrNotExist) {
		return rows, nil
	}
	if err != nil {
		return rows, err
	}
	if !tasksInfo.IsDir() {
		return rows, protocol.ErrInvalid
	}

	dir, err := a.root.Open("tasks")
	if err != nil {
		return rows, err
	}
	defer dir.Close()

	entries, err := dir.ReadDir(agyProbeMaxTasks)
	if err != nil && !errors.Is(err, io.EOF) {
		return rows, err
	}
	rows.Partial = len(entries) == agyProbeMaxTasks

	type taskCandidate struct {
		name   string
		taskID string
		path   string
	}
	tasksDir := filepath.Join(a.brain, src.NativeID, ".system_generated", "tasks")
	candidates := make([]taskCandidate, 0, len(entries))
	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return protocol.ActivityRows[capri.ActivityProcess]{}, err
		}
		name, ok := strings.CutSuffix(entry.Name(), ".log")
		if !ok || !agyTaskName.MatchString(name) {
			continue
		}
		info, err := a.root.Lstat("tasks/" + entry.Name())
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		fullPath := filepath.Join(tasksDir, entry.Name())
		candidates = append(candidates, taskCandidate{
			name:   name,
			taskID: src.NativeID + "/" + name,
			path:   fullPath,
		})
		paths = append(paths, fullPath)
	}
	if len(paths) == 0 {
		return rows, nil
	}

	open, err := agyProbeOpenLogs(ctx, paths)
	if err != nil {
		return protocol.ActivityRows[capri.ActivityProcess]{}, err
	}
	if len(open) == 0 {
		return rows, nil
	}

	type matchedHolder struct {
		name   string
		holder agyLogHolder
	}
	labeled := make([]capri.ActivityTask, 0, len(open))
	matched := make([]matchedHolder, 0, len(open))
	for _, c := range candidates {
		holder, ok := open[c.path]
		if !ok {
			continue
		}
		labeled = append(labeled, capri.ActivityTask{
			TaskID:      c.taskID,
			Description: c.name,
		})
		matched = append(matched, matchedHolder{name: c.name, holder: holder})
	}
	if len(labeled) == 0 {
		return rows, nil
	}

	a.labelTasks(ctx, labeled)
	if err := ctx.Err(); err != nil {
		return protocol.ActivityRows[capri.ActivityProcess]{}, err
	}

	rows.Items = make([]capri.ActivityProcess, 0, len(labeled))
	for i, task := range labeled {
		cmd := task.Command
		desc := task.Description
		if cmd == "" {
			cmd = matched[i].holder.Command
			if desc == "" {
				desc = matched[i].name
			}
		}
		rows.Items = append(rows.Items, capri.ActivityProcess{
			TaskID:      task.TaskID,
			PID:         matched[i].holder.PID,
			Command:     cmd,
			Description: desc,
		})
	}
	slices.SortFunc(rows.Items, func(a, b capri.ActivityProcess) int {
		return strings.Compare(a.TaskID, b.TaskID)
	})
	return rows, nil
}
