package rpc

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Read agy's own registry and per-session files. Activity reads also work
// for a closed session and never start an ACP process.
type agyActivity struct {
	src   protocol.HistorySource
	root  *os.Root
	db    *sql.DB
	busy  bool
	brain string
}

func (d *Driver) openAGYActivity(ctx context.Context, src protocol.HistorySource) (*agyActivity, error) {
	if src.ID == "" || !agyConversationID.MatchString(src.NativeID) || !filepath.IsAbs(src.Cwd) {
		return nil, protocol.ErrInvalid
	}
	path, err := d.agySummaryPath()
	if err != nil {
		return nil, err
	}
	db, err := archiveDB(path)
	if err != nil {
		return nil, err
	}
	a := &agyActivity{db: db, src: src, brain: filepath.Join(filepath.Dir(path), "brain")}
	var uri string
	err = db.QueryRowContext(ctx, `SELECT json_extract(workspace_uris, '$[0]'), not_fully_idle OR status='CASCADE_RUN_STATUS_RUNNING'
        FROM conversation_summaries WHERE conversation_id=? AND parent_conversation_id=''
        AND nesting_depth=0 AND app_data_dir='antigravity-cli'`, src.NativeID).Scan(&uri, &a.busy)
	if err != nil {
		db.Close()
		return nil, err
	}
	cwd, ok := agyWorkspacePath(uri)
	if !ok || !protocol.SameWorkspace(cwd, src.Cwd) {
		db.Close()
		return nil, protocol.ErrConflict
	}
	a.root, err = os.OpenRoot(filepath.Join(a.brain, src.NativeID, ".system_generated"))
	if err != nil {
		db.Close()
		return nil, err
	}
	return a, nil
}

func (a *agyActivity) close() {
	a.root.Close()
	a.db.Close()
}

// Read only regular files inside this conversation. Negative limits select
// the tail for large logs. Never follow a URI from a model or tool result.
func agyRead(root *os.Root, name string, limit int64) ([]byte, bool, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, false, err
	}
	if !info.Mode().IsRegular() {
		return nil, false, protocol.ErrInvalid
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	if limit < 0 {
		limit = -limit
		if info.Size() > limit {
			if _, err = f.Seek(info.Size()-limit, io.SeekStart); err != nil {
				return nil, false, err
			}
		}
	}
	data, err := io.ReadAll(io.LimitReader(f, limit))
	return data, info.Size() > limit, err
}

var agyTaskName = regexp.MustCompile(`^task-([0-9]{1,10})$`)
var agyExit = regexp.MustCompile(`^(?:Duration: [^\n]*\n)?Command exited with code (-?\d+)\.`)

func (a *agyActivity) task(name string) (capri.ActivityTask, error) {
	var row capri.ActivityTask
	match := agyTaskName.FindStringSubmatch(name)
	if match == nil {
		return row, protocol.ErrInvalid
	}
	info, err := a.root.Lstat("tasks/" + name + ".log")
	if err != nil {
		return row, err
	}
	if !info.Mode().IsRegular() {
		return row, protocol.ErrInvalid
	}
	row.TaskID = a.src.NativeID + "/" + name
	row.SessionID = a.src.ID
	row.Description = name
	// A foreground run_command also has a step result, but only background
	// commands have task logs. Transcript status can stay RUNNING forever.
	result, _, err := agyRead(a.root, "steps/"+match[1]+"/output.txt", 512)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return row, err
	}
	if len(result) == 0 {
		// An idle owner's missing result is inconclusive (e.g. after cleanup).
		if !a.busy {
			return row, protocol.ErrNotFound
		}
		row.Running = true
	} else {
		exit := agyExit.FindSubmatch(result)
		row.Failed = exit == nil || string(exit[1]) != "0"
	}
	return row, nil
}

func (d *Driver) agyTaskLog(ctx context.Context, src protocol.HistorySource, id string) (*capri.TaskLog, error) {
	name, ok := strings.CutPrefix(id, src.NativeID+"/")
	if !ok || !agyTaskName.MatchString(name) {
		return nil, protocol.ErrInvalid
	}
	a, err := d.openAGYActivity(ctx, src)
	if err != nil {
		return nil, err
	}
	defer a.close()
	row, err := a.task(name)
	if err != nil {
		return nil, err
	}
	data, truncated, err := agyRead(a.root, "tasks/"+name+".log", -256<<10)
	if err != nil {
		return nil, err
	}
	return &capri.TaskLog{TaskID: id, Output: string(data), Running: row.Running, Completed: !row.Running, Failed: row.Failed, Truncated: truncated}, ctx.Err()
}

func (a *agyActivity) tasks(ctx context.Context, seen agyRuns) (protocol.ActivityRows[capri.ActivityTask], error) {
	var rows protocol.ActivityRows[capri.ActivityTask]
	dir, err := a.root.Open("tasks")
	if errors.Is(err, os.ErrNotExist) {
		return rows, nil
	}
	if err != nil {
		return rows, err
	}
	defer dir.Close()
	entries, err := dir.ReadDir(4096)
	if err != nil && !errors.Is(err, io.EOF) {
		return rows, err
	}
	rows.Partial = len(entries) == 4096
	for _, entry := range entries {
		if ctx.Err() != nil {
			return rows, ctx.Err()
		}
		name, ok := strings.CutSuffix(entry.Name(), ".log")
		if !ok || !agyTaskName.MatchString(name) {
			continue
		}
		if prev, known := seen[a.src.NativeID+"/"+name]; known && !prev.running {
			continue
		}
		task, err := a.task(name)
		if err != nil {
			rows.Partial = true
			continue
		}
		rows.Items = append(rows.Items, task)
	}
	return rows, nil
}

func (d *Driver) agyTasks(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivityTask], error) {
	a, err := d.openAGYActivity(ctx, src)
	if err != nil {
		return protocol.ActivityRows[capri.ActivityTask]{}, err
	}
	defer a.close()
	rows, err := a.tasks(ctx, nil)
	if err == nil && len(rows.Items) > 0 {
		a.labelTasks(ctx, rows.Items)
	}
	return rows, err
}

type agyChild struct {
	capri.ActivitySubagent
	status  string
	output  string
	steps   int
	updated int64
}

func (a *agyActivity) children(ctx context.Context, liveOnly bool) ([]agyChild, error) {
	rows, err := a.db.QueryContext(ctx, `SELECT conversation_id,agent_name,status,not_fully_idle,killed,step_count,
 coalesce(CAST(unixepoch(last_modified_time,'subsec')*1000 AS INTEGER),0)
 FROM conversation_summaries WHERE parent_conversation_id=? AND nesting_depth=1
 AND app_data_dir='antigravity-cli' ORDER BY last_modified_time,conversation_id`, a.src.NativeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []agyChild
	for rows.Next() {
		var c agyChild
		var status string
		var busy, killed bool
		if err := rows.Scan(&c.SubagentID, &c.SubagentType, &status, &busy, &killed, &c.steps, &c.updated); err != nil {
			return nil, err
		}
		if !agyConversationID.MatchString(c.SubagentID) || c.SubagentID == a.src.NativeID {
			continue
		}
		switch {
		case killed || status == "CASCADE_RUN_STATUS_CANCELLED":
			c.status = "cancelled"
		case status == "CASCADE_RUN_STATUS_ERROR" || status == "CASCADE_RUN_STATUS_FAILED":
			c.status = "failed"
		case !busy && status == "CASCADE_RUN_STATUS_IDLE":
			c.status = "completed"
		}
		if liveOnly && c.status != "" {
			continue
		}
		c.ParentSessionID = a.src.ID
		c.CanMessage = new(false)
		items = append(items, c)
	}
	return items, rows.Err()
}

func (d *Driver) agySubagents(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivitySubagent], error) {
	var rows protocol.ActivityRows[capri.ActivitySubagent]
	a, err := d.openAGYActivity(ctx, src)
	if err != nil {
		return rows, err
	}
	defer a.close()
	children, err := a.children(ctx, true)
	for _, child := range children {
		a.childDetails(ctx, &child)
		rows.Items = append(rows.Items, child.ActivitySubagent)
	}
	return rows, err
}

// The task index is the native step number. No command text or timestamp
// matching is needed, even when two identical commands run concurrently.
func (a *agyActivity) labelTasks(ctx context.Context, tasks []capri.ActivityTask) {
	data, _, err := agyRead(a.root, "logs/transcript.jsonl", -4<<20)
	if err != nil {
		return
	}
	byID := map[string]*capri.ActivityTask{}
	for i := range tasks {
		byID[tasks[i].TaskID] = &tasks[i]
	}
	for line := range bytes.SplitSeq(data, []byte{'\n'}) {
		if ctx.Err() != nil {
			return
		}
		if !bytes.Contains(line, []byte("Task Description: ")) {
			continue
		}
		var step struct {
			Index         int `json:"step_index"`
			Type, Content string
		}
		if json.Unmarshal(line, &step) != nil || step.Type != "GENERIC" {
			continue
		}
		id := a.src.NativeID + "/task-" + strconv.Itoa(step.Index)
		task := byID[id]
		if task == nil {
			continue
		}
		_, rest, ok := strings.Cut(step.Content, "background task with task id: "+id+"\nTask Description: ")
		if !ok {
			continue
		}
		command, _, _ := strings.Cut(rest, "\nTask logs are available at:")
		task.Command = protocol.PromptPreview(command, 4096)
		task.Description = ""
	}
}
