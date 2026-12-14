// Package grokapi holds the compatibility types shared by the optional
// extension handlers and the Grok implementation. It does not start an agent.
package grokapi

import "errors"

const (
	WireSessionID  = "sessionId"
	WireSessionIDS = "session_id"
)

type PermissionResponse struct {
	RequestID       string           `json:"requestId"`
	SessionID       string           `json:"sessionId,omitempty"`
	ReceivedAt      int64            `json:"receivedAt,omitempty"`
	OptionID        string           `json:"optionId"`
	Cancelled       bool             `json:"cancelled"`
	Scope           *PermissionScope `json:"scope,omitempty"`
	FollowupMessage string           `json:"followupMessage,omitempty"`
}

type PermissionScope struct {
	Kind         string   `json:"kind,omitempty"`
	ToolName     string   `json:"tool_name,omitempty"`
	Server       string   `json:"server,omitempty"`
	CommandParts []string `json:"commandParts"`
	IsGlob       bool     `json:"isGlob"`
}

type ModelFilters struct {
	Hidden   []string
	Disabled []string
}

type TaskEvent struct {
	Timestamp int64 `json:"timestamp,omitempty"`
	// Kind: task_backgrounded | task_completed | scheduled_task_*.
	Kind string `json:"kind"`
	// task_backgrounded.
	TaskID             string `json:"taskId,omitempty"`
	Command            string `json:"command,omitempty"`
	Description        string `json:"description,omitempty"`
	MonitorDescription string `json:"monitorDescription,omitempty"`
	OutputFile         string `json:"outputFile,omitempty"`
	Cwd                string `json:"cwd,omitempty"`
	// task_completed (task_snapshot).
	ExitCode  *int   `json:"exitCode,omitempty"`
	Signal    string `json:"signal,omitempty"`
	Completed bool   `json:"completed,omitempty"`
	Output    string `json:"output,omitempty"`
	// monitor_event (task stdout chunk).
	EventText string `json:"eventText,omitempty"`
	// scheduled_task_*.
	Prompt        string `json:"prompt,omitempty"`
	HumanSchedule string `json:"humanSchedule,omitempty"`
	// Running: task still running (no completion in file AND its output
	// log is held open by a live process — see probeOpenLogs).
	Running bool `json:"running,omitempty"`
	// PID of the process the kernel reports as holding the output log —
	// set only on liveness-probed results (see logHolder).
	PID int `json:"pid,omitempty"`
}

type TaskLog struct {
	TaskID      string `json:"taskId"`
	Command     string `json:"command,omitempty"`
	Description string `json:"description,omitempty"`
	OutputFile  string `json:"outputFile,omitempty"`
	Output      string `json:"output,omitempty"`
	Completed   bool   `json:"completed,omitempty"`
	Running     bool   `json:"running,omitempty"`
	// PID of the process holding the log open — set only while Running
	// and only when lsof is available (see probeOpenLogs).
	PID       int  `json:"pid,omitempty"`
	Failed    bool `json:"failed,omitempty"`
	Truncated bool `json:"truncated,omitempty"`
}

var ErrTaskLogNotFound = errors.New("任务日志不存在（时间线中无该任务）")

type RPCError struct {
	Kind string
	Code int
	Msg  string
}

func (e *RPCError) Error() string { return e.Msg }

type HTTPError struct {
	Code int
	Msg  string
}

func (e *HTTPError) Error() string { return e.Msg }
