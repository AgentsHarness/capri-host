package grok

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type cliRequest struct {
	Action    string `json:"action"`
	Name      string `json:"name"`
	Ref       string `json:"ref"`
	Directory string `json:"directory"`
	KeepData  bool   `json:"keepData"`
	DryRun    bool   `json:"dryRun"`
	Force     bool   `json:"force"`
	PID       int    `json:"pid"`
	MaxAgents int    `json:"maxAgents"`
}

type buildCommand func(cliRequest, string) []string

func (d *Driver) cliAction(build buildCommand) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		var input cliRequest
		if req.Decode(&input) != nil || req.SessionCwd == "" || !stdio.Positional(req.SessionID) {
			return nil, protocol.ErrInvalid
		}
		for _, value := range []string{input.Name, input.Ref, input.Directory} {
			if value != "" && !stdio.Positional(value) {
				return nil, protocol.ErrInvalid
			}
		}
		args := build(input, req.SessionID)
		if len(args) == 0 {
			return nil, protocol.ErrInvalid
		}
		switch input.Action {
		case "startLeader", "startWorker":
			return d.startService(ctx, input.Action, req.SessionCwd, args)
		}
		response, err := d.runCLI(ctx, req.SessionCwd, args, 110*time.Second)
		if err == nil && input.Action != "export" {
			response["result"] = stdio.RedactConfig(response["result"])
		}
		return response, err
	}
}

func (d *Driver) runCLI(ctx context.Context, cwd string, args []string, timeout time.Duration) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	value, err := stdio.RunCommand(ctx, d.bin, d.env, cwd, args...)
	if err != nil {
		return nil, err
	}
	return map[string]any{"ok": true, "result": value}, nil
}

func inspectPlugin(input cliRequest, _ string) []string {
	switch input.Action {
	case "available":
		return []string{"plugin", "list", "--available", "--json"}
	case "sources":
		return []string{"plugin", "marketplace", "list", "--json"}
	case "details", "validate":
		if input.Name != "" {
			return []string{"plugin", input.Action, input.Name}
		}
	}
	return nil
}

func managePlugin(input cliRequest, _ string) []string {
	if input.Name == "" && input.Action != "update" && input.Action != "refreshSource" {
		return nil
	}
	switch input.Action {
	case "install":
		return []string{"plugin", "install", "--trust", input.Name}
	case "enable", "disable":
		return []string{"plugin", input.Action, input.Name}
	case "uninstall":
		args := []string{"plugin", "uninstall", "--confirm", input.Name}
		if input.KeepData {
			args = append(args, "--keep-data")
		}
		return args
	case "update", "refreshSource":
		args := []string{"plugin", "update"}
		if input.Action == "refreshSource" {
			args = []string{"plugin", "marketplace", "update"}
		}
		if input.Name != "" {
			args = append(args, input.Name)
		}
		return args
	case "addSource":
		args := []string{"plugin", "marketplace", "add", input.Name}
		if input.Ref != "" {
			args = append(args, "--git-ref", input.Ref)
		}
		if input.Force {
			args = append(args, "--force")
		}
		return args
	case "removeSource":
		return []string{"plugin", "marketplace", "remove", input.Name}
	case "tag", "publish":
		args := []string{"plugin", "tag", input.Name}
		if input.DryRun {
			args = append(args, "--dry-run")
		}
		if input.Action == "publish" {
			args = append(args, "--push")
		}
		if input.Force {
			args = append(args, "--force")
		}
		return args
	}
	return nil
}

func inspectSystem(input cliRequest, sessionID string) []string {
	switch input.Action {
	case "version", "doctor", "du", "inspect":
		return []string{input.Action, "--json"}
	case "updates":
		return []string{"update", "--check", "--json"}
	case "leaders":
		return []string{"leader", "list", "--json"}
	case "leaderInfo", "workerStatus":
		args := []string{"leader", "info", "--json"}
		if input.Action == "workerStatus" {
			args = []string{"worker", "status", "--json"}
		}
		if input.PID > 0 {
			args = append(args, "--pid", strconv.Itoa(input.PID))
		}
		return args
	case "export":
		return []string{"export", sessionID}
	}
	return nil
}

func manageSystem(input cliRequest, sessionID string) []string {
	switch input.Action {
	case "setup":
		return []string{"setup"}
	case "update":
		args := []string{"update"}
		if input.Name != "" {
			args = append(args, "--version", input.Name)
		}
		return args
	case "cleanOrphans":
		return []string{"du", "--clean-orphaned", "--yes", "--json"}
	case "trace":
		return []string{"trace", "--local", "--json", sessionID}
	case "clone":
		if input.Name == "" {
			return nil
		}
		args := []string{"clone", input.Name}
		if input.Directory != "" {
			args = append(args, input.Directory)
		}
		if input.Ref != "" {
			args = append(args, "--branch", input.Ref)
		}
		return args
	case "stopLeaders":
		return []string{"leader", "kill"}
	case "startLeader":
		return []string{"agent", "leader", "--no-exit-on-disconnect", "--relay-on-demand", "--no-auto-update"}
	case "startWorker":
		if input.MaxAgents < 0 {
			return nil
		}
		args := []string{"worker", "start"}
		if input.Name != "" {
			args = append(args, "--name", input.Name)
		}
		if input.MaxAgents > 0 {
			args = append(args, "--max-agents", strconv.Itoa(input.MaxAgents))
		}
		return args
	case "stopWorker":
		args := []string{"worker", "stop", "--json"}
		if input.PID > 0 {
			args = append(args, "--pid", strconv.Itoa(input.PID))
		}
		return args
	}
	return nil
}

// Headless runs are independent Grok conversations. A caller cannot attach a
// second writer to the selected session by supplying a resume ID or flags.
func (d *Driver) runBatch(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var input struct {
		Prompt      string           `json:"prompt"`
		PromptFile  string           `json:"promptFile"`
		Blocks      []map[string]any `json:"blocks"`
		Model       string           `json:"model"`
		Effort      string           `json:"effort"`
		Turns       int              `json:"turns"`
		Schema      map[string]any   `json:"schema"`
		Format      string           `json:"format"`
		Allow       []string         `json:"allow"`
		Deny        []string         `json:"deny"`
		Tools       []string         `json:"tools"`
		Excluded    []string         `json:"excluded"`
		Directories []string         `json:"directories"`
		System      string           `json:"system"`
		SystemFile  string           `json:"systemFile"`
		Sandbox     string           `json:"sandbox"`
		Permission  string           `json:"permission"`
		Agent       string           `json:"agent"`
		Agents      map[string]any   `json:"agents"`
		Rules       string           `json:"rules"`
		Worktree    bool             `json:"worktree"`
		TreeName    string           `json:"treeName"`
		TreeRef     string           `json:"treeRef"`
		Verbatim    bool             `json:"verbatim"`
		Deltas      bool             `json:"deltas"`
		NoPlan      bool             `json:"noPlan"`
		NoWeb       bool             `json:"noWeb"`
		NoSubagents bool             `json:"noSubagents"`
		NoMemory    bool             `json:"noMemory"`
	}
	if req.Decode(&input) != nil || req.SessionCwd == "" || input.Turns < 0 || input.System != "" && input.SystemFile != "" {
		return nil, protocol.ErrInvalid
	}
	switch input.Permission {
	case "", "default", "acceptEdits", "auto", "dontAsk", "bypassPermissions", "plan":
	default:
		return nil, protocol.ErrInvalid
	}
	switch input.Format {
	case "":
		input.Format = "json"
	case "plain", "json", "streaming-json", "streaming-messages-json", "stream-json":
	default:
		return nil, protocol.ErrInvalid
	}
	args := []string{"--output-format=" + input.Format}
	add := func(name, value string) {
		if value != "" {
			args = append(args, "--"+name+"="+value)
		}
	}
	switch {
	case strings.TrimSpace(input.Prompt) != "" && input.PromptFile == "" && input.Blocks == nil:
		add("single", input.Prompt)
	case strings.TrimSpace(input.PromptFile) != "" && input.Prompt == "" && input.Blocks == nil:
		add("prompt-file", input.PromptFile)
	case len(input.Blocks) > 0 && input.Prompt == "" && input.PromptFile == "":
		blocks, _ := json.Marshal(input.Blocks)
		add("prompt-json", string(blocks))
	default:
		return nil, protocol.ErrInvalid
	}
	add("model", input.Model)
	add("reasoning-effort", input.Effort)
	add("sandbox", input.Sandbox)
	add("permission-mode", input.Permission)
	add("system-prompt-override", input.System)
	add("system-prompt-file", input.SystemFile)
	add("agent", input.Agent)
	if input.Agents != nil {
		agents, _ := json.Marshal(input.Agents)
		add("agents", string(agents))
	}
	add("rules", input.Rules)
	add("tools", strings.Join(input.Tools, ","))
	add("disallowed-tools", strings.Join(input.Excluded, ","))
	for _, directory := range input.Directories {
		add("add-dir", directory)
	}
	if input.Worktree {
		if input.TreeName == "" {
			args = append(args, "--worktree")
		} else {
			add("worktree", input.TreeName)
		}
		add("worktree-ref", input.TreeRef)
	}
	if input.Turns > 0 {
		add("max-turns", strconv.Itoa(input.Turns))
	}
	if input.Schema != nil {
		schema, err := json.Marshal(input.Schema)
		if err != nil {
			return nil, protocol.ErrInvalid
		}
		add("json-schema", string(schema))
	}
	for _, rule := range input.Allow {
		add("allow", rule)
	}
	for _, rule := range input.Deny {
		add("deny", rule)
	}
	if input.NoWeb {
		args = append(args, "--disable-web-search")
	}
	if input.NoSubagents {
		args = append(args, "--no-subagents")
	}
	if input.NoMemory {
		args = append(args, "--no-memory")
	}
	if input.NoPlan {
		args = append(args, "--no-plan")
	}
	if input.Verbatim {
		args = append(args, "--verbatim")
	}
	if input.Deltas && (input.Format == "stream-json" || input.Format == "streaming-messages-json") {
		args = append(args, "--include-partial-messages")
	}
	return d.runCLI(ctx, req.SessionCwd, args, 10*time.Minute)
}
