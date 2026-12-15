package grok

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Agents / personas modal. The TUI reads these files in-process; the
// browser cannot, so the host lists and edits the same directories:
// built-in names, ~/.grok/agents, project .grok/agents, bundled agents,
// and user/project personas. Plugin-provided agents are not scanned.

// Text stored on a list row. Longer files stay on disk; the row says it was cut.
const agentTextCap = 256 << 10

// TUI format_agent_detail shows this many characters of the prompt, then "...".
const promptPreviewRunes = 120

// userVisibleBuiltins matches the TUI agents modal (kebab-case names).
// Compiled built-ins keep their tool list inside the agent binary. browser-use
// is the one whose prompt is a short fixed string the TUI also shows.
var userVisibleBuiltins = []builtinAgent{
	{Name: "grok-build", Description: "Default coding agent", PromptMode: "extend"},
	{Name: "general-purpose", Description: "General-purpose subagent", PromptMode: "extend"},
	{Name: "explore", Description: "Read-only codebase exploration", PromptMode: "extend"},
	{Name: "plan", Description: "Planning subagent", PromptMode: "extend"},
	{
		Name: "browser-use", Description: "Browser subagent", PromptMode: "full",
		PromptBody: "You are a web browsing agent. You can navigate, interact with, and " +
			"extract information from web pages. Use the available browsing tools " +
			"to complete the user's request.",
	},
}

type builtinAgent struct {
	Name, Description, PromptMode, PromptBody string
}

var subagentBuiltinNames = map[string]bool{
	"general-purpose": true,
	"explore":         true,
	"plan":            true,
}

// agentRow is what the TUI agents tab shows: the list line, plus the fields
// format_agent_detail prints when the row is expanded. Tools is the authored
// allowlist. ToolsDeclared is false when the file omits `tools`, which means
// the agent inherits the default toolset (the TUI prints that compiled list;
// it is not in these files). Plugin-provided agents are still not scanned.
type agentRow struct {
	Name            string   `json:"name"`
	Description     string   `json:"description"`
	Scope           string   `json:"scope"`
	Path            string   `json:"path,omitempty"`
	Enabled         bool     `json:"enabled"`
	Builtin         bool     `json:"builtin"`
	IsDefault       bool     `json:"isDefault"`
	Model           string   `json:"model"`
	PromptMode      string   `json:"promptMode"`
	Tools           []string `json:"tools"`
	ToolsDeclared   bool     `json:"toolsDeclared"`
	DisallowedTools []string `json:"disallowedTools"`
	Skills          []string `json:"skills"`
	Effort          string   `json:"effort,omitempty"`
	Isolation       string   `json:"isolation,omitempty"`
	PromptPreview   string   `json:"promptPreview,omitempty"`
	PromptBody      string   `json:"promptBody,omitempty"`
	PromptTruncated bool     `json:"promptTruncated,omitempty"`
}

// personaRow is the personas tab plus the persona detail screen: model,
// effort, isolation, instructions file, and the inputs/outputs lists.
type personaRow struct {
	Name                  string      `json:"name"`
	Description           string      `json:"description,omitempty"`
	Instructions          string      `json:"instructions,omitempty"`
	InstructionsFile      string      `json:"instructionsFile,omitempty"`
	Scope                 string      `json:"scope"`
	Path                  string      `json:"path,omitempty"`
	Deletable             bool        `json:"deletable"`
	Model                 string      `json:"model,omitempty"`
	ReasoningEffort       string      `json:"reasoningEffort,omitempty"`
	DefaultIsolation      string      `json:"defaultIsolation,omitempty"`
	Inputs                []personaIO `json:"inputs"`
	Outputs               []personaIO `json:"outputs"`
	HasInputs             bool        `json:"hasInputs"`
	HasOutputs            bool        `json:"hasOutputs"`
	InstructionsTruncated bool        `json:"instructionsTruncated,omitempty"`
}

type personaIO struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Required    bool   `json:"required"`
	Description string `json:"description,omitempty"`
}

func (d *Driver) handleAgentsList(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	dir, err := d.grokDir()
	if err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	rows, configured := listAgents(dir, req.Cwd)
	return map[string]any{"ok": true, "agents": rows, "configuredDefault": configured}, nil
}

func (d *Driver) handleAgentsDefault(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Name string `json:"name"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if err := d.SetConfigAgentName(strings.TrimSpace(body.Name)); err != nil {
		return nil, badRequest(err.Error())
	}
	return map[string]any{"ok": true}, nil
}

func (d *Driver) handleAgentsToggle(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Name    string `json:"name"`
		Enabled *bool  `json:"enabled"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Enabled == nil {
		return nil, badRequest("需要 enabled")
	}
	if err := d.SetSubagentToggle(strings.TrimSpace(body.Name), *body.Enabled); err != nil {
		return nil, badRequest(err.Error())
	}
	return map[string]any{"ok": true}, nil
}

func (d *Driver) handlePersonasList(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	dir, err := d.grokDir()
	if err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	return map[string]any{"ok": true, "personas": listPersonas(dir, req.Cwd)}, nil
}

func (d *Driver) handlePersonasCreate(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Name         string `json:"name"`
		Description  string `json:"description"`
		Instructions string `json:"instructions"`
		Scope        string `json:"scope"`
		Cwd          string `json:"cwd"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	dir, err := d.grokDir()
	if err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	if body.Scope == "project" && req.WorkspaceReadOnly {
		return nil, &protocol.HTTPError{Code: 403, Msg: "当前工作区授权不允许此操作"}
	}
	path, err := createPersona(dir, body.Cwd, body.Name, body.Description, body.Instructions, body.Scope)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	return map[string]any{"ok": true, "path": path}, nil
}

func (d *Driver) handlePersonasDelete(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Path string `json:"path"`
		Cwd  string `json:"cwd"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	dir, err := d.grokDir()
	if err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	if body.Cwd == "" {
		body.Cwd = req.SessionCwd
	}
	if filepath.Dir(body.Path) != filepath.Join(dir, "personas") && req.WorkspaceReadOnly {
		return nil, &protocol.HTTPError{Code: 403, Msg: "当前工作区授权不允许此操作"}
	}
	if err := deletePersona(dir, body.Cwd, body.Path); err != nil {
		return nil, badRequest(err.Error())
	}
	return map[string]any{"ok": true}, nil
}

func (d *Driver) grokDir() (string, error) {
	path, err := d.ConfigTOMLPath()
	if err != nil {
		return "", err
	}
	return filepath.Dir(path), nil
}
