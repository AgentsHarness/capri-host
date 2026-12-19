package rpc

import (
	"embed"
	"os"
	"path/filepath"
)

// The overlay lasts for the connection. DSH resolves its plugin relative to
// the patch file, leaving the user's profile and its provider options intact.
//
//go:embed harness*.mjs
var harnessPlugins embed.FS

const harnessOverlay = `- id: acp
  disabled: true
- id: session-query-sqlite
  config: {path: ':memory:', openAt: first-search}
- id: agent-preset-registry
  disabled: false
- {id: tool-plugin-manager, disabled: true}
- {id: tool-bash, disabled: true}
- {id: tool-pwsh, disabled: true}
- {id: tool-jobs, disabled: true}
- {id: tool-fs, disabled: true}
- {id: tool-fs-search, disabled: true}
- {id: skill-filesystem, disabled: true}
- {id: tool-skill, disabled: true}
- {id: command-goal, disabled: true}
- {id: tool-goal, disabled: true}
- {id: plan-mode, disabled: true}
- {id: compaction-basic, disabled: true}
- {id: command-compact, disabled: true}
- {id: tool-result-pruner, disabled: true}
- {id: tool-subagent-control, disabled: true}
- {id: tool-subagent, disabled: true}
- {id: tool-subagent-fork, disabled: true}
- {id: workflow-ptc, disabled: true}
- {id: tool-workflow, disabled: true}
- {id: agent-instructions, disabled: true}
- {id: tool-todo, disabled: true}
- {id: tool-web, disabled: true}
- insert:
    - id: capri-workspace
      name: '@deepseek-ai/dsh-workspace'
    - id: subagent-model-selection-settings
      name: '@deepseek-ai/dsh-tool-subagent/model-selection-settings'
    - id: cordis-host-runner
      name: '@deepseek-ai/dsh-cordis-host-runner'
    - id: capri-acp
      name: ./harness.mjs
      inject: [acpAppStartup, workspaceRegistry, agentPresets]
`

func harnessPatch() (string, func(), error) {
	dir, err := os.MkdirTemp("", "capri-acp-*")
	if err != nil {
		return "", nil, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	path := filepath.Join(dir, "cordis.patch.yml")
	if err := os.WriteFile(path, []byte(harnessOverlay), 0600); err != nil {
		cleanup()
		return "", nil, err
	}
	if err := os.CopyFS(dir, harnessPlugins); err != nil {
		cleanup()
		return "", nil, err
	}
	return path, cleanup, nil
}
