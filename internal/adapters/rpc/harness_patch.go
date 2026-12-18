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
- insert:
    - id: capri-workspace
      name: '@deepseek-ai/dsh-workspace'
    - id: capri-ask-user
      name: '@deepseek-ai/dsh-tool-ask-user'
    - id: capri-acp
      name: ./harness.mjs
      inject: [acpAppStartup, workspaceRegistry]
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
