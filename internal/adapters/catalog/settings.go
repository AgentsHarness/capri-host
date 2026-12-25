// Package catalog owns the executable settings for built-in runtimes.
// Probing a command never constructs a driver or starts an agent.
package catalog

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/config"
)

type RuntimePatch struct {
	DefaultRuntime *string `json:"default_runtime"`
	AGYBin         *string `json:"agy_bin"`
	CodexBin       *string `json:"codex_bin"`
	DSHBin         *string `json:"dsh_bin"`
	GrokBin        *string `json:"grok_bin"`
	OpenCodeBin    *string `json:"opencode_bin"`
	PiBin          *string `json:"pi_bin"`
}

var commands = map[string]func() string{
	"agy":   func() string { return stdio.Find("agy") },
	"codex": func() string { return stdio.Find("codex") },
	"dsh":   func() string { return stdio.Find("dsh") },
	"grok": func() string {
		if path := stdio.Find(config.DiscoverGrokBin()); path != "" {
			return path
		}
		return stdio.Find("grok")
	},
	"opencode": func() string { return stdio.Find("opencode") },
	"pi":       func() string { return stdio.Find("pi") },
}

// Detect accepts only a registered identifier, never an arbitrary path.
func Detect(id string) (string, bool) {
	find, known := commands[id]
	if !known {
		return "", false
	}
	return find(), true
}

// Configured resolves the running Host's selection for integrations that must
// reuse the same installation, including a custom binary outside PATH.
func Configured(id string, cfg config.Config) (string, bool) {
	bin, known := map[string]string{
		"agy": cfg.AGYBin, "codex": cfg.CodexBin, "dsh": cfg.DSHBin, "grok": cfg.GrokBin, "opencode": cfg.OpenCodeBin, "pi": cfg.PiBin,
	}[id]
	return stdio.Find(bin), known
}

// Apply validates the whole patch before changing the configuration.
// Unchanged paths can refer to commands that have since been uninstalled.
func (p RuntimePatch) Apply(f *config.File) error {
	if p.DefaultRuntime != nil {
		id := strings.TrimSpace(*p.DefaultRuntime)
		if id != "" && id != f.DefaultRuntime && commands[id] == nil {
			return fmt.Errorf("未知的默认运行时 %q", id)
		}
	}
	next := *f
	for _, bin := range []struct {
		id          string
		value, dest *string
	}{
		{"agy", p.AGYBin, &next.AGYBin},
		{"codex", p.CodexBin, &next.CodexBin},
		{"dsh", p.DSHBin, &next.DSHBin},
		{"grok", p.GrokBin, &next.GrokBin},
		{"opencode", p.OpenCodeBin, &next.OpenCodeBin},
		{"pi", p.PiBin, &next.PiBin},
	} {
		if bin.value == nil {
			continue
		}
		path := strings.TrimSpace(*bin.value)
		if path == *bin.dest {
			continue
		}
		if path != "" && ((!filepath.IsAbs(path) && filepath.Base(path) != path) || stdio.Find(path) == "") {
			return fmt.Errorf("%s_bin 未找到可执行文件，请填写 Host 上的命令名或绝对路径", bin.id)
		}
		*bin.dest = path
	}
	if p.DefaultRuntime != nil {
		next.DefaultRuntime = strings.TrimSpace(*p.DefaultRuntime)
	}
	*f = next
	return nil
}
