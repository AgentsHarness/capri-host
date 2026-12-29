// Package catalog owns the executable settings for built-in runtimes.
// Probing a command never constructs a driver or starts an agent.
package catalog

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/config"
)

type RuntimePatch struct {
	RuntimeEnabled *map[string]bool `json:"runtime_enabled"`
	DefaultRuntime *string          `json:"default_runtime"`
	AGYBin         *string          `json:"agy_bin"`
	CodexBin       *string          `json:"codex_bin"`
	DSHBin         *string          `json:"dsh_bin"`
	GrokBin        *string          `json:"grok_bin"`
	OpenCodeBin    *string          `json:"opencode_bin"`
	PiBin          *string          `json:"pi_bin"`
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

// Known reports whether id is a registered built-in runtime identifier.
func Known(id string) bool {
	_, ok := commands[id]
	return ok
}

// Detect accepts only a registered identifier, never an arbitrary path.
func Detect(ctx context.Context, id string) (string, bool) {
	find, known := commands[id]
	if !known {
		return "", false
	}
	if bin := stdio.Probe(ctx, id); bin != "" {
		return bin, true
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

type binaryField struct {
	id          string
	value, dest *string
}

func (p RuntimePatch) fields(f *config.File) []binaryField {
	return []binaryField{
		{"agy", p.AGYBin, &f.AGYBin},
		{"codex", p.CodexBin, &f.CodexBin},
		{"dsh", p.DSHBin, &f.DSHBin},
		{"grok", p.GrokBin, &f.GrokBin},
		{"opencode", p.OpenCodeBin, &f.OpenCodeBin},
		{"pi", p.PiBin, &f.PiBin},
	}
}

// AutoDetect only fills empty settings. Recheck under the file lock so a
// simultaneous manual choice wins, even when a login shell takes time.
func AutoDetect(ctx context.Context) (config.File, error) {
	file, err := config.LoadFile()
	if err != nil {
		return file, err
	}
	stdio.RefreshPath(ctx)
	effective := (config.Config{}).WithRuntimeCommands(file)
	found := make(map[string]string)
	for _, field := range (RuntimePatch{}).fields(&file) {
		if strings.TrimSpace(*field.dest) != "" {
			continue
		}
		if path, _ := Configured(field.id, effective); filepath.IsAbs(path) {
			found[field.id] = path
		}
	}
	if len(found) == 0 {
		return file, nil
	}
	err = config.UpdateFileChecked(func(f *config.File) error {
		for _, field := range (RuntimePatch{}).fields(f) {
			if path := found[field.id]; path != "" && strings.TrimSpace(*field.dest) == "" {
				*field.dest = path
			}
		}
		file = *f
		return nil
	})
	return file, err
}

// Paths resolves only commands present in this request, using the effective
// configuration so environment overrides and cleared paths match startup.
func (p RuntimePatch) Paths(cfg config.Config) map[string]string {
	paths := make(map[string]string)
	for _, field := range p.fields(&config.File{}) {
		if field.value != nil {
			paths[field.id], _ = Configured(field.id, cfg)
		}
	}
	return paths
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
	if p.RuntimeEnabled != nil {
		next.RuntimeEnabled = maps.Clone(f.RuntimeEnabled)
		if next.RuntimeEnabled == nil {
			next.RuntimeEnabled = make(map[string]bool)
		}
		for id, enabled := range *p.RuntimeEnabled {
			if !Known(id) {
				return fmt.Errorf("未知的运行时 %q", id)
			}
			next.RuntimeEnabled[id] = enabled
		}
	}
	for _, bin := range p.fields(&next) {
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
