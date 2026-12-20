package rpc_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/rpc"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// nativeRPCDriver isolates an installed CLI and its configuration. Tests can
// add native fixture plugins in the returned directory before opening a peer.
func nativeRPCDriver(t *testing.T, kind string) (*rpc.Driver, string) {
	t.Helper()
	key := "CAPRI_TEST_" + strings.ToUpper(kind) + "_BIN"
	bin := os.Getenv(key)
	if bin == "" {
		t.Skip("set " + key + " to the absolute CLI path")
	}
	if !filepath.IsAbs(bin) {
		t.Fatal("expected an absolute CLI path")
	}
	dir := t.TempDir()
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0700); err != nil {
			t.Fatal(err)
		}
	}
	write("cli", `#!/bin/sh
cd "$RPC_HOME" || exit 1
exec /usr/bin/env -i PATH="$RPC_BIN_DIR:/usr/bin:/bin" HOME="$RPC_HOME" CODEX_HOME="$RPC_HOME" DSH_HOME="$RPC_HOME" LOCAL_API_KEY=test DO_NOT_TRACK=1 HTTP_PROXY=http://127.0.0.1:1 HTTPS_PROXY=http://127.0.0.1:1 NO_PROXY=127.0.0.1 "$RPC_BIN" "$@"
`)
	write("config.toml", `model = "gpt-5.4"
model_reasoning_effort = "low"
model_provider = "fixture"
check_for_update_on_startup = false
[model_providers.fixture]
name = "Local Test"
base_url = "http://127.0.0.1:1/v1"
wire_api = "responses"
env_key = "LOCAL_API_KEY"
[analytics]
enabled = false
`)
	write("cordis.patch.yml", `- id: llm-pi-ai
  config:
    providers:
      fixture:
        apiKeyEnv: LOCAL_API_KEY
        api: openai-completions
        baseURL: http://127.0.0.1:1/v1
        models:
          - id: alpha
            contextWindow: 65536
            input: [text, image]
          - id: beta
            contextWindow: 131072
            input: [text]
            reasoningEfforts: {low: low, high: high}
- id: acp
  config: {provider: fixture, model: alpha}
- id: llm-deepseek
  disabled: true
- id: llm-deepseek-account
  disabled: true
- id: session-telemetry-otel
  disabled: true
`)
	driver := &rpc.Driver{Kind: kind, Bin: filepath.Join(dir, "cli"), Env: []string{
		"CODEX_HOME=" + dir, "DSH_HOME=" + dir, "RPC_HOME=" + dir, "RPC_BIN=" + bin, "RPC_BIN_DIR=" + filepath.Dir(bin),
	}}
	return driver, dir
}

// Run installed CLIs in an empty home with only loopback providers. The
// non-default DSH model is the only one that supports effort selection.
func TestNativeModelPreviewAndCreation(t *testing.T) {
	for _, kind := range []string{"dsh", "codex"} {
		t.Run(kind, func(t *testing.T) {
			driver, dir := nativeRPCDriver(t, kind)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			host := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: kind}, driver)
			defer host.Shutdown()
			catalog, err := host.RuntimeModels(ctx, kind, "")
			if err != nil {
				t.Fatal(err)
			}
			preview, err := host.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: kind}, nil)
			if err != nil || len(preview.Options) < 3 || preview.Permission != "workspace-write" || preview.Plan == nil || *preview.Plan {
				t.Fatal("invalid permission preview", preview, err)
			}
			initial, initialEffort := "gpt-5.4", "low"
			if kind == "dsh" {
				initial, initialEffort = `["fixture","alpha"]`, ""
			}
			if catalog.CurrentModelID != initial || catalog.ReasoningEffort != initialEffort {
				t.Fatal("wrong runtime default", catalog)
			}
			if sessions, err := os.ReadDir(filepath.Join(dir, "sessions")); len(sessions) > 0 || err != nil && !os.IsNotExist(err) {
				t.Fatal("preview wrote a session", sessions, err)
			}
			if kind == "codex" {
				if len(catalog.AvailableModels) != 0 {
					t.Fatal("unexpected fresh cache")
				}
				// The embedded catalog is only accessible after the first real session.
				first, err := host.CreateSession(ctx, capri.SessionConfig{RuntimeID: kind, Cwd: t.TempDir()})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := host.RuntimeModels(ctx, kind, first); err != nil {
					t.Fatal(err)
				}
				catalog, err = host.RuntimeModels(ctx, kind, "")
				if err != nil {
					t.Fatal(err)
				}
			}
			idx := slices.IndexFunc(catalog.AvailableModels, func(row capri.CatalogModel) bool {
				return row.ModelID != initial && slices.Contains(row.ReasoningEfforts, "high") && slices.Contains(row.ReasoningEfforts, "low")
			})
			if idx < 0 {
				t.Fatal("missing inactive model's selector", catalog)
			}
			model := catalog.AvailableModels[idx].ModelID
			if kind == "dsh" {
				beta := catalog.AvailableModels[idx]
				if catalog.SupportsImages == nil || !*catalog.SupportsImages || beta.SupportsImages == nil || *beta.SupportsImages || beta.ContextWindow != 131072 {
					t.Fatal("preview mixed the vision default and inactive text model", catalog)
				}
				if beta.DefaultEffort != "default" || !slices.Contains(beta.ReasoningEfforts, "default") || !slices.ContainsFunc(beta.EffortOptions, func(option capri.EffortOption) bool {
					return option.Value == "default" && option.Label == "Provider default"
				}) {
					t.Fatal("missing ACP provider default in preview", beta)
				}
			}
			patch := capri.ModePatch{Permission: "read-only", Plan: new(true)}
			id, result, err := host.CreateWithModel(ctx, capri.SessionConfig{RuntimeID: kind, Cwd: t.TempDir(), RuntimeModel: model, RuntimeEffort: "high", RuntimeMode: &patch})
			if err != nil || result.Warning != "" || result.Models == nil || result.Models.CurrentModelID != model || result.Models.ReasoningEffort != "high" {
				t.Fatal("selection failed during creation", result, err)
			}
			target := capri.RuntimeModesRequest{RuntimeID: kind, SessionID: id}
			modes, err := host.RuntimeModes(ctx, target, nil)
			if err != nil || modes.Permission != "read-only" || modes.Plan == nil || !*modes.Plan {
				t.Fatal("draft preset", modes, err)
			}
			if _, err := host.RuntimeModes(ctx, target, &capri.ModePatch{Permission: "bad"}); err == nil {
				t.Fatal("unknown preset accepted")
			}
			modes, err = host.RuntimeModes(ctx, target, &capri.ModePatch{Plan: new(false)})
			if err != nil || modes.Plan == nil || *modes.Plan || modes.Permission != "read-only" {
				t.Fatal("plan switch changed permissions", modes, err)
			}
			modes, err = host.RuntimeModes(ctx, target, &capri.ModePatch{Permission: "workspace-write"})
			if err != nil || modes.Permission != "workspace-write" {
				t.Fatal(modes, err)
			}
			if warning, err := host.SetModel(ctx, id, model, "low", 0); warning != "" || err != nil {
				t.Fatal(warning, err)
			}
			live, err := host.RuntimeModels(ctx, kind, id)
			if err != nil || live.CurrentModelID != model || live.ReasoningEffort != "low" {
				t.Fatal("session selection failed", live, err)
			}
			if kind == "dsh" {
				reset, err := host.SelectModel(ctx, capri.SetModelRequest{SessionID: id, ModelID: model, ReasoningEffort: "default"})
				if err != nil || reset.Warning != "" || reset.Models == nil || reset.Models.ReasoningEffort != "default" {
					t.Fatal("failed to clear the explicit effort", reset, err)
				}
				image := []capri.ContentBlock{{"type": "image"}}
				if err := host.CheckInput(ctx, id, image); err == nil {
					t.Fatal("text-only model accepted an image on an image-capable connection")
				}
				if _, err := host.SetModel(ctx, id, initial, "", 0); err != nil {
					t.Fatal(err)
				}
				if err := host.CheckInput(ctx, id, image); err != nil {
					t.Fatal("switched vision model rejected an image", err)
				}
				data, err := host.RuntimeModels(ctx, kind, id)
				if err != nil || data.CurrentModelID != initial {
					t.Fatal(data, err)
				}
				index := slices.IndexFunc(data.AvailableModels, func(row capri.CatalogModel) bool { return row.ModelID == initial })
				if index < 0 || data.AvailableModels[index].ContextWindow != 65536 {
					t.Fatal("missing switched model's context capacity", data)
				}
				if data.ReasoningEffort != "" || len(data.AvailableModels[index].ReasoningEfforts) != 0 {
					t.Fatal("model without a selector inherited the previous effort", data)
				}
				if warning, err := host.SetModel(ctx, id, model, "default", 0); warning != "" || err != nil {
					t.Fatal("provider default was lost while switching models", warning, err)
				}
			}
		})
	}
}
