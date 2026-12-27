package rpc

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestDSHModelDisplayNameDisambiguation(t *testing.T) {
	connection := &peer{driver: &Driver{Kind: "dsh"}, images: true}
	connection.setOptions(object{"configOptions": []any{
		object{
			"id":           "model",
			"currentValue": `["deepseek-official","deepseek-v4-pro"]`,
			"options": []any{
				object{
					"group": "deepseek-official",
					"name":  "DeepSeek API",
					"options": []any{
						object{"value": `["deepseek-official","deepseek-flash"]`, "name": "DeepSeek-V4.1-Flash"},
						object{"value": `["deepseek-official","deepseek-v4-pro"]`, "name": "DeepSeek-V4-Pro", "description": "Pro model"},
					},
				},
				object{
					"group": "deepseek-account",
					"name":  "DeepSeek Account",
					"options": []any{
						object{"value": `["deepseek-account","deepseek-flash"]`, "name": "DeepSeek-V4.1-Flash"},
						object{"value": `["deepseek-account","deepseek-v4-pro"]`, "name": "DeepSeek-V4-Pro"},
					},
				},
				object{
					"group": "magpie",
					"name":  "Magpie",
					"options": []any{
						object{"value": `["magpie","workbuddy/deepseek-v4.1-flash"]`, "name": "DeepSeek V4.1 Flash · WorkBuddy"},
						object{"value": `["magpie","unnamed-model"]`, "name": ""},
						object{"value": `["magpie","raw-tuple-name"]`, "name": `["magpie","raw-tuple-name"]`},
					},
				},
				object{
					"group": "same-provider",
					"name":  "Same Provider",
					"options": []any{
						object{"value": `["same-provider","m-a"]`, "name": "Shared Name"},
						object{"value": `["same-provider","m-b"]`, "name": "Shared Name"},
					},
				},
			},
		},
	}})

	catalog := connection.acpModels()
	byID := make(map[string]capri.CatalogModel, len(catalog.AvailableModels))
	for _, row := range catalog.AvailableModels {
		byID[row.ModelID] = row
		if strings.HasPrefix(row.Name, "[") {
			t.Fatalf("model %s kept raw JSON array display name %q", row.ModelID, row.Name)
		}
	}

	wantNames := map[string]string{
		`["deepseek-official","deepseek-flash"]`:      "DeepSeek-V4.1-Flash · DeepSeek API",
		`["deepseek-official","deepseek-v4-pro"]`:     "DeepSeek-V4-Pro · DeepSeek API",
		`["deepseek-account","deepseek-flash"]`:       "DeepSeek-V4.1-Flash · DeepSeek Account",
		`["deepseek-account","deepseek-v4-pro"]`:      "DeepSeek-V4-Pro · DeepSeek Account",
		`["magpie","workbuddy/deepseek-v4.1-flash"]`:  "DeepSeek V4.1 Flash · WorkBuddy",
		`["magpie","unnamed-model"]`:                  "unnamed-model",
		`["magpie","raw-tuple-name"]`:                 "raw-tuple-name",
		`["same-provider","m-a"]`:                     "Shared Name · Same Provider · m-a",
		`["same-provider","m-b"]`:                     "Shared Name · Same Provider · m-b",
	}
	for id, want := range wantNames {
		row, ok := byID[id]
		if !ok {
			t.Fatalf("missing model %s in catalog", id)
		}
		if row.Name != want {
			t.Fatalf("model %s name = %q, want %q", id, row.Name, want)
		}
	}

	// Verify all display names are case-insensitively unique so FE never appends raw ModelID.
	seen := map[string]string{}
	for _, row := range catalog.AvailableModels {
		key := strings.ToLower(row.Name)
		if prev, dup := seen[key]; dup {
			t.Fatalf("duplicate model name %q for %s and %s", row.Name, prev, row.ModelID)
		}
		seen[key] = row.ModelID
	}

	// Verify built-in DeepSeek providers still get human-readable labels even
	// when group metadata omits "name" or is absent.
	ungrouped := &peer{driver: &Driver{Kind: "dsh"}}
	ungrouped.setOptions(object{"configOptions": []any{
		object{
			"id":           "model",
			"currentValue": `["deepseek-official","deepseek-flash"]`,
			"options": []any{
				object{"group": "deepseek-official", "options": []any{
					object{"value": `["deepseek-official","deepseek-flash"]`, "name": "DeepSeek-V4.1-Flash"},
				}},
				object{"value": `["deepseek-account","deepseek-flash"]`, "name": "DeepSeek-V4.1-Flash"},
			},
		},
	}})
	ungroupedCatalog := ungrouped.acpModels()
	if len(ungroupedCatalog.AvailableModels) != 2 ||
		ungroupedCatalog.AvailableModels[0].Name != "DeepSeek-V4.1-Flash · DeepSeek API" ||
		ungroupedCatalog.AvailableModels[1].Name != "DeepSeek-V4.1-Flash · DeepSeek Account" {
		t.Fatalf("expected human-readable built-in provider fallback, got %+v", ungroupedCatalog.AvailableModels)
	}

	// Verify AGY driver options are not mutated by DSH disambiguation.
	agy := &peer{driver: &Driver{Kind: "agy"}, images: true}
	agy.setOptions(object{"configOptions": []any{
		object{
			"id":           "model",
			"currentValue": "m1",
			"options": []any{
				object{"group": "g1", "name": "Group 1", "options": []any{object{"value": "m1", "name": "Same"}}},
				object{"group": "g2", "name": "Group 2", "options": []any{object{"value": "m2", "name": "Same"}}},
			},
		},
	}})
	agyCatalog := agy.acpModels()
	if len(agyCatalog.AvailableModels) != 2 || agyCatalog.AvailableModels[0].Name != "Same" || agyCatalog.AvailableModels[1].Name != "Same" {
		t.Fatalf("unexpected AGY model mutation: %+v", agyCatalog.AvailableModels)
	}
}

func TestDSHPreviewEffortsAndDisambiguation(t *testing.T) {
	home := t.TempDir()
	patchDir := filepath.Join(home, "profiles", "acp")
	if err := os.MkdirAll(patchDir, 0700); err != nil {
		t.Fatal(err)
	}
	patchYAML := `- id: llm-pi-ai
  config:
    providers:
      alpha-prov:
        displayName: Alpha Provider
        models:
          - id: flash-off
            name: Shared Flash
            contextWindow: 256000
            input: [text, image]
            reasoningEfforts:
              "off": none
              low: low
              high: high
              max: max
          - id: zen-no-off
            name: Zen Free
            contextWindow: 200000
            input: [text]
            reasoningEfforts:
              low: low
              high: high
              max: max
      beta-prov:
        displayName: Beta Provider
        reasoning: high
        models:
          - id: flash-beta
            name: Shared Flash
            contextWindow: 128000
            input: [text]
            reasoningEfforts:
              low: low
              high: high
- id: agent-default-model
  config:
    provider: alpha-prov
    model: flash-off
`
	if err := os.WriteFile(filepath.Join(patchDir, "cordis.patch.yml"), []byte(patchYAML), 0600); err != nil {
		t.Fatal(err)
	}

	catalog, err := dshPreview(home)
	if err != nil {
		t.Fatalf("dshPreview: %v", err)
	}
	if catalog.CurrentModelID != `["alpha-prov","flash-off"]` {
		t.Fatalf("unexpected currentModelId: %q", catalog.CurrentModelID)
	}
	if catalog.ReasoningEffort != "off" {
		t.Fatalf("expected default ReasoningEffort=off for model supporting off, got %q", catalog.ReasoningEffort)
	}
	if catalog.SupportsImages == nil || !*catalog.SupportsImages {
		t.Fatalf("expected draft SupportsImages=true when a vision model is declared, got %v", catalog.SupportsImages)
	}

	byID := make(map[string]capri.CatalogModel, len(catalog.AvailableModels))
	for _, row := range catalog.AvailableModels {
		byID[row.ModelID] = row
	}

	// Model with "off" must match dsh-llm-pi-ai's impliedReasoningLevel("off"): NO synthetic "default".
	flashOff := byID[`["alpha-prov","flash-off"]`]
	if flashOff.Name != "Shared Flash · Alpha Provider" {
		t.Fatalf("expected disambiguated name, got %q", flashOff.Name)
	}
	if flashOff.DefaultEffort != "off" || !slices.Equal(flashOff.ReasoningEfforts, []string{"off", "low", "high", "max"}) {
		t.Fatalf("unexpected efforts for model with off: default=%q levels=%v", flashOff.DefaultEffort, flashOff.ReasoningEfforts)
	}
	if len(flashOff.EffortOptions) != 4 || !flashOff.EffortOptions[0].Default || flashOff.EffortOptions[0].Label != "Off" {
		t.Fatalf("unexpected EffortOptions for model with off: %+v", flashOff.EffortOptions)
	}

	// Model without "off" and without provider default must retain ACP "Provider default" alias.
	zen := byID[`["alpha-prov","zen-no-off"]`]
	if zen.Name != "Zen Free" {
		t.Fatalf("unique preview name should stay unchanged, got %q", zen.Name)
	}
	if zen.DefaultEffort != "default" || !slices.Equal(zen.ReasoningEfforts, []string{"default", "low", "high", "max"}) {
		t.Fatalf("unexpected efforts for model without off: default=%q levels=%v", zen.DefaultEffort, zen.ReasoningEfforts)
	}
	if zen.EffortOptions[0].Label != "Provider default" || !zen.EffortOptions[0].Default {
		t.Fatalf("missing Provider default option: %+v", zen.EffortOptions)
	}

	// Provider-level reasoning default ("high") omits synthetic "Provider default".
	beta := byID[`["beta-prov","flash-beta"]`]
	if beta.Name != "Shared Flash · Beta Provider" {
		t.Fatalf("expected disambiguated beta name, got %q", beta.Name)
	}
	if beta.DefaultEffort != "high" || !slices.Equal(beta.ReasoningEfforts, []string{"low", "high"}) {
		t.Fatalf("unexpected provider-default efforts: default=%q levels=%v", beta.DefaultEffort, beta.ReasoningEfforts)
	}
}

func hashPreviewSourceFiles(files []string) string {
	hash := sha256.New()
	for _, file := range files {
		fmt.Fprintf(hash, "%q", file)
		if info, err := os.Stat(file); err == nil {
			fmt.Fprintf(hash, ":%d:%d", info.Size(), info.ModTime().UnixNano())
		}
	}
	return fmt.Sprintf("%x", hash.Sum(nil))
}

func TestDSHDraftPreviewInvalidatesStaleCacheAndPreservesFreshDisambiguation(t *testing.T) {
	dshHome := t.TempDir()
	hostDir := t.TempDir()
	acpProfileDir := filepath.Join(dshHome, "profiles", "acp")
	if err := os.MkdirAll(acpProfileDir, 0700); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dshHome, "dsh")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	patchPath := filepath.Join(acpProfileDir, "cordis.patch.yml")
	patchYAML := `- id: llm-pi-ai
  config:
    providers:
      magpie:
        displayName: Magpie
        models:
          - id: workbuddy/deepseek-v4.1-flash
            name: DeepSeek V4.1 Flash · WorkBuddy
            contextWindow: 256000
            input: [text, image]
            reasoningEfforts: {off: none, low: low, high: high}
- id: agent-default-model
  config:
    provider: magpie
    model: workbuddy/deepseek-v4.1-flash
`
	if err := os.WriteFile(patchPath, []byte(patchYAML), 0600); err != nil {
		t.Fatal(err)
	}
	pkgPath := filepath.Join(acpProfileDir, "package.json")
	if err := os.WriteFile(pkgPath, []byte(`{"name":"dsh-profile-acp","dsh":{"profile":{"bundles":["@deepseek-ai/dsh-base","@deepseek-ai/dsh-acp-app"]}}}`), 0600); err != nil {
		t.Fatal(err)
	}

	driver := &Driver{Kind: "dsh", Bin: bin, Env: []string{"DSH_HOME=" + dshHome}}
	cachePath := filepath.Join(hostDir, "cache", "runtimes", "dsh.json")
	if err := os.MkdirAll(filepath.Dir(cachePath), 0700); err != nil {
		t.Fatal(err)
	}

	writeSnapshot := func(source string, models []capri.CatalogModel) {
		t.Helper()
		payload := map[string]any{
			"Schema": 2,
			"Source": source,
			"Models": models,
			"Images": true,
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cachePath, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Seed a stale pre-fix dsh.json cache keyed by the legacy 4-file source list
	//    containing the 4 undisambiguated deepseek-official / deepseek-account rows.
	legacySources := []string{
		bin,
		filepath.Join(dshHome, ".agent-presets"),
		patchPath,
		filepath.Join(dshHome, "cordis.patch.yml"),
	}
	writeSnapshot(hashPreviewSourceFiles(legacySources), []capri.CatalogModel{
		{ModelID: `["deepseek-official","deepseek-flash"]`, Name: "DeepSeek-V4.1-Flash"},
		{ModelID: `["deepseek-official","deepseek-v4-pro"]`, Name: "DeepSeek-V4-Pro"},
		{ModelID: `["deepseek-account","deepseek-flash"]`, Name: "DeepSeek-V4.1-Flash"},
		{ModelID: `["deepseek-account","deepseek-v4-pro"]`, Name: "DeepSeek-V4-Pro"},
	})

	host := runtime.New(runtime.Config{Dir: hostDir, Preferred: "dsh"}, driver)
	defer host.Shutdown()

	draftAfterUpgrade, err := host.RuntimeModels(t.Context(), "dsh", "")
	if err != nil {
		t.Fatalf("draft RuntimeModels after upgrade: %v", err)
	}
	if len(draftAfterUpgrade.AvailableModels) != 1 || draftAfterUpgrade.AvailableModels[0].ModelID != `["magpie","workbuddy/deepseek-v4.1-flash"]` {
		t.Fatalf("stale pre-fix dsh.json cache was not invalidated: %+v", draftAfterUpgrade.AvailableModels)
	}

	// 2. Populate a fresh post-fix snapshot (as rememberPreview writes after a live
	//    DSH session runs acpModels -> disambiguateDSHModels).
	live := &peer{driver: driver, images: true}
	live.setOptions(object{"configOptions": []any{
		object{
			"id":           "model",
			"currentValue": `["magpie","workbuddy/deepseek-v4.1-flash"]`,
			"options": []any{
				object{
					"group": "deepseek-official",
					"name":  "DeepSeek API",
					"options": []any{
						object{"value": `["deepseek-official","deepseek-flash"]`, "name": "DeepSeek-V4.1-Flash"},
						object{"value": `["deepseek-official","deepseek-v4-pro"]`, "name": "DeepSeek-V4-Pro"},
					},
				},
				object{
					"group": "deepseek-account",
					"name":  "DeepSeek Account",
					"options": []any{
						object{"value": `["deepseek-account","deepseek-flash"]`, "name": "DeepSeek-V4.1-Flash"},
						object{"value": `["deepseek-account","deepseek-v4-pro"]`, "name": "DeepSeek-V4-Pro"},
					},
				},
				object{
					"group": "magpie",
					"name":  "Magpie",
					"options": []any{
						object{"value": `["magpie","workbuddy/deepseek-v4.1-flash"]`, "name": "DeepSeek V4.1 Flash · WorkBuddy"},
					},
				},
			},
		},
	}})
	writeSnapshot(hashPreviewSourceFiles(driver.PreviewSources()), live.acpModels().AvailableModels)

	draftWithFreshCache, err := host.RuntimeModels(t.Context(), "dsh", "")
	if err != nil {
		t.Fatalf("draft RuntimeModels with fresh cache: %v", err)
	}
	wantNames := map[string]string{
		`["magpie","workbuddy/deepseek-v4.1-flash"]`: "DeepSeek V4.1 Flash · WorkBuddy",
		`["deepseek-official","deepseek-flash"]`:     "DeepSeek-V4.1-Flash · DeepSeek API",
		`["deepseek-official","deepseek-v4-pro"]`:    "DeepSeek-V4-Pro · DeepSeek API",
		`["deepseek-account","deepseek-flash"]`:      "DeepSeek-V4.1-Flash · DeepSeek Account",
		`["deepseek-account","deepseek-v4-pro"]`:     "DeepSeek-V4-Pro · DeepSeek Account",
	}
	if len(draftWithFreshCache.AvailableModels) != len(wantNames) {
		t.Fatalf("got %d draft models, want %d: %+v", len(draftWithFreshCache.AvailableModels), len(wantNames), draftWithFreshCache.AvailableModels)
	}
	seenNames := map[string]string{}
	for _, row := range draftWithFreshCache.AvailableModels {
		if strings.HasPrefix(row.Name, "[") {
			t.Fatalf("draft model %s rendered raw JSON array %q", row.ModelID, row.Name)
		}
		if want, ok := wantNames[row.ModelID]; !ok || row.Name != want {
			t.Fatalf("draft model %s name = %q, want %q", row.ModelID, row.Name, want)
		}
		key := strings.ToLower(row.Name)
		if prev, dup := seenNames[key]; dup {
			t.Fatalf("duplicate draft model name %q for %s and %s", row.Name, prev, row.ModelID)
		}
		seenNames[key] = row.ModelID
	}

	// 3. Updating profiles/acp/package.json invalidates the cached snapshot cleanly.
	if err := os.WriteFile(pkgPath, []byte(`{"name":"dsh-profile-acp","dsh":{"profile":{"bundles":["@deepseek-ai/dsh-acp-app"]}}}`), 0600); err != nil {
		t.Fatal(err)
	}
	draftAfterBundleChange, err := host.RuntimeModels(t.Context(), "dsh", "")
	if err != nil {
		t.Fatalf("draft RuntimeModels after package.json change: %v", err)
	}
	if len(draftAfterBundleChange.AvailableModels) != 1 {
		t.Fatalf("expected package.json bundle change to invalidate cached snapshot, got %+v", draftAfterBundleChange.AvailableModels)
	}
}

func TestDSHHarnessShareAndSidechatJS(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	script := `
import assert from 'node:assert/strict'
import { share } from './harness_share.mjs'
import { sidechat } from './harness_workspace.mjs'

const agent = {
  id: 'main-1',
  session: { id: 'main-1', header: { id: 'main-1', origin: 'user', cwd: '/tmp' } },
}

// 1. share/read before LiveShare is enabled returns [] cleanly (with and without activeOnly).
const unmountedCtx = { get: () => undefined }
assert.deepEqual(await share(unmountedCtx, agent, { action: 'list', activeOnly: true }, false), [])
assert.deepEqual(await share(unmountedCtx, agent, { action: 'list' }, false), [])
assert.deepEqual(await share(unmountedCtx, agent, { action: 'status' }, false), { enabled: false, relay: undefined })
await assert.rejects(() => share(unmountedCtx, agent, { action: 'enable' }, false), /请先启动 DSH LiveShare/)

// 2. sidechat/read handles running, idle/stopped, transient readSession race, and already-idle cancel cleanly.
const sideHeader = { id: 'side-1', origin: 'side', parentSession: 'main-1', cwd: '/tmp', createdAt: 100 }
const otherHeader = { id: 'side-other', origin: 'side', parentSession: 'main-2', cwd: '/tmp', createdAt: 101 }
let readAttempts = 0
const events = [
  { type: 'user/message', data: { source: { kind: 'user' }, content: [{ type: 'text', text: 'inherited' }] } },
  { type: 'user/message', data: { source: { kind: 'user' }, content: [{ type: 'text', text: 'What is 9*9?' }] } },
  { type: 'assistant/message', data: { message: { content: [{ type: 'text', text: '81' }] } } },
  { type: 'turn/end', data: { reason: { kind: 'aborted' } } },
]
const query = {
  async listSessions() { return [{ header: sideHeader, live: false }, { header: otherHeader, live: false }] },
  async readTitle(id) { return id === 'side-1' ? 'What is 9*9?' : 'other' },
  async readSession(id) {
    assert.equal(id, 'side-1')
    readAttempts++
    if (readAttempts === 1) throw new Error('transient disposal flush')
    return { events, inheritedEventCount: 1 }
  },
}
const sideCtx = {
  agents: new Map(),
  sessionPersistence: {
    async stat(id) {
      if (id === 'side-1') return { header: sideHeader }
      if (id === 'side-other') return { header: otherHeader }
      return undefined
    },
  },
  get(name) {
    if (name === 'sessionQuery') return query
    return undefined
  },
}

const listed = await sidechat(sideCtx, agent, { action: 'list' }, false)
assert.equal(listed.length, 1)
assert.equal(listed[0].id, 'side-1')

// Read succeeds even after transient first-attempt error on stopped/disposing sidechat.
const reply = await sidechat(sideCtx, agent, { action: 'read', id: 'side-1', visibleOnly: true, limit: 100 }, false)
assert.equal(reply.id, 'side-1')
assert.equal(reply.status, 'idle')
assert.equal(reply.total, 3)
assert.equal(readAttempts, 2)

// Cancelling an already-idle sidechat returns cancelled:false instead of throwing.
const stopIdle = await sidechat(sideCtx, agent, { action: 'cancel', id: 'side-1' }, true)
assert.deepEqual(stopIdle, { id: 'side-1', cancelled: false })

// Foreign sidechat is still rejected.
await assert.rejects(() => sidechat(sideCtx, agent, { action: 'read', id: 'side-other' }, false), /当前会话没有该旁路对话/)
`
	cmd := exec.Command(node, "--input-type=module", "-e", script)
	cmd.Dir = "."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("node harness unit test failed: %v\n%s", err, out)
	}
}
