package acp

import "testing"

func TestSeedForkedSessionPreservesParentModelAndPermission(t *testing.T) {
	b := NewBridge(GrokConfig{})
	b.agentInfo = map[string]any{
		"models": map[string]any{
			"currentModelId": "magpie/mba/workbuddy/deepseek-v4.1-flash",
		},
	}
	b.permMode = "normal"
	parentModels := map[string]any{
		"currentModelId":  "magpie/mba/deepseek/deepseek-flash",
		"reasoningEffort": "low",
	}
	parentModes := map[string]any{
		"currentModeId": "grok-build",
	}
	b.sessions["parent-1"] = &SessionState{
		SessionID:      "parent-1",
		Cwd:            "/tmp/repo",
		Title:          "Parent Session",
		models:         parentModels,
		modes:          parentModes,
		permissionMode: "normal",
	}

	b.seedForkedSession("parent-1", "child-1", "/tmp/repo")

	b.mu.Lock()
	child := b.sessions["child-1"]
	snap := b.readySnapshotLocked(child)
	b.mu.Unlock()

	if child == nil || !child.unloaded {
		t.Fatalf("expected unloaded seeded child session, got %+v", child)
	}
	models, ok := snap.Models.(map[string]any)
	if !ok || models["currentModelId"] != "magpie/mba/deepseek/deepseek-flash" || models["reasoningEffort"] != "low" {
		t.Fatalf("child snapshot reverted model: %#v", snap.Models)
	}
	modes, ok := snap.Modes.(map[string]any)
	if !ok || modes["permission"] != "normal" || modes["currentModeId"] != "grok-build" {
		t.Fatalf("child snapshot lost permission/modes: %#v", snap.Modes)
	}
}
