package acp

import "testing"

func TestStashedWorktree(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "grok", HostID: "h", HostName: "host"})
	b.mu.Lock()
	b.sessions["s1"] = &SessionState{
		SessionID:   "s1",
		Cwd:         "/repo/wt",
		gitWorktree: true,
		gitMainRepo: "/repo/main",
	}
	b.mu.Unlock()

	// Exact cwd match → stash wins.
	if isWt, main := b.stashedWorktree("s1", "/repo/wt"); !isWt || main != "/repo/main" {
		t.Fatalf("matching session = (%v, %q), want (true, /repo/main)", isWt, main)
	}
	// Trailing-slash normalization (normCwd) still matches.
	if isWt, main := b.stashedWorktree("s1", "/repo/wt/"); !isWt || main != "/repo/main" {
		t.Fatalf("trailing-slash cwd = (%v, %q), want (true, /repo/main)", isWt, main)
	}
	// Session moved to another cwd → stash is stale, must not leak.
	if isWt, main := b.stashedWorktree("s1", "/elsewhere"); isWt || main != "" {
		t.Fatalf("moved session = (%v, %q), want (false, \"\")", isWt, main)
	}
	// Unknown session / empty sessionId → no stash.
	if isWt, main := b.stashedWorktree("nope", "/repo/wt"); isWt || main != "" {
		t.Fatalf("unknown session = (%v, %q), want (false, \"\")", isWt, main)
	}
	if isWt, main := b.stashedWorktree("", "/repo/wt"); isWt || main != "" {
		t.Fatalf("empty sessionId = (%v, %q), want (false, \"\")", isWt, main)
	}
}
