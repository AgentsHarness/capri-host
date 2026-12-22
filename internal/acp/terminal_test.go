package acp

import (
	"context"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestTerminalReplayOwnership(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "missing"})
	term := &managedTerminal{id: "pty", pty: true}
	s := &SessionState{SessionID: "a", terminals: map[string]*managedTerminal{"pty": term}}
	b.sessions["a"] = s
	b.sessions["b"] = &SessionState{SessionID: "b"}
	b.activeSessionID = "b"
	events, unsub := b.Subscribe()
	defer unsub()
	output := func(sid, text string, end int) {
		b.handleXaiNotification("x.ai/terminal/pty/notification", map[string]any{"sessionId": sid, "terminalId": "pty", "type": "output", "outputOffset": end, "data": base64.StdEncoding.EncodeToString([]byte(text))})
	}
	output("b", "foreign", 7)
	output("", "lo", 5)
	output("", "hello", 5)
	output("", "hello", 5)
	output("", "lo world", 11)
	if got := term.output.String(); got != "hello world" || term.truncated || !s.hasWork() {
		t.Fatalf("wrong replay: %q", got)
	}
	select {
	case e := <-events:
		t.Fatalf("shared PTY output: %v", e)
	default:
	}
	output("", strings.Repeat("x", terminalOutputLimit), 11+terminalOutputLimit)
	if term.output.Len() != terminalOutputLimit || !term.truncated {
		t.Fatal("output did not respect byte bound")
	}
	b.handleXaiNotification("x.ai/terminal/pty/notification", map[string]any{"terminalId": "pty", "type": "exit", "exitCode": 0})
	if s.hasWork() {
		t.Fatal("exit kept session pinned")
	}
	b.markUnloadedLocked("a")
	if len(s.terminals) != 0 {
		t.Fatal("unloaded session retained a handle")
	}
}

func offlineGrokSession(t *testing.T) (*Bridge, string, string) {
	t.Helper()
	if os.Getenv("CAPRI_TEST_GROK_BIN") == "" {
		t.Skip("set CAPRI_TEST_GROK_BIN to run the isolated native test")
	}
	dir := t.TempDir()
	cwd := filepath.Join(dir, "repo")
	for _, path := range []string{cwd, filepath.Join(dir, ".grok")} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	b := NewBridge(nativeGrokConfig(t, dir, "http://127.0.0.1:1"))
	t.Cleanup(b.Shutdown)
	sid, err := b.CreateSession(t.Context(), SessionConfig{Cwd: cwd})
	if err != nil {
		t.Fatal(err)
	}
	return b, sid, cwd
}

func TestGrokNativeTerminal(t *testing.T) {
	b, sid, cwd := offlineGrokSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	other, err := b.CreateSession(ctx, SessionConfig{Cwd: cwd})
	if err != nil || sid == other {
		t.Fatal(err)
	}
	run := func(cmd TerminalCommand) map[string]any {
		t.Helper()
		release, err := b.ReserveSessionAction(ctx, sid, cwd)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		v, err := b.RunTerminal(ctx, sid, cwd, cmd)
		if err != nil {
			t.Fatalf("%s: %v", cmd.Action, err)
		}
		return v.(map[string]any)
	}
	process := run(TerminalCommand{Action: "run", Command: "/bin/sh", Args: []string{"-c", `printf '%s' "$VALUE"`}, Env: map[string]string{"VALUE": "isolated process"}})
	id := fieldText(process, "streamId")
	out := run(TerminalCommand{Action: "wait", StreamID: id})
	if out["active"] != false || out["output"] != "isolated process" || out["result"] == nil {
		t.Fatal(out)
	}
	run(TerminalCommand{Action: "release", StreamID: id})
	shell := run(TerminalCommand{Action: "open", Shell: "/bin/sh", Rows: 24, Cols: 80})
	id = fieldText(shell, "streamId")
	for _, action := range []string{"list", "input", "resize", "stop", "release"} {
		if _, err := b.RunTerminal(ctx, other, cwd, TerminalCommand{Action: action, StreamID: id}); !errors.Is(err, protocol.ErrNotFound) {
			t.Fatalf("%s escaped owner: %v", action, err)
		}
	}
	if _, err := b.CloseSession(ctx, sid); !errors.Is(err, protocol.ErrBusy) {
		t.Fatalf("closed live PTY: %v", err)
	}
	run(TerminalCommand{Action: "resize", StreamID: id, Rows: 31, Cols: 99})
	run(TerminalCommand{Action: "input", StreamID: id, Text: `printf 'result-%s\n' pty; stty size`, Newline: true})
	for {
		out := run(TerminalCommand{Action: "list", StreamID: id})
		value := fieldText(out, "output")
		if strings.Count(value, "result-pty") == 1 && strings.Contains(value, "31 99") {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(out)
		case <-time.After(30 * time.Millisecond):
		}
	}
	run(TerminalCommand{Action: "stop", StreamID: id})
	if _, err := b.RunTerminal(ctx, sid, cwd, TerminalCommand{Action: "list", StreamID: id}); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatalf("retained killed PTY: %v", err)
	}
	// Simulate closing the browser while an independent command exits.
	// No handles may survive the owner while the second session is open.
	shell = run(TerminalCommand{Action: "open", Shell: "/bin/sh", Rows: 24, Cols: 80})
	id = fieldText(shell, "streamId")
	run(TerminalCommand{Action: "input", StreamID: id, Text: "exit", Newline: true})
	run(TerminalCommand{Action: "run", Command: "/bin/sh", Args: []string{"-c", "exit 7"}})
	for {
		b.refreshTerminals(ctx)
		b.mu.Lock()
		active := b.sessions[sid].hasActiveTerminal()
		b.mu.Unlock()
		if !active {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("exited command kept the session pinned")
		case <-time.After(30 * time.Millisecond):
		}
	}
	if _, err := b.CloseSession(ctx, sid); err != nil {
		t.Fatal(err)
	}
	res, err := b.terminalCall(ctx, "list", map[string]any{})
	if rows, ok := res["terminals"].([]any); err != nil || !ok || len(rows) != 0 {
		t.Fatalf("native terminal leaked after session close: %v, %v", res, err)
	}
}
