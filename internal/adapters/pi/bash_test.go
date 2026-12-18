package pi

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestExplicitBashOnly(t *testing.T) {
	block := capri.ContentBlock{"type": "text", "text": "!echo hello"}
	prompt := protocol.Prompt{Blocks: []capri.ContentBlock{block}}
	if _, shell := prompt.ShellCommand(); shell {
		t.Fatal("plain text treated as shell")
	}
	block["_meta"] = object{"bash_command": "echo hello"}
	if cmd, shell := prompt.ShellCommand(); !shell || cmd != "" {
		t.Fatal("mismatched metadata accepted")
	}
	block["text"] = "echo hello"
	if cmd, shell := prompt.ShellCommand(); !shell || cmd != "echo hello" {
		t.Fatal(cmd)
	}
	prompt.Blocks = append(prompt.Blocks, capri.ContentBlock{"type": "image"})
	if cmd, _ := prompt.ShellCommand(); cmd != "" {
		t.Fatal("mixed shell prompt accepted")
	}
}

func TestBashUpdateScopeAndHistory(t *testing.T) {
	var events []protocol.Event
	p := peer{sink: protocol.Sink{Emit: func(e protocol.Event) { events = append(events, e) }}}
	p.shell.id, p.shell.turn = "cmd-1", "test"
	for _, id := range []string{"other", "cmd-1", "cmd-1"} {
		p.bashDelta(object{"id": id, "delta": "hello"})
	}
	if len(events) != 1 || events[0].TurnID != "test" || events[0].Tool.Extra["transient"] != true || events[0].Tool.RawOutput.(object)["output"] != "hello" {
		t.Fatal(events)
	}
	p.shell.last = time.Time{}
	p.bashDelta(object{"id": "cmd-1", "delta": "done"})
	if events[1].Tool.RawOutput.(object)["output"] != "hellohellodone" {
		t.Fatal(events)
	}
	cwd := t.TempDir()
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(cwd, alias); err != nil {
		t.Skip(err)
	}
	if sameWorkspace(cwd, t.TempDir()) {
		t.Fatal("wrong directory accepted")
	}
	file := filepath.Join(cwd, "session.jsonl")
	header, _ := json.Marshal(object{"type": "session", "id": "s", "cwd": cwd})
	msg := `{"type":"message","id":"first","message":{"role":"bashExecution","command":"false","output":"problem","exitCode":7,"timestamp":111}}`
	if err := os.WriteFile(file, []byte(string(header)+"\n"+msg+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	rows, err := (Driver{}).History(t.Context(), protocol.HistorySource{Cwd: alias, NativeID: "s", File: file})
	raw, _ := json.Marshal(rows)
	if err != nil || len(rows) != 4 || !strings.Contains(string(raw), `"bash_command":"false"`) || !strings.Contains(string(raw), `"status":"failed"`) || !strings.Contains(string(raw), `"exitCode":7`) {
		t.Fatal(err, string(raw))
	}
}
